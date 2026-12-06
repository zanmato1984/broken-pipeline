// Copyright 2026 Rossi Sun
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Early termination by convention, on both runtimes, with the lanes driven by hand (no
// scheduler, no Apache Arrow).
//
// The protocol gives a pipe or a sink no way to end its upstream. A host still stops
// early, on a satisfied LIMIT say, with a convention that the helpers below spell out:
//
// 1. The host's query context (`TaskContext::context`, here `QueryContext`) holds a
//    "no more input needed" flag for each LIMIT-like pipe. The flag is scoped to the
//    channels feeding that pipe: the host hands its scope to the pipe and to every
//    source feeding it, and to nothing else.
// 2. Once the pipe (`LimitPipe`) has seen enough input, it sets the flag and emits its
//    last batch normally. Input still upstream when it does (a pipe's pending
//    SOURCE_PIPE_HAS_MORE output, a drain's tail) reaches it later, and it drops it.
// 3. Every source feeding the pipe (`StoppableSource`) checks the flag on every call
//    and returns FINISHED once it is set. Drains then run as usual, and the stage ends
//    Finished, not Cancelled.
//
// A source that is BLOCKED when the flag is set sees it only once it is resumed. A
// source fed by a backend needs the backend to check the flag too, since a host waits
// for backends: tests/schedule/early_termination_test.cpp has one, and runs whole
// pipelines on every bundled scheduler.

#include <broken_pipeline/broken_pipeline.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace bp::early_termination_test {
namespace {

// --- A dependency-free Traits binding ------------------------------------------------

struct Status {
  static Status OK() { return Status(); }
  Status() = default;
  explicit Status(std::string msg) : msg_(std::move(msg)) {}

  bool ok() const { return msg_.empty(); }
  const std::string& message() const { return msg_; }

 private:
  std::string msg_;
};

template <class T>
class Result {
 public:
  Result(T value) : data_(std::move(value)) {}
  Result(Status status) : data_(std::move(status)) {}

  bool ok() const { return std::holds_alternative<T>(data_); }
  Status status() const { return ok() ? Status::OK() : std::get<Status>(data_); }

  T& ValueOrDie() & { return std::get<T>(data_); }
  const T& ValueOrDie() const& { return std::get<T>(data_); }
  T ValueOrDie() && { return std::move(std::get<T>(data_)); }

 private:
  std::variant<T, Status> data_;
};

/// A batch: `rows` rows produced by source `source`.
struct Batch {
  int source = 0;
  long rows = 0;
};

struct Traits {
  using Batch = early_termination_test::Batch;
  using Status = early_termination_test::Status;

  template <class T>
  using Result = early_termination_test::Result<T>;

  static Status ProtocolError(std::string_view message) {
    return Status("protocol: " + std::string(message));
  }
};

static_assert(bp::PipelineBreaker<Traits>);

using OpOutput = bp::OpOutput<Traits>;
using OpResult = bp::OpResult<Traits>;
using TaskContext = bp::TaskContext<Traits>;
using TaskGroup = bp::TaskGroup<Traits>;
using TaskStatus = bp::TaskStatus;

// --- The convention ------------------------------------------------------------------

/// The query context the host passes to every task (`TaskContext::context`). It holds
/// one "no more input needed" flag per LIMIT-like pipe, each with a scope of its own:
/// the host hands the scope to the pipe and to every source feeding it when it builds
/// the plan.
class QueryContext {
 public:
  using Scope = std::size_t;

  explicit QueryContext(std::size_t num_scopes) : input_stopped_(num_scopes) {}

  /// Set by the pipe of `scope` once it has seen enough input.
  void StopInput(Scope scope) const { input_stopped_.at(scope).store(true); }

  /// Checked by every source of `scope` on every call.
  bool InputStopped(Scope scope) const { return input_stopped_.at(scope).load(); }

 private:
  // Tasks see the query context through a const pointer; these flags are the part of
  // it that operators write.
  mutable std::vector<std::atomic_bool> input_stopped_;
};

using Scope = QueryContext::Scope;

const QueryContext& Query(const TaskContext& ctx) {
  return ctx.ContextRef<QueryContext>();
}

/// A source that keeps the convention: every call first checks the flag of the pipe it
/// feeds, if any, and returns FINISHED once it is set. Otherwise each call produces a
/// batch of `batch_rows` rows: without end, or up to `num_batches` per lane.
///
/// The first read of each lane in `io_lanes` waits for IO: it returns BLOCKED until the
/// test completes the IO (`CompleteIo`).
class StoppableSource final : public bp::SourceOp<Traits> {
 public:
  StoppableSource(int id, std::size_t dop, std::optional<Scope> scope, long batch_rows,
                  std::optional<long> num_batches = std::nullopt,
                  const std::vector<bp::ThreadId>& io_lanes = {})
      : id_(id),
        scope_(scope),
        batch_rows_(batch_rows),
        num_batches_(num_batches),
        lanes_(dop) {
    for (auto lane : io_lanes) {
      lanes_[lane].io_pending = true;
    }
  }

  bp::PipelineSource<Traits> Source() override {
    return [this](const TaskContext& ctx, bp::ThreadId lane_id) -> OpResult {
      auto& lane = lanes_[lane_id];
      // The pipe this source feeds needs no more input: there is nothing more to
      // produce. A read still waiting for IO is abandoned.
      if (scope_.has_value() && Query(ctx).InputStopped(*scope_)) {
        lane.stopped = true;
        return OpOutput::Finished();
      }
      if (lane.io_pending) {
        if (lane.io == nullptr) {
          auto resumer = ctx.resumer_factory();
          if (!resumer.ok()) {
            return resumer.status();
          }
          lane.io = std::move(resumer).ValueOrDie();
        }
        if (!lane.io->IsResumed()) {
          return OpOutput::Blocked(lane.io);
        }
        lane.io_pending = false;
      }
      if (num_batches_.has_value() && lane.batches == *num_batches_) {
        return OpOutput::Finished();
      }
      ++lane.batches;
      return OpOutput::SourcePipeHasMore(Batch{id_, batch_rows_});
    };
  }

  /// Batches produced on `lane`.
  long Batches(bp::ThreadId lane) const { return lanes_[lane].batches; }

  /// Whether `lane` returned FINISHED because the flag was set.
  bool Stopped(bp::ThreadId lane) const { return lanes_[lane].stopped; }

  /// Whether `lane` is waiting for its IO.
  bool WaitingForIo(bp::ThreadId lane) const {
    const auto& io = lanes_[lane].io;
    return lanes_[lane].io_pending && io != nullptr && !io->IsResumed();
  }

  /// The IO `lane` is waiting for completes.
  void CompleteIo(bp::ThreadId lane) { lanes_[lane].io->Resume(); }

 private:
  struct Lane {
    long batches = 0;
    bool stopped = false;
    bool io_pending = false;
    std::shared_ptr<bp::Resumer> io;
  };

  int id_;
  std::optional<Scope> scope_;
  long batch_rows_;
  std::optional<long> num_batches_;
  std::vector<Lane> lanes_;  // each lane touches its own
};

/// A LIMIT: passes on the first `limit` rows, counted across all lanes, then drops its
/// input.
///
/// It keeps the convention: the call that takes the last row allowed sets the flag of
/// its scope, and emits its batch (cut to the rows still allowed) normally. Input that
/// arrives after that, such as output still pending in a pipe upstream, is dropped.
class LimitPipe final : public bp::PipeOp<Traits> {
 public:
  LimitPipe(long limit, Scope scope) : limit_(limit), scope_(scope) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext& ctx, bp::ThreadId,
                  std::optional<Batch> input) -> OpResult {
      if (!input.has_value()) {
        return OpOutput::PipeSinkNeedsMore();  // it never leaves output pending
      }
      // Take as many of the batch's rows as are still allowed; the lanes race for them.
      long taken = taken_.load();
      long take = 0;
      do {
        take = std::min(input->rows, limit_ - taken);
      } while (take > 0 && !taken_.compare_exchange_weak(taken, taken + take));
      if (take == 0) {
        dropped_batches_.fetch_add(1);
        dropped_rows_.fetch_add(input->rows);
        return OpOutput::PipeSinkNeedsMore();
      }
      if (taken + take == limit_) {
        Query(ctx).StopInput(scope_);
      }
      input->rows = take;
      return OpOutput::PipeEven(std::move(*input));
    };
  }

  long DroppedBatches() const { return dropped_batches_.load(); }
  long DroppedRows() const { return dropped_rows_.load(); }

 private:
  long limit_;
  Scope scope_;
  std::atomic<long> taken_{0};
  std::atomic<long> dropped_batches_{0};
  std::atomic<long> dropped_rows_{0};
};

// --- Other operators -----------------------------------------------------------------

/// Emits each input `copies` times, all but the last copy with SOURCE_PIPE_HAS_MORE, as
/// a join probe emitting several matches would. Its drain emits a tail of one row per
/// lane, from source `tail_source`. Upstream of a LIMIT, the copies still pending and
/// the tail are input in flight once the flag is set.
class ExplodePipe final : public bp::PipeOp<Traits> {
 public:
  ExplodePipe(std::size_t dop, int copies, int tail_source)
      : copies_(copies), tail_source_(tail_source), lanes_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane_id,
                  std::optional<Batch> input) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (input.has_value()) {
        lane.pending = *input;
        lane.left = copies_;
      }
      if (lane.left == 0) {
        return OpOutput::PipeSinkNeedsMore();
      }
      ++lane.emitted;
      return --lane.left > 0 ? OpOutput::SourcePipeHasMore(lane.pending)
                             : OpOutput::PipeEven(lane.pending);
    };
  }

  bp::PipelineDrain<Traits> Drain() override {
    return [this](const TaskContext&, bp::ThreadId lane_id) -> OpResult {
      ++lanes_[lane_id].drains;
      return OpOutput::Finished(Batch{tail_source_, 1});
    };
  }

  long Emitted(bp::ThreadId lane) const { return lanes_[lane].emitted; }
  int Drains(bp::ThreadId lane) const { return lanes_[lane].drains; }

 private:
  struct Lane {
    Batch pending;
    int left = 0;
    long emitted = 0;
    int drains = 0;
  };

  int copies_;
  int tail_source_;
  std::vector<Lane> lanes_;
};

/// Passes batches on, counting their rows and its drains per lane. Placed after a
/// LIMIT, it shows that the drains run as usual once the sources have stopped.
class DrainProbePipe final : public bp::PipeOp<Traits> {
 public:
  explicit DrainProbePipe(std::size_t dop) : lanes_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane,
                  std::optional<Batch> input) -> OpResult {
      if (!input.has_value()) {
        return OpOutput::PipeSinkNeedsMore();
      }
      lanes_[lane].rows += input->rows;
      return OpOutput::PipeEven(std::move(*input));
    };
  }

  bp::PipelineDrain<Traits> Drain() override {
    return [this](const TaskContext&, bp::ThreadId lane) -> OpResult {
      ++lanes_[lane].drains;
      return OpOutput::Finished();
    };
  }

  int Drains(bp::ThreadId lane) const { return lanes_[lane].drains; }

 private:
  struct Lane {
    long rows = 0;
    int drains = 0;
  };

  std::vector<Lane> lanes_;
};

/// Holds back all of its input; its implicit source emits it in a later stage, as a
/// pipe building a hash table would. After a LIMIT it does not feed the LIMIT, so its
/// implicit source does not check the LIMIT's flag: the later stage runs to its end.
class StageBreakPipe final : public bp::PipeOp<Traits> {
 public:
  explicit StageBreakPipe(std::size_t dop) : held_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane,
                  std::optional<Batch> input) -> OpResult {
      if (input.has_value()) {
        held_[lane].push_back(*input);
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }

  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override {
    return std::make_unique<HeldSource>(held_);
  }

 private:
  /// Emits the batches held on each lane, on that lane.
  class HeldSource final : public bp::SourceOp<Traits> {
   public:
    explicit HeldSource(const std::vector<std::vector<Batch>>& held)
        : held_(held), next_(held.size(), 0) {}

    bp::PipelineSource<Traits> Source() override {
      return [this](const TaskContext&, bp::ThreadId lane) -> OpResult {
        if (next_[lane] < held_[lane].size()) {
          return OpOutput::SourcePipeHasMore(held_[lane][next_[lane]++]);
        }
        return OpOutput::Finished();
      };
    }

   private:
    const std::vector<std::vector<Batch>>& held_;
    std::vector<std::size_t> next_;
  };

  std::vector<std::vector<Batch>> held_;
};

/// Counts the rows it receives from each source.
class CountingSink final : public bp::SinkOp<Traits> {
 public:
  bp::PipelineSink<Traits> Sink() override {
    return
        [this](const TaskContext&, bp::ThreadId, std::optional<Batch> input) -> OpResult {
          if (input.has_value()) {
            std::lock_guard<std::mutex> lock(mutex_);
            rows_[input->source] += input->rows;
          }
          return OpOutput::PipeSinkNeedsMore();
        };
  }

  long Rows(int source) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = rows_.find(source);
    return it == rows_.end() ? 0 : it->second;
  }

 private:
  mutable std::mutex mutex_;
  std::map<int, long> rows_;
};

// --- Driving the lanes by hand -------------------------------------------------------

class FlagResumer final : public bp::Resumer {
 public:
  void Resume() override { resumed_.store(true); }
  bool IsResumed() const override { return resumed_.load(); }

 private:
  std::atomic_bool resumed_{false};
};

class ListAwaiter final : public bp::Awaiter {
 public:
  explicit ListAwaiter(std::vector<std::shared_ptr<bp::Resumer>> resumers)
      : resumers_(std::move(resumers)) {}

  /// Whether a resumer it waits on was resumed: the task may run again.
  bool Ready() const {
    return std::any_of(resumers_.begin(), resumers_.end(),
                       [](const auto& resumer) { return resumer->IsResumed(); });
  }

 private:
  std::vector<std::shared_ptr<bp::Resumer>> resumers_;
};

bool Ready(const TaskStatus& blocked) {
  return static_cast<const ListAwaiter&>(*blocked.GetAwaiter()).Ready();
}

TaskContext MakeContext(const QueryContext& query) {
  TaskContext ctx;
  ctx.context = &query;
  ctx.resumer_factory = []() -> Result<std::shared_ptr<bp::Resumer>> {
    return std::shared_ptr<bp::Resumer>(std::make_shared<FlagResumer>());
  };
  ctx.awaiter_factory = [](std::vector<std::shared_ptr<bp::Resumer>> resumers)
      -> Result<std::shared_ptr<bp::Awaiter>> {
    return std::shared_ptr<bp::Awaiter>(
        std::make_shared<ListAwaiter>(std::move(resumers)));
  };
  return ctx;
}

constexpr int kMaxRounds = 10'000;
constexpr int kMaxSteps = 100'000;

/// Steps the lanes of `group` round-robin on this thread, as a single-threaded
/// scheduler would, until every lane has finished. A blocked lane is skipped until a
/// resumer it waits on is resumed. `after_step` runs after every step, with the lanes
/// finished so far; tests complete IO there. Fails if a lane errs, is cancelled, or
/// does not finish within `kMaxRounds` rounds.
void RunRoundRobin(const TaskGroup& group, const TaskContext& ctx,
                   const std::function<void(const std::vector<bool>&)>& after_step = {}) {
  const auto dop = group.NumTasks();
  std::vector<bool> finished(dop, false);
  std::vector<std::optional<TaskStatus>> blocked(dop);
  for (int round = 0; round < kMaxRounds; ++round) {
    if (std::find(finished.begin(), finished.end(), false) == finished.end()) {
      return;
    }
    for (bp::TaskId lane = 0; lane < dop; ++lane) {
      if (finished[lane] || (blocked[lane].has_value() && !Ready(*blocked[lane]))) {
        continue;
      }
      blocked[lane].reset();
      auto status_r = group.Task()(ctx, lane);
      ASSERT_TRUE(status_r.ok())
          << "lane " << lane << ": " << status_r.status().message();
      const auto& status = status_r.ValueOrDie();
      ASSERT_FALSE(status.IsCancelled()) << "lane " << lane;
      finished[lane] = status.IsFinished();
      if (status.IsBlocked()) {
        blocked[lane] = status;
      }
      if (after_step) {
        after_step(finished);
      }
    }
  }
  FAIL() << "the lanes did not finish within " << kMaxRounds << " rounds";
}

/// Runs each lane of `group` on a thread of its own, as a thread-per-lane scheduler
/// would; a blocked lane waits until a resumer it waits on is resumed. Fails if a lane
/// errs, is cancelled, or does not finish within `kMaxSteps` steps.
void RunOnThreads(const TaskGroup& group, const TaskContext& ctx) {
  const auto dop = group.NumTasks();
  std::vector<std::string> failures(dop);
  std::vector<std::thread> threads;
  for (bp::TaskId lane = 0; lane < dop; ++lane) {
    threads.emplace_back([&, lane] {
      for (int step = 0; step < kMaxSteps; ++step) {
        auto status_r = group.Task()(ctx, lane);
        if (!status_r.ok()) {
          failures[lane] = status_r.status().message();
          return;
        }
        const auto& status = status_r.ValueOrDie();
        if (status.IsFinished()) {
          return;
        }
        if (status.IsCancelled()) {
          failures[lane] = "cancelled";
          return;
        }
        if (status.IsBlocked()) {
          const auto deadline =
              std::chrono::steady_clock::now() + std::chrono::seconds(5);
          while (!Ready(status)) {
            if (std::chrono::steady_clock::now() > deadline) {
              failures[lane] = "blocked for good";
              return;
            }
            std::this_thread::yield();
          }
        }
      }
      failures[lane] = "did not finish";
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  for (bp::TaskId lane = 0; lane < dop; ++lane) {
    EXPECT_EQ(failures[lane], "") << "lane " << lane;
  }
}

enum class Runtime { kStateMachine, kCoroutine };

TaskGroup MakeGroup(const bp::PipelineExec<Traits>& exec, Runtime runtime,
                    std::size_t stage_id = 0) {
  const auto& stage = exec.Pipelinexes().at(stage_id);
  return runtime == Runtime::kStateMachine ? stage.PipeExec().TaskGroup()
                                           : stage.PipeExecCoro().TaskGroup();
}

class EarlyTerminationTest : public ::testing::TestWithParam<Runtime> {};

INSTANTIATE_TEST_SUITE_P(Runtimes, EarlyTerminationTest,
                         ::testing::Values(Runtime::kStateMachine, Runtime::kCoroutine),
                         [](const auto& info) {
                           return info.param == Runtime::kStateMachine ? "StateMachine"
                                                                       : "Coroutine";
                         });

constexpr Scope kLimitScope = 0;

// --- The cases -----------------------------------------------------------------------

// dop > 1: the lanes share the LIMIT, so they count against one limit and share its
// flag. Each lane runs on a thread of its own; every lane's source sees the flag,
// whichever lane set it, and the drains run as usual.
TEST_P(EarlyTerminationTest, LanesShareTheFlag) {
  constexpr std::size_t kDop = 4;
  constexpr long kLimit = 10;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource source(/*id=*/0, kDop, kLimitScope, /*batch_rows=*/3);  // endless
  LimitPipe limit(kLimit, kLimitScope);
  DrainProbePipe probe(kDop);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline("Limit", {{&source, {&limit, &probe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);

  ASSERT_NO_FATAL_FAILURE(RunOnThreads(MakeGroup(exec, GetParam()), MakeContext(query)));

  EXPECT_TRUE(query.InputStopped(kLimitScope));
  EXPECT_EQ(sink.Rows(0), kLimit);
  for (bp::ThreadId lane = 0; lane < kDop; ++lane) {
    EXPECT_TRUE(source.Stopped(lane)) << lane;
    EXPECT_EQ(probe.Drains(lane), 1) << lane;
  }
}

// The same, a step at a time: the fourth lane's batch is cut to the one row left and
// sets the flag. The other lanes, which did not set it, stop on their next call too.
TEST_P(EarlyTerminationTest, LanesThatDidNotSetTheFlagStopOnTheirNextCall) {
  constexpr std::size_t kDop = 4;
  constexpr long kLimit = 10;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource source(/*id=*/0, kDop, kLimitScope, /*batch_rows=*/3);  // endless
  LimitPipe limit(kLimit, kLimitScope);
  DrainProbePipe probe(kDop);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline("Limit", {{&source, {&limit, &probe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);

  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam()), MakeContext(query)));

  EXPECT_EQ(sink.Rows(0), kLimit);
  for (bp::ThreadId lane = 0; lane < kDop; ++lane) {
    EXPECT_EQ(source.Batches(lane), 1) << lane;
    EXPECT_TRUE(source.Stopped(lane)) << lane;
    EXPECT_EQ(probe.Drains(lane), 1) << lane;
  }
}

// A stage with two channels into one sink, only the first through the LIMIT. Only the
// first channel stops. The second one's source checks a flag of its own, which nothing
// sets, and runs to its end.
TEST_P(EarlyTerminationTest, OnlyTheLimitedChannelStops) {
  constexpr std::size_t kDop = 2;
  constexpr long kLimit = 5;
  constexpr Scope kOtherScope = 1;
  QueryContext query(/*num_scopes=*/2);
  StoppableSource limited(/*id=*/0, kDop, kLimitScope, /*batch_rows=*/2);  // endless
  StoppableSource other(/*id=*/1, kDop, kOtherScope, /*batch_rows=*/2,
                        /*num_batches=*/4);
  LimitPipe limit(kLimit, kLimitScope);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline("TwoChannels", {{&limited, {&limit}}, {&other, {}}},
                                &sink);
  auto exec = bp::Compile(pipeline, kDop);

  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam()), MakeContext(query)));

  EXPECT_EQ(sink.Rows(0), kLimit);
  EXPECT_EQ(sink.Rows(1), static_cast<long>(kDop) * 4 * 2);
  EXPECT_TRUE(query.InputStopped(kLimitScope));
  EXPECT_FALSE(query.InputStopped(kOtherScope));
  for (bp::ThreadId lane = 0; lane < kDop; ++lane) {
    EXPECT_TRUE(limited.Stopped(lane)) << lane;
    EXPECT_FALSE(other.Stopped(lane)) << lane;
    EXPECT_EQ(other.Batches(lane), 4) << lane;
  }
}

// Two channels share the LIMIT (fan-in, as from a UNION ALL). Both sources feed it, so
// both check its flag: a source that did not would run on without end. The pipe after
// the LIMIT is drained once per lane, after both channels, as usual.
TEST_P(EarlyTerminationTest, EverySourceFeedingASharedPipeChecksTheFlag) {
  constexpr std::size_t kDop = 2;
  constexpr long kLimit = 7;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource left(/*id=*/0, kDop, kLimitScope, /*batch_rows=*/2);   // endless
  StoppableSource right(/*id=*/1, kDop, kLimitScope, /*batch_rows=*/3);  // endless
  LimitPipe limit(kLimit, kLimitScope);
  DrainProbePipe probe(kDop);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline(
      "SharedLimit", {{&left, {&limit, &probe}}, {&right, {&limit, &probe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);

  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam()), MakeContext(query)));

  EXPECT_EQ(sink.Rows(0) + sink.Rows(1), kLimit);
  for (bp::ThreadId lane = 0; lane < kDop; ++lane) {
    EXPECT_TRUE(left.Stopped(lane)) << lane;
    EXPECT_TRUE(right.Stopped(lane)) << lane;
    EXPECT_EQ(probe.Drains(lane), 1) << lane;
  }
}

// The LIMIT is satisfied while the pipe before it still has output pending
// (SOURCE_PIPE_HAS_MORE). The runtime delivers that output before it calls the source
// again, and the LIMIT drops it; the same goes for the pipe's drain output.
TEST_P(EarlyTerminationTest, UpstreamOutputInFlightIsDropped) {
  constexpr int kTail = 1;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource source(/*id=*/0, /*dop=*/1, kLimitScope, /*batch_rows=*/2);  // endless
  ExplodePipe explode(/*dop=*/1, /*copies=*/3, /*tail_source=*/kTail);
  LimitPipe limit(/*limit=*/3, kLimitScope);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline("InFlight", {{&source, {&explode, &limit}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);

  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam()), MakeContext(query)));

  // The first copy passes whole; the second is cut to the one row left and sets the
  // flag. The source is called once more, after the third copy, and stops.
  EXPECT_EQ(sink.Rows(0), 3);
  EXPECT_EQ(source.Batches(0), 1);
  EXPECT_TRUE(source.Stopped(0));
  // The third copy was in flight, and the drain's tail came after the flag: both
  // dropped.
  EXPECT_EQ(explode.Emitted(0), 3);
  EXPECT_EQ(explode.Drains(0), 1);
  EXPECT_EQ(sink.Rows(kTail), 0);
  EXPECT_EQ(limit.DroppedBatches(), 2);
  EXPECT_EQ(limit.DroppedRows(), 2 + 1);
}

// The LIMIT ends the first stage early. The stage after it, rooted at the implicit
// source of a pipe after the LIMIT, still runs to its end: that source does not feed
// the LIMIT, so it does not check the LIMIT's flag, which is set by then.
TEST_P(EarlyTerminationTest, ALaterStageStillRunsToItsEnd) {
  constexpr std::size_t kDop = 2;
  constexpr long kLimit = 7;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource source(/*id=*/0, kDop, kLimitScope, /*batch_rows=*/2);  // endless
  LimitPipe limit(kLimit, kLimitScope);
  StageBreakPipe stage_break(kDop);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline("TwoStages", {{&source, {&limit, &stage_break}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  ASSERT_EQ(exec.Pipelinexes().size(), 2u);
  const auto ctx = MakeContext(query);

  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam(), 0), ctx));
  EXPECT_TRUE(query.InputStopped(kLimitScope));
  EXPECT_EQ(sink.Rows(0), 0);  // held back for the next stage
  for (bp::ThreadId lane = 0; lane < kDop; ++lane) {
    EXPECT_TRUE(source.Stopped(lane)) << lane;
  }

  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam(), 1), ctx));
  EXPECT_EQ(sink.Rows(0), kLimit);
}

// Lane 1's source waits for IO when lane 0 satisfies the LIMIT. A blocked source cannot
// see the flag: lane 0 finishes while lane 1 still waits. Once the IO completes, lane
// 1's source is called again, sees the flag, and returns FINISHED without producing
// anything.
TEST_P(EarlyTerminationTest, ABlockedSourceSeesTheFlagOnceResumed) {
  constexpr std::size_t kDop = 2;
  constexpr long kLimit = 4;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource source(/*id=*/0, kDop, kLimitScope, /*batch_rows=*/1,
                         /*num_batches=*/std::nullopt, /*io_lanes=*/{1});  // endless
  LimitPipe limit(kLimit, kLimitScope);
  CountingSink sink;
  bp::Pipeline<Traits> pipeline("Blocked", {{&source, {&limit}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);

  bool waiting_when_lane_0_finished = false;
  auto complete_io_once_lane_0_finished = [&](const std::vector<bool>& finished) {
    if (finished[0] && source.WaitingForIo(1)) {
      waiting_when_lane_0_finished = query.InputStopped(kLimitScope);
      source.CompleteIo(1);
    }
  };
  ASSERT_NO_FATAL_FAILURE(RunRoundRobin(MakeGroup(exec, GetParam()), MakeContext(query),
                                        complete_io_once_lane_0_finished));

  EXPECT_TRUE(waiting_when_lane_0_finished);
  EXPECT_EQ(sink.Rows(0), kLimit);
  EXPECT_EQ(source.Batches(0), kLimit);
  EXPECT_EQ(source.Batches(1), 0);
  EXPECT_TRUE(source.Stopped(0));
  EXPECT_TRUE(source.Stopped(1));
}

}  // namespace
}  // namespace bp::early_termination_test
