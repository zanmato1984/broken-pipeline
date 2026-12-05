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

// Dependency-free tests of the header-only core: a hand-written Traits binding (no
// Apache Arrow, no Folly) driven by plain std::threads.

#include <broken_pipeline/broken_pipeline.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace bp::core_test {
namespace {

// The minimal Traits binding from the README...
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

struct MinimalTraits {
  using Batch = long;
  using Status = core_test::Status;

  template <class T>
  using Result = core_test::Result<T>;
};

// ...plus the optional hook that turns operator protocol violations into errors.
struct Traits : MinimalTraits {
  static Status ProtocolError(std::string_view message) {
    return Status("protocol: " + std::string(message));
  }
};

static_assert(bp::PipelineBreaker<MinimalTraits>);
static_assert(bp::PipelineBreaker<Traits>);

using OpOutput = bp::OpOutput<Traits>;
using OpResult = bp::OpResult<Traits>;
using TaskContext = bp::TaskContext<Traits>;
using TaskStatus = bp::TaskStatus;
using TaskGroup = bp::TaskGroup<Traits>;

/// Resumer/awaiter pair for driving tasks by hand.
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
      : resumers(std::move(resumers)) {}
  std::vector<std::shared_ptr<bp::Resumer>> resumers;
};

template <class T = Traits>
bp::TaskContext<T> MakeContext() {
  bp::TaskContext<T> ctx;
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

/// Emits 1..n on every lane; blocks once before the first batch if requested.
class RangeSource final : public bp::SourceOp<Traits> {
 public:
  RangeSource(std::size_t dop, long n, bool block_first = false)
      : n_(n), next_(dop, 1), blocked_(dop, block_first ? 0 : 1) {}

  bp::PipelineSource<Traits> Source() override {
    return [this](const TaskContext& ctx, bp::ThreadId lane) -> OpResult {
      if (!blocked_[lane]) {
        blocked_[lane] = 1;
        auto resumer_r = ctx.resumer_factory();
        if (!resumer_r.ok()) {
          return resumer_r.status();
        }
        return OpOutput::Blocked(std::move(resumer_r).ValueOrDie());
      }
      if (next_[lane] <= n_) {
        return OpOutput::SourcePipeHasMore(next_[lane]++);
      }
      return OpOutput::Finished();
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }

 private:
  long n_;
  std::vector<long> next_;
  std::vector<char> blocked_;  // not vector<bool>: lanes write concurrently
};

/// Squares batches; fails on `fail_on` if set.
class SquarePipe final : public bp::PipeOp<Traits> {
 public:
  explicit SquarePipe(std::optional<long> fail_on = std::nullopt) : fail_on_(fail_on) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return
        [this](const TaskContext&, bp::ThreadId, std::optional<long> input) -> OpResult {
          if (!input.has_value()) {
            return OpOutput::PipeSinkNeedsMore();
          }
          if (fail_on_ == *input) {
            return Status("boom");
          }
          return OpOutput::PipeEven(*input * *input);
        };
  }
  bp::PipelineDrain<Traits> Drain() override { return {}; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

 private:
  std::optional<long> fail_on_;
};

/// Sums every batch and records the peak number of lanes inside Sink() at once.
class SumSink final : public bp::SinkOp<Traits> {
 public:
  explicit SumSink(std::size_t rendezvous = 1) : rendezvous_(rendezvous) {}

  bp::PipelineSink<Traits> Sink() override {
    return [this](const TaskContext&, bp::ThreadId,
                  std::optional<long> input) -> OpResult {
      const auto now = inside.fetch_add(1) + 1;
      auto peak_seen = peak.load();
      while (now > peak_seen && !peak.compare_exchange_weak(peak_seen, now)) {
      }
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (peak.load() < rendezvous_ && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      sum.fetch_add(input.value_or(0));
      inside.fetch_sub(1);
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

  std::atomic<long> sum{0};
  std::atomic<std::size_t> inside{0};
  std::atomic<std::size_t> peak{0};

 private:
  std::size_t rendezvous_;
};

/// Drives one task instance to completion, resuming whatever it blocks on.
Result<TaskStatus> Drive(const TaskGroup& group, bp::TaskId task_id) {
  const auto ctx = MakeContext();
  for (int i = 0; i < 10'000; ++i) {
    auto status_r = group.Task()(ctx, task_id);
    if (!status_r.ok()) {
      return status_r;
    }
    const auto& status = status_r.ValueOrDie();
    if (status.IsFinished() || status.IsCancelled()) {
      return status_r;
    }
    if (status.IsBlocked()) {
      auto* awaiter = dynamic_cast<ListAwaiter*>(status.GetAwaiter().get());
      for (auto& resumer : awaiter->resumers) {
        resumer->Resume();
      }
    }
  }
  return Status("task did not finish");
}

enum class Runtime { kStateMachine, kCoroutine };

template <class T>
bp::TaskGroup<T> MakeGroup(const bp::PipelineExec<T>& exec, Runtime runtime,
                           std::size_t stage_id = 0) {
  const auto& stage = exec.Pipelinexes().at(stage_id);
  return runtime == Runtime::kStateMachine ? stage.PipeExec().TaskGroup()
                                           : stage.PipeExecCoro().TaskGroup();
}

class CoreTest : public ::testing::TestWithParam<Runtime> {};

INSTANTIATE_TEST_SUITE_P(Runtimes, CoreTest,
                         ::testing::Values(Runtime::kStateMachine, Runtime::kCoroutine),
                         [](const auto& info) {
                           return info.param == Runtime::kStateMachine ? "StateMachine"
                                                                       : "Coroutine";
                         });

TEST_P(CoreTest, RunsSourcePipeSinkWithBlockingSource) {
  RangeSource source(/*dop=*/1, /*n=*/10, /*block_first=*/true);
  SquarePipe pipe;
  SumSink sink;
  bp::Pipeline<Traits> pipeline("P", {{&source, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);

  auto status_r = Drive(MakeGroup(exec, GetParam()), 0);
  ASSERT_TRUE(status_r.ok()) << status_r.status().message();
  EXPECT_TRUE(status_r.ValueOrDie().IsFinished());
  EXPECT_EQ(sink.sum.load(), 385);  // 1^2 + ... + 10^2
}

TEST_P(CoreTest, TaskInstancesRunInParallel) {
  constexpr std::size_t kDop = 4;
  RangeSource source(kDop, /*n=*/25);
  SquarePipe pipe;
  SumSink sink(/*rendezvous=*/kDop);
  bp::Pipeline<Traits> pipeline("P", {{&source, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  auto group = MakeGroup(exec, GetParam());

  std::vector<Result<TaskStatus>> results(kDop, Status("not run"));
  std::vector<std::thread> threads;
  for (std::size_t task_id = 0; task_id < kDop; ++task_id) {
    threads.emplace_back([&, task_id] { results[task_id] = Drive(group, task_id); });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  for (const auto& result : results) {
    ASSERT_TRUE(result.ok()) << result.status().message();
    EXPECT_TRUE(result.ValueOrDie().IsFinished());
  }
  EXPECT_EQ(sink.peak.load(), kDop);
  EXPECT_EQ(sink.sum.load(), static_cast<long>(kDop) * 5525);  // 1^2 + ... + 25^2
}

TEST_P(CoreTest, ErrorIsReturnedOnceThenEveryLaneIsCancelled) {
  constexpr std::size_t kDop = 2;
  RangeSource source(kDop, /*n=*/10);
  SquarePipe pipe(/*fail_on=*/3);
  SumSink sink;
  bp::Pipeline<Traits> pipeline("P", {{&source, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  auto group = MakeGroup(exec, GetParam());

  auto status_r = Drive(group, 0);
  ASSERT_FALSE(status_r.ok());
  EXPECT_EQ(status_r.status().message(), "boom");

  const auto ctx = MakeContext();
  for (bp::TaskId task_id = 0; task_id < kDop; ++task_id) {
    auto next_r = group.Task()(ctx, task_id);
    ASSERT_TRUE(next_r.ok());
    EXPECT_TRUE(next_r.ValueOrDie().IsCancelled());
  }
}

// --- Both runtimes take exactly the same steps -----------------------------------

/// Emits each input, then (re-entered without input) the input + 1000: exercises
/// SOURCE_PIPE_HAS_MORE. Its drain emits two batches per lane.
class ExpandPipe final : public bp::PipeOp<Traits> {
 public:
  explicit ExpandPipe(std::size_t dop) : pending_(dop), drained_(dop, 0) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane,
                  std::optional<long> input) -> OpResult {
      if (input.has_value()) {
        pending_[lane] = *input + 1000;
        return OpOutput::SourcePipeHasMore(*input);
      }
      if (pending_[lane].has_value()) {
        return OpOutput::PipeEven(*std::exchange(pending_[lane], std::nullopt));
      }
      return Status("ExpandPipe re-entered with nothing pending");
    };
  }
  bp::PipelineDrain<Traits> Drain() override {
    return [this](const TaskContext&, bp::ThreadId lane) -> OpResult {
      if (drained_[lane] < 2) {
        return OpOutput::SourcePipeHasMore(-(++drained_[lane]));
      }
      return OpOutput::Finished();
    };
  }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

 private:
  std::vector<std::optional<long>> pending_;
  std::vector<long> drained_;
};

/// Passes batches through, yielding (PIPE_YIELD / PIPE_YIELD_BACK) on every 4th one.
class YieldPipe final : public bp::PipeOp<Traits> {
 public:
  explicit YieldPipe(std::size_t dop) : lanes_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane,
                  std::optional<long> input) -> OpResult {
      auto& l = lanes_[lane];
      if (l.phase == 1) {
        l.phase = 2;
        return OpOutput::PipeYieldBack();
      }
      if (l.phase == 2) {
        l.phase = 0;
        return OpOutput::PipeEven(l.held);
      }
      if (!input.has_value()) {
        return Status("YieldPipe re-entered without input");
      }
      if (++l.count % 4 == 0) {
        l.held = *input;
        l.phase = 1;
        return OpOutput::PipeYield();
      }
      return OpOutput::PipeEven(*input);
    };
  }
  bp::PipelineDrain<Traits> Drain() override { return {}; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

 private:
  struct Lane {
    int phase = 0;
    long count = 0;
    long held = 0;
  };
  std::vector<Lane> lanes_;
};

/// Records every batch per lane; blocks after every 5th one.
class RecordingSink final : public bp::SinkOp<Traits> {
 public:
  explicit RecordingSink(std::size_t dop) : batches(dop), counts_(dop, 0) {}

  bp::PipelineSink<Traits> Sink() override {
    return [this](const TaskContext& ctx, bp::ThreadId lane,
                  std::optional<long> input) -> OpResult {
      if (!input.has_value()) {  // re-entered after blocking
        return OpOutput::PipeSinkNeedsMore();
      }
      batches[lane].push_back(*input);
      if (++counts_[lane] % 5 == 0) {
        auto resumer_r = ctx.resumer_factory();
        if (!resumer_r.ok()) {
          return resumer_r.status();
        }
        return OpOutput::Blocked(std::move(resumer_r).ValueOrDie());
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

  std::vector<std::vector<long>> batches;

 private:
  std::vector<long> counts_;
};

std::string Kind(const TaskStatus& status) {
  if (status.IsContinue()) return "continue";
  if (status.IsBlocked()) return "blocked";
  if (status.IsYield()) return "yield";
  if (status.IsFinished()) return "finished";
  if (status.IsCancelled()) return "cancelled";
  return "?";
}

struct Trace {
  std::vector<std::string> steps;          // "<lane>:<status>", in call order
  std::vector<std::vector<long>> batches;  // what the sink saw, per lane
};

/// Steps every lane round-robin on this thread, resuming whatever blocks.
Trace RunTwoChannelPipeline(Runtime runtime) {
  constexpr std::size_t kDop = 2;
  RangeSource source1(kDop, /*n=*/9, /*block_first=*/true);
  RangeSource source2(kDop, /*n=*/6);
  ExpandPipe expand(kDop);
  YieldPipe yield(kDop);
  RecordingSink sink(kDop);
  bp::Pipeline<Traits> pipeline(
      "P", {{&source1, {&expand, &yield}}, {&source2, {&yield}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  auto group = MakeGroup(exec, runtime);
  const auto ctx = MakeContext();

  Trace trace;
  std::vector<bool> done(kDop, false);
  for (int round = 0; round < 10'000; ++round) {
    for (bp::TaskId lane = 0; lane < kDop; ++lane) {
      if (done[lane]) {
        continue;
      }
      auto status_r = group.Task()(ctx, lane);
      if (!status_r.ok()) {
        trace.steps.push_back(std::to_string(lane) + ":error " +
                              status_r.status().message());
        done[lane] = true;
        continue;
      }
      const auto& status = status_r.ValueOrDie();
      trace.steps.push_back(std::to_string(lane) + ":" + Kind(status));
      if (status.IsBlocked()) {
        for (auto& resumer :
             dynamic_cast<ListAwaiter*>(status.GetAwaiter().get())->resumers) {
          resumer->Resume();
        }
      }
      done[lane] = status.IsFinished() || status.IsCancelled();
    }
    if (std::find(done.begin(), done.end(), false) == done.end()) {
      break;
    }
  }
  trace.batches = std::move(sink.batches);
  return trace;
}

TEST(CoreRuntimeParityTest, StateMachineAndCoroutineTakeTheSameSteps) {
  const auto state_machine = RunTwoChannelPipeline(Runtime::kStateMachine);
  const auto coroutine = RunTwoChannelPipeline(Runtime::kCoroutine);

  // Sanity: the run exercised every kind of step and finished every lane.
  for (const char* kind : {":continue", ":blocked", ":yield"}) {
    EXPECT_TRUE(std::any_of(state_machine.steps.begin(), state_machine.steps.end(),
                            [&](const auto& step) { return step.ends_with(kind); }))
        << kind;
  }
  EXPECT_EQ(std::count_if(state_machine.steps.begin(), state_machine.steps.end(),
                          [](const auto& step) { return step.ends_with(":finished"); }),
            2);
  // Per lane: 9 inputs, each expanded to 2, plus 2 drained batches, plus 6 from source2.
  for (const auto& lane : state_machine.batches) {
    EXPECT_EQ(lane.size(), 9u * 2 + 2 + 6);
  }

  EXPECT_EQ(state_machine.steps, coroutine.steps);
  EXPECT_EQ(state_machine.batches, coroutine.batches);
}

// --- Move-only batches -------------------------------------------------------------

struct MoveOnlyTraits {
  using Batch = std::unique_ptr<long>;
  using Status = core_test::Status;

  template <class T>
  using Result = core_test::Result<T>;
};

static_assert(bp::PipelineBreaker<MoveOnlyTraits>);

class MoveOnlySource final : public bp::SourceOp<MoveOnlyTraits> {
 public:
  bp::PipelineSource<MoveOnlyTraits> Source() override {
    return [this](const bp::TaskContext<MoveOnlyTraits>&,
                  bp::ThreadId) -> bp::OpResult<MoveOnlyTraits> {
      if (next_ <= 4) {
        return bp::OpOutput<MoveOnlyTraits>::SourcePipeHasMore(
            std::make_unique<long>(next_++));
      }
      return bp::OpOutput<MoveOnlyTraits>::Finished();
    };
  }
  std::vector<bp::TaskGroup<MoveOnlyTraits>> Frontend() override { return {}; }
  std::optional<bp::TaskGroup<MoveOnlyTraits>> Backend() override { return std::nullopt; }

 private:
  long next_ = 1;
};

class MoveOnlySquarePipe final : public bp::PipeOp<MoveOnlyTraits> {
 public:
  bp::PipelinePipe<MoveOnlyTraits> Pipe() override {
    return
        [](const bp::TaskContext<MoveOnlyTraits>&, bp::ThreadId,
           std::optional<std::unique_ptr<long>> input) -> bp::OpResult<MoveOnlyTraits> {
          auto batch = std::move(*input);
          *batch *= *batch;
          return bp::OpOutput<MoveOnlyTraits>::PipeEven(std::move(batch));
        };
  }
  bp::PipelineDrain<MoveOnlyTraits> Drain() override { return {}; }
  std::unique_ptr<bp::SourceOp<MoveOnlyTraits>> ImplicitSource() override {
    return nullptr;
  }
};

class MoveOnlySumSink final : public bp::SinkOp<MoveOnlyTraits> {
 public:
  bp::PipelineSink<MoveOnlyTraits> Sink() override {
    return
        [this](
            const bp::TaskContext<MoveOnlyTraits>&, bp::ThreadId,
            std::optional<std::unique_ptr<long>> input) -> bp::OpResult<MoveOnlyTraits> {
          sum += **input;
          return bp::OpOutput<MoveOnlyTraits>::PipeSinkNeedsMore();
        };
  }
  std::vector<bp::TaskGroup<MoveOnlyTraits>> Frontend() override { return {}; }
  std::optional<bp::TaskGroup<MoveOnlyTraits>> Backend() override { return std::nullopt; }
  std::unique_ptr<bp::SourceOp<MoveOnlyTraits>> ImplicitSource() override {
    return nullptr;
  }

  long sum = 0;
};

TEST_P(CoreTest, MoveOnlyBatches) {
  MoveOnlySource source;
  MoveOnlySquarePipe pipe;
  MoveOnlySumSink sink;
  bp::Pipeline<MoveOnlyTraits> pipeline("P", {{&source, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  auto group = MakeGroup(exec, GetParam());
  const auto ctx = MakeContext<MoveOnlyTraits>();

  Result<TaskStatus> status_r = TaskStatus::Continue();
  for (int i = 0; i < 100 && status_r.ok() && !status_r.ValueOrDie().IsFinished(); ++i) {
    status_r = group.Task()(ctx, 0);
  }
  ASSERT_TRUE(status_r.ok()) << status_r.status().message();
  EXPECT_TRUE(status_r.ValueOrDie().IsFinished());
  EXPECT_EQ(sink.sum, 30);  // 1 + 4 + 9 + 16
}

// --- Operator protocol violations --------------------------------------------------

/// Emits one batch per lane.
template <class T>
class OneBatchSource final : public bp::SourceOp<T> {
 public:
  bp::PipelineSource<T> Source() override {
    return [this](const bp::TaskContext<T>&, bp::ThreadId) -> bp::OpResult<T> {
      if (!emitted_.exchange(true)) {
        return bp::OpOutput<T>::SourcePipeHasMore(7);
      }
      return bp::OpOutput<T>::Finished();
    };
  }
  std::vector<bp::TaskGroup<T>> Frontend() override { return {}; }
  std::optional<bp::TaskGroup<T>> Backend() override { return std::nullopt; }

 private:
  std::atomic_bool emitted_{false};
};

/// A sink must never return PIPE_EVEN.
template <class T>
class PipeEvenSink final : public bp::SinkOp<T> {
 public:
  bp::PipelineSink<T> Sink() override {
    return [](const bp::TaskContext<T>&, bp::ThreadId,
              std::optional<long> input) -> bp::OpResult<T> {
      return bp::OpOutput<T>::PipeEven(*input);
    };
  }
  std::vector<bp::TaskGroup<T>> Frontend() override { return {}; }
  std::optional<bp::TaskGroup<T>> Backend() override { return std::nullopt; }
  std::unique_ptr<bp::SourceOp<T>> ImplicitSource() override { return nullptr; }
};

TEST_P(CoreTest, ProtocolViolationIsAnErrorWithTheHook) {
  OneBatchSource<Traits> source;
  PipeEvenSink<Traits> sink;
  bp::Pipeline<Traits> pipeline("P", {{&source, {}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  auto group = MakeGroup(exec, GetParam());
  const auto ctx = MakeContext();

  auto status_r = group.Task()(ctx, 0);
  ASSERT_FALSE(status_r.ok());
  EXPECT_EQ(status_r.status().message(),
            "protocol: a sink must return PIPE_SINK_NEEDS_MORE or BLOCKED");

  auto next_r = group.Task()(ctx, 0);
  ASSERT_TRUE(next_r.ok());
  EXPECT_TRUE(next_r.ValueOrDie().IsCancelled());
}

TEST_P(CoreTest, ProtocolViolationAbortsWithoutTheHook) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_DEATH(
      {
        OneBatchSource<MinimalTraits> source;
        PipeEvenSink<MinimalTraits> sink;
        bp::Pipeline<MinimalTraits> pipeline("P", {{&source, {}}}, &sink);
        auto exec = bp::Compile(pipeline, /*dop=*/1);
        auto group = MakeGroup(exec, GetParam());
        (void)group.Task()(MakeContext<MinimalTraits>(), 0);
      },
      "operator protocol violation: a sink must return PIPE_SINK_NEEDS_MORE or BLOCKED");
}

// --- Operator exceptions -----------------------------------------------------------

/// Squares batches; throws on `throw_on`.
class ThrowingPipe final : public bp::PipeOp<Traits> {
 public:
  explicit ThrowingPipe(long throw_on) : throw_on_(throw_on) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return
        [this](const TaskContext&, bp::ThreadId, std::optional<long> input) -> OpResult {
          if (*input == throw_on_) {
            throw std::runtime_error("pipe exploded");
          }
          return OpOutput::PipeEven(*input * *input);
        };
  }
  bp::PipelineDrain<Traits> Drain() override { return {}; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

 private:
  long throw_on_;
};

TEST_P(CoreTest, OperatorExceptionPropagatesAndCancelsThePlan) {
  constexpr std::size_t kDop = 2;
  RangeSource source(kDop, /*n=*/10);
  ThrowingPipe pipe(/*throw_on=*/3);
  SumSink sink;
  bp::Pipeline<Traits> pipeline("P", {{&source, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  auto group = MakeGroup(exec, GetParam());
  const auto ctx = MakeContext();

  EXPECT_THROW(
      {
        for (int i = 0; i < 10; ++i) {
          (void)group.Task()(ctx, 0);
        }
      },
      std::runtime_error);
  // The batch in flight is not silently dropped by a later call: every lane is
  // cancelled, as after an error.
  for (bp::TaskId task_id = 0; task_id < kDop; ++task_id) {
    auto next_r = group.Task()(ctx, task_id);
    ASSERT_TRUE(next_r.ok());
    EXPECT_TRUE(next_r.ValueOrDie().IsCancelled());
  }
  EXPECT_EQ(sink.sum.load(), 1 + 4);
}

// --- Compilation -------------------------------------------------------------------

/// Emits `values` on lane 0 only. Named, for topology checks.
class ListSource final : public bp::SourceOp<Traits> {
 public:
  explicit ListSource(std::string name, std::vector<long> values = {})
      : bp::SourceOp<Traits>(std::move(name)), values_(std::move(values)) {}

  bp::PipelineSource<Traits> Source() override {
    return [this](const TaskContext&, bp::ThreadId lane) -> OpResult {
      if (lane == 0 && next_ < values_.size()) {
        return OpOutput::SourcePipeHasMore(values_[next_++]);
      }
      return OpOutput::Finished();
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }

 private:
  std::vector<long> values_;
  std::size_t next_ = 0;
};

/// Passes batches through; its implicit source (if named) emits `implicit_values`.
class SplittingPipe final : public bp::PipeOp<Traits> {
 public:
  SplittingPipe(std::string name, std::string implicit_name = {},
                std::vector<long> implicit_values = {})
      : bp::PipeOp<Traits>(std::move(name)),
        implicit_name_(std::move(implicit_name)),
        implicit_values_(std::move(implicit_values)) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [](const TaskContext&, bp::ThreadId, std::optional<long> input) -> OpResult {
      return OpOutput::PipeEven(*input);
    };
  }
  bp::PipelineDrain<Traits> Drain() override { return {}; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override {
    if (implicit_name_.empty()) {
      return nullptr;
    }
    return std::make_unique<ListSource>(implicit_name_, implicit_values_);
  }

 private:
  std::string implicit_name_;
  std::vector<long> implicit_values_;
};

std::vector<std::vector<std::string>> StageSources(const bp::PipelineExec<Traits>& exec) {
  std::vector<std::vector<std::string>> stages;
  for (const auto& stage : exec.Pipelinexes()) {
    auto& names = stages.emplace_back();
    for (const auto& channel : stage.Channels()) {
      names.push_back(channel.source_op->Name());
    }
  }
  return stages;
}

// A pipe shared by two channels hands its implicit source to a stage after every stage
// that feeds it, and everything downstream of that implicit source moves too.
TEST(CoreCompileTest, StagesComeAfterEveryFeederOfASharedPipe) {
  ListSource src_a("SrcA"), src_b("SrcB");
  SplittingPipe px("PX", "SX"), py("PY", "SY"), q("Q", "SQ"), r("R", "SR");
  SumSink sink;
  bp::Pipeline<Traits> pipeline("P", {{&src_a, {&px, &py}}, {&src_b, {&q, &r, &px}}},
                                &sink);

  auto exec = bp::Compile(pipeline, /*dop=*/1);

  // PX is fed in stages 0 (both channels), 1 (SQ -> R -> PX) and 2 (SR -> PX), so SX
  // runs in stage 3; PY is fed in stages 0 and 3, so SY runs in stage 4.
  using Names = std::vector<std::vector<std::string>>;
  EXPECT_EQ(StageSources(exec),
            (Names{{"SrcA", "SrcB"}, {"SQ"}, {"SR"}, {"SX"}, {"SY"}}));
  auto pipes_of = [&](std::size_t stage_id) {
    std::vector<std::string> names;
    for (auto* pipe : exec.Pipelinexes()[stage_id].Channels()[0].pipe_ops) {
      names.push_back(pipe->Name());
    }
    return names;
  };
  EXPECT_EQ(pipes_of(1), (std::vector<std::string>{"R", "PX"}));
  EXPECT_EQ(pipes_of(2), (std::vector<std::string>{"PX"}));
  EXPECT_EQ(pipes_of(3), (std::vector<std::string>{"PY"}));
  EXPECT_TRUE(pipes_of(4).empty());
  for (std::size_t stage_id = 0; stage_id < exec.Pipelinexes().size(); ++stage_id) {
    EXPECT_EQ(exec.Pipelinexes()[stage_id].NumImplicitSources(), stage_id > 0 ? 1u : 0u);
  }
}

void ExpectCompileError(const bp::Pipeline<Traits>& pipeline, std::size_t dop,
                        const std::string& what) {
  try {
    (void)bp::Compile(pipeline, dop);
    ADD_FAILURE() << "expected std::invalid_argument containing: " << what;
  } catch (const std::invalid_argument& e) {
    EXPECT_NE(std::string(e.what()).find(what), std::string::npos) << e.what();
  }
}

TEST(CoreCompileTest, RejectsInvalidPipelines) {
  ListSource source("Source");
  SplittingPipe looped("Looped", "Implicit");
  SumSink sink;

  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {}}}, &sink), 0,
                     "pipeline 'P': dop must be at least 1");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {}}, {&source, {}}}, &sink), 1,
                     "a source feeds more than one channel");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {&looped, &looped}}}, &sink), 1,
                     "would feed its own implicit source");
}

// The task group of a later stage owns the implicit source it starts from, so it may
// outlive the compiled plan.
TEST_P(CoreTest, TaskGroupKeepsItsImplicitSourcesAlive) {
  ListSource source("Source", {1, 2, 3});
  SplittingPipe pipe("Pipe", "Implicit", {10, 20});
  SumSink sink;
  auto group = [&] {
    bp::Pipeline<Traits> pipeline("P", {{&source, {&pipe}}}, &sink);
    auto exec = bp::Compile(pipeline, /*dop=*/1);
    return MakeGroup(exec, GetParam(), /*stage_id=*/1);
  }();  // the plan is gone

  auto status_r = Drive(group, 0);
  ASSERT_TRUE(status_r.ok()) << status_r.status().message();
  EXPECT_TRUE(status_r.ValueOrDie().IsFinished());
  EXPECT_EQ(sink.sum.load(), 30);
}

TEST(CoreCompileTest, PipelineWithoutImplicitSourcesHasOneStage) {
  RangeSource source1(1, 1);
  RangeSource source2(1, 1);
  SquarePipe pipe;
  SumSink sink;
  bp::Pipeline<Traits> pipeline("P", {{&source1, {&pipe}}, {&source2, {}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/3);

  ASSERT_EQ(exec.Pipelinexes().size(), 1u);
  EXPECT_EQ(exec.Dop(), 3u);
  EXPECT_EQ(exec.Pipelinexes()[0].Channels().size(), 2u);
  EXPECT_EQ(exec.Pipelinexes()[0].NumImplicitSources(), 0u);
}

}  // namespace
}  // namespace bp::core_test
