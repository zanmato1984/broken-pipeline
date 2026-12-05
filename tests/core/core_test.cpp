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
#include <functional>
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
  YieldPipe yield(kDop);  // shared by both channels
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
  bp::Pipeline<Traits> pipeline("P", {{&src_a, {&px, &py}}, {&src_b, {&q, &r, &px, &py}}},
                                &sink);

  auto exec = bp::Compile(pipeline, /*dop=*/1);

  // PX is fed in stages 0 (both channels), 1 (SQ -> R -> PX) and 2 (SR -> PX), so SX
  // runs in stage 3; PY is fed in stages 0 to 3, so SY runs in stage 4.
  using Names = std::vector<std::vector<std::string>>;
  // The checks below index the stages.
  ASSERT_EQ(StageSources(exec),
            (Names{{"SrcA", "SrcB"}, {"SQ"}, {"SR"}, {"SX"}, {"SY"}}));
  auto pipes_of = [&](std::size_t stage_id) {
    std::vector<std::string> names;
    for (auto* pipe : exec.Pipelinexes()[stage_id].Channels()[0].pipe_ops) {
      names.push_back(pipe->Name());
    }
    return names;
  };
  EXPECT_EQ(pipes_of(1), (std::vector<std::string>{"R", "PX", "PY"}));
  EXPECT_EQ(pipes_of(2), (std::vector<std::string>{"PX", "PY"}));
  EXPECT_EQ(pipes_of(3), (std::vector<std::string>{"PY"}));
  EXPECT_TRUE(pipes_of(4).empty());
  for (std::size_t stage_id = 0; stage_id < exec.Pipelinexes().size(); ++stage_id) {
    EXPECT_EQ(exec.Pipelinexes()[stage_id].NumImplicitSources(), stage_id > 0 ? 1u : 0u);
  }
  // Each pipe is drained in the last stage it runs in: R in 1, PX in 2, PY in 3.
  const auto& stages = exec.Pipelinexes();
  EXPECT_FALSE(stages[0].Drains(0, 0) || stages[0].Drains(0, 1));  // A: PX, PY
  EXPECT_FALSE(stages[0].Drains(1, 1));                            // B: R
  EXPECT_TRUE(stages[1].Drains(0, 0));                             // SQ: R, PX, PY
  EXPECT_FALSE(stages[1].Drains(0, 1) || stages[1].Drains(0, 2));
  EXPECT_TRUE(stages[2].Drains(0, 0));  // SR: PX, PY
  EXPECT_FALSE(stages[2].Drains(0, 1));
  EXPECT_TRUE(stages[3].Drains(0, 0));  // SX: PY
}

// A shared pipe S followed by J, which has an implicit source: J's implicit source
// starts only after every channel feeding J has ended, here one that only starts in a
// later stage. Each pipe is drained in the last stage it runs in.
TEST(CoreCompileTest, ImplicitSourceAfterASharedPipeWaitsForEveryFeedingChannel) {
  ListSource src_a("SrcA"), src_b("SrcB");
  SplittingPipe k("K", "SK"), s("S"), j("J", "SJ"), t("T");
  SumSink sink;
  // A: SrcA -> S -> J -> T;  B: SrcB -> K -> S -> J -> T.
  bp::Pipeline<Traits> pipeline("P", {{&src_a, {&s, &j, &t}}, {&src_b, {&k, &s, &j, &t}}},
                                &sink);

  auto exec = bp::Compile(pipeline, /*dop=*/1);

  // K's implicit source SK feeds S, and so J, in stage 1 (SK -> S -> J -> T). SJ must
  // not start next to it: it runs in stage 2.
  using Names = std::vector<std::vector<std::string>>;
  ASSERT_EQ(StageSources(exec), (Names{{"SrcA", "SrcB"}, {"SK"}, {"SJ"}}));
  // S and J run in stages 0 and 1, T in all three.
  const auto& stages = exec.Pipelinexes();
  EXPECT_FALSE(stages[0].Drains(0, 0) || stages[0].Drains(0, 1) ||
               stages[0].Drains(0, 2));  // A: S, J, T
  EXPECT_TRUE(stages[0].Drains(1, 0));   // B: K
  EXPECT_FALSE(stages[0].Drains(1, 1) || stages[0].Drains(1, 2) ||
               stages[0].Drains(1, 3));                           // B: S, J, T
  EXPECT_TRUE(stages[1].Drains(0, 0) && stages[1].Drains(0, 1));  // SK: S, J
  EXPECT_FALSE(stages[1].Drains(0, 2));                           // SK: T
  EXPECT_TRUE(stages[2].Drains(0, 0));                            // SJ: T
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
  ListSource source("Source"), other("Other");
  SplittingPipe looped("Looped", "Implicit"), shared("Shared");
  SumSink sink;

  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {}}}, &sink), 0,
                     "pipeline 'P': dop must be at least 1");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {}}}, nullptr), 1,
                     "pipeline 'P': the pipeline has no sink");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {}}, {nullptr, {}}}, &sink), 1,
                     "pipeline 'P': channel 1 has no source");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {&shared, nullptr}}}, &sink), 1,
                     "pipeline 'P': channel 0 has a null pipe");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {}}, {&source, {}}}, &sink), 1,
                     "source 'Source' feeds more than one channel");
  // The shared pipe's output, drain and implicit source could only follow one chain.
  ExpectCompileError(
      bp::Pipeline<Traits>("P", {{&source, {&shared, &looped}}, {&other, {&shared}}},
                           &sink),
      1,
      "pipe 'Shared' is followed by different pipes in channel 0 and channel 1; channels "
      "that share a pipe must share every pipe after it");
  ExpectCompileError(bp::Pipeline<Traits>("P", {{&source, {&looped, &looped}}}, &sink), 1,
                     "pipe 'Looped' appears twice in channel 0");
}

/// Blocks without a resumer: a protocol violation.
class NullResumerSource final : public bp::SourceOp<Traits> {
 public:
  bp::PipelineSource<Traits> Source() override {
    return [](const TaskContext&, bp::ThreadId) -> OpResult {
      return OpOutput::Blocked(nullptr);
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }
};

TEST_P(CoreTest, BlockedWithoutAResumerIsAProtocolViolation) {
  NullResumerSource source;
  SumSink sink;
  bp::Pipeline<Traits> pipeline("P", {{&source, {}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  auto group = MakeGroup(exec, GetParam());
  const auto ctx = MakeContext();

  auto status_r = group.Task()(ctx, 0);
  ASSERT_FALSE(status_r.ok());
  EXPECT_EQ(status_r.status().message(),
            "protocol: an operator returned BLOCKED without a resumer");
  auto next_r = group.Task()(ctx, 0);
  ASSERT_TRUE(next_r.ok());
  EXPECT_TRUE(next_r.ValueOrDie().IsCancelled());
}

// --- Pipes shared by several channels --------------------------------------------

/// The operator calls a test made, in order, as "<op>(<input>) -> <output>". A sink
/// call shows only its input: the sinks here always ask for more.
class CallLog {
 public:
  void Add(std::string call) { calls_.push_back(std::move(call)); }

  /// The calls made since the last `Take`.
  std::vector<std::string> Take() { return std::exchange(calls_, {}); }

 private:
  std::vector<std::string> calls_;
};

using Calls = std::vector<std::string>;

/// An output as the log shows it: "PIPE_EVEN 1001", "BLOCKED", ...
std::string Describe(const OpOutput& out) {
  auto text = out.ToString();
  if ((out.IsPipeEven() || out.IsSourcePipeHasMore() || out.IsFinished()) &&
      out.GetBatch().has_value()) {
    text += " " + std::to_string(*out.GetBatch());
  }
  return text;
}

/// Emits `values` on every lane; blocks first on a resumer the test resumes later.
/// Logs its calls to `log`, if given.
class BlockingListSource final : public bp::SourceOp<Traits> {
 public:
  BlockingListSource(std::size_t dop, std::vector<long> values, bool block_first,
                     CallLog* log = nullptr, std::string name = {})
      : bp::SourceOp<Traits>(std::move(name)),
        values_(std::move(values)),
        lanes_(dop),
        log_(log) {
    for (auto& lane : lanes_) {
      lane.block = block_first;
    }
  }

  bp::PipelineSource<Traits> Source() override {
    return [this](const TaskContext&, bp::ThreadId lane_id) -> OpResult {
      auto out = Next(lanes_[lane_id]);
      if (log_ != nullptr) {
        log_->Add(Name() + "() -> " + Describe(out));
      }
      return out;
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }

  /// The IO this source waits on completes.
  void ResumeAll() {
    for (auto& lane : lanes_) {
      if (lane.resumer) {
        lane.resumer->Resume();
      }
    }
  }

 private:
  struct Lane {
    bool block = false;
    std::size_t next = 0;
    std::shared_ptr<bp::Resumer> resumer;
  };

  OpOutput Next(Lane& lane) {
    if (lane.block) {
      lane.block = false;
      lane.resumer = std::make_shared<FlagResumer>();
      return OpOutput::Blocked(lane.resumer);
    }
    if (lane.next < values_.size()) {
      return OpOutput::SourcePipeHasMore(values_[lane.next++]);
    }
    return OpOutput::Finished();
  }

  std::vector<long> values_;
  std::vector<Lane> lanes_;
  CallLog* log_;
};

/// Emits x, then (re-entered) x + 1000; its drain emits minus the number of inputs.
/// Records every call that breaks its per-lane contract.
class CountingExpandPipe final : public bp::PipeOp<Traits> {
 public:
  explicit CountingExpandPipe(std::size_t dop) : lanes_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane_id,
                  std::optional<long> input) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (input.has_value()) {
        if (lane.pending.has_value()) {
          lane.violations.push_back("input " + std::to_string(*input) +
                                    " while output is pending");
        }
        if (lane.drains > 0) {
          lane.violations.push_back("input " + std::to_string(*input) + " after drain");
        }
        ++lane.inputs;
        lane.pending = *input + 1000;
        return OpOutput::SourcePipeHasMore(*input);
      }
      if (lane.pending.has_value()) {
        return OpOutput::PipeEven(*std::exchange(lane.pending, std::nullopt));
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  bp::PipelineDrain<Traits> Drain() override {
    return [this](const TaskContext&, bp::ThreadId lane_id) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (++lane.drains > 1) {
        lane.violations.push_back("drained twice");
      }
      return OpOutput::Finished(-lane.inputs);
    };
  }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

  struct Lane {
    std::optional<long> pending;
    long inputs = 0;
    int drains = 0;
    std::vector<std::string> violations;
  };
  std::vector<Lane> lanes_;
};

/// Passes batches through; its implicit source emits `implicit_values` on every lane
/// and roots a later pipelinexe, as a join's scan of unmatched rows would.
class JoinLikePipe final : public bp::PipeOp<Traits> {
 public:
  JoinLikePipe(std::size_t dop, std::vector<long> implicit_values)
      : dop_(dop), implicit_values_(std::move(implicit_values)) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [](const TaskContext&, bp::ThreadId, std::optional<long> input) -> OpResult {
      if (!input.has_value()) {
        return OpOutput::PipeSinkNeedsMore();
      }
      return OpOutput::PipeEven(*input);
    };
  }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override {
    return std::make_unique<BlockingListSource>(dop_, implicit_values_,
                                                /*block_first=*/false);
  }

 private:
  std::size_t dop_;
  std::vector<long> implicit_values_;
};

/// Steps every lane of `group` until all finish, clearing the sink's backpressure, and
/// calls `between_steps` after each step.
void RunLanes(bp::TaskGroup<Traits>& group, const TaskContext& ctx, std::size_t dop,
              const std::function<void()>& between_steps) {
  std::vector<bool> done(dop, false);
  for (int round = 0; round < 1000 && std::count(done.begin(), done.end(), false) > 0;
       ++round) {
    for (bp::TaskId lane = 0; lane < dop; ++lane) {
      if (done[lane]) {
        continue;
      }
      auto status_r = group.Task()(ctx, lane);
      ASSERT_TRUE(status_r.ok()) << status_r.status().message();
      const auto& status = status_r.ValueOrDie();
      done[lane] = status.IsFinished();
      if (status.IsBlocked()) {
        for (auto& resumer :
             dynamic_cast<ListAwaiter*>(status.GetAwaiter().get())->resumers) {
          resumer->Resume();
        }
      }
      between_steps();
    }
  }
  ASSERT_EQ(static_cast<std::size_t>(std::count(done.begin(), done.end(), true)), dop);
}

// Two channels feed one pipe. Channel 0's source is ready only after channel 1 has
// left output pending in the pipe; the runtime must finish that output before channel
// 0 feeds the pipe again, and drain the pipe once per lane, after both channels.
TEST_P(CoreTest, ChannelsSharingAPipeKeepItsContract) {
  constexpr std::size_t kDop = 2;
  BlockingListSource late(kDop, {100}, /*block_first=*/true);
  BlockingListSource early(kDop, {1, 2}, /*block_first=*/false);
  CountingExpandPipe pipe(kDop);
  RecordingSink sink(kDop);
  bp::Pipeline<Traits> pipeline("P", {{&late, {&pipe}}, {&early, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  auto group = MakeGroup(exec, GetParam());

  // Channel 0's IO completes while channel 1 is mid-batch.
  ASSERT_NO_FATAL_FAILURE(
      RunLanes(group, MakeContext(), kDop, [&] { late.ResumeAll(); }));
  for (std::size_t lane = 0; lane < kDop; ++lane) {
    EXPECT_EQ(pipe.lanes_[lane].violations, std::vector<std::string>{}) << lane;
    EXPECT_EQ(pipe.lanes_[lane].drains, 1) << lane;
    auto batches = sink.batches[lane];
    std::sort(batches.begin(), batches.end());
    EXPECT_EQ(batches, (std::vector<long>{-3, 1, 2, 100, 1001, 1002, 1100})) << lane;
  }
}

// --- Shared pipes, one rule per case -----------------------------------------------
//
// Each case steps lanes by hand and checks every operator call each step makes, so it
// reads as the sequence of calls the rule allows. In cases 1 to 3, channel B is listed
// before channel A: a lane runs B first whenever B may run.

/// A pipe that logs its calls. Given x, it holds output x + 1000 back the way `hold`
/// says, and emits it when re-entered:
/// - `kHasMore`: SOURCE_PIPE_HAS_MORE x first;
/// - `kBlocked`: BLOCKED until `Wake()`;
/// - `kYield`: PIPE_YIELD, then PIPE_YIELD_BACK when first re-entered;
/// - `kNothing`: nothing held, PIPE_EVEN x at once.
/// Its drain, if it has one, emits minus the number of inputs the lane got. Its
/// implicit source, if it has values, emits them on every lane and logs as "S<name>".
class LoggingPipe final : public bp::PipeOp<Traits> {
 public:
  enum class Hold { kNothing, kHasMore, kBlocked, kYield };

  LoggingPipe(std::string name, std::size_t dop, CallLog& log, Hold hold,
              bool has_drain = false, std::vector<long> implicit_values = {})
      : bp::PipeOp<Traits>(std::move(name)),
        log_(log),
        hold_(hold),
        has_drain_(has_drain),
        implicit_values_(std::move(implicit_values)),
        lanes_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane_id,
                  std::optional<long> input) -> OpResult {
      auto out = Next(lanes_[lane_id], input);
      log_.Add(Name() + "(" + (input.has_value() ? std::to_string(*input) : "") +
               ") -> " + Describe(out));
      return out;
    };
  }

  bp::PipelineDrain<Traits> Drain() override {
    if (!has_drain_) {
      return {};
    }
    return [this](const TaskContext&, bp::ThreadId lane_id) -> OpResult {
      auto out = OpOutput::Finished(-lanes_[lane_id].inputs);
      log_.Add(Name() + ".Drain() -> " + Describe(out));
      return out;
    };
  }

  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override {
    if (implicit_values_.empty()) {
      return nullptr;
    }
    return std::make_unique<BlockingListSource>(lanes_.size(), implicit_values_,
                                                /*block_first=*/false, &log_,
                                                "S" + Name());
  }

  /// Whatever the pipe blocked on is ready.
  void Wake() {
    for (auto& lane : lanes_) {
      if (lane.resumer) {
        lane.resumer->Resume();
      }
    }
  }

 private:
  struct Lane {
    std::optional<long> held;
    bool yielded = false;
    long inputs = 0;
    std::shared_ptr<bp::Resumer> resumer;
  };

  OpOutput Next(Lane& lane, std::optional<long> input) {
    if (!input.has_value()) {
      if (std::exchange(lane.yielded, false)) {
        return OpOutput::PipeYieldBack();
      }
      if (lane.held.has_value()) {
        return OpOutput::PipeEven(*std::exchange(lane.held, std::nullopt));
      }
      return OpOutput::PipeSinkNeedsMore();
    }
    ++lane.inputs;
    switch (hold_) {
      case Hold::kNothing:
        return OpOutput::PipeEven(*input);
      case Hold::kHasMore:
        lane.held = *input + 1000;
        return OpOutput::SourcePipeHasMore(*input);
      case Hold::kBlocked:
        lane.held = *input + 1000;
        lane.resumer = std::make_shared<FlagResumer>();
        return OpOutput::Blocked(lane.resumer);
      case Hold::kYield:
        lane.held = *input + 1000;
        lane.yielded = true;
        return OpOutput::PipeYield();
    }
    return OpOutput::Cancelled();
  }

  CallLog& log_;
  Hold hold_;
  bool has_drain_;
  std::vector<long> implicit_values_;
  std::vector<Lane> lanes_;
};

/// Takes every batch, logging it as "Sink(<batch>)".
class LoggingSink final : public bp::SinkOp<Traits> {
 public:
  explicit LoggingSink(CallLog& log) : bp::SinkOp<Traits>("Sink"), log_(log) {}

  bp::PipelineSink<Traits> Sink() override {
    return
        [this](const TaskContext&, bp::ThreadId, std::optional<long> input) -> OpResult {
          log_.Add("Sink(" + (input.has_value() ? std::to_string(*input) : "") + ")");
          return OpOutput::PipeSinkNeedsMore();
        };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

 private:
  CallLog& log_;
};

/// Runs one step of `lane`: "continue", "blocked", "yield", "finished", "cancelled",
/// or the error.
std::string StepLane(const TaskGroup& group, bp::TaskId lane = 0) {
  auto status_r = group.Task()(MakeContext(), lane);
  if (!status_r.ok()) {
    return "error: " + status_r.status().message();
  }
  return Kind(status_r.ValueOrDie());
}

// 1. The shared pipe returns SOURCE_PIPE_HAS_MORE for channel A. B does not feed it
//    until A has taken that output, though B is ready and comes first.
TEST_P(CoreTest, SharedPipeWithMoreOutputForAKeepsBOutUntilATakesIt) {
  CallLog log;
  BlockingListSource b(/*dop=*/1, {2}, /*block_first=*/true, &log, "B");
  BlockingListSource a(/*dop=*/1, {1}, /*block_first=*/false, &log, "A");
  LoggingPipe p("P", /*dop=*/1, log, LoggingPipe::Hold::kHasMore);
  LoggingSink sink(log);
  bp::Pipeline<Traits> pipeline("SharedPipe", {{&b, {&p}}, {&a, {&p}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  auto group = MakeGroup(exec, GetParam());

  // B waits for its source. A feeds P, which has more output for A.
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"B() -> BLOCKED", "A() -> SOURCE_PIPE_HAS_MORE 1",
                               "P(1) -> SOURCE_PIPE_HAS_MORE 1", "Sink(1)"}));
  // B's source is ready, but A takes its output first.
  b.ResumeAll();
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_EVEN 1001", "Sink(1001)"}));
  // Only then does B feed P.
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"B() -> SOURCE_PIPE_HAS_MORE 2",
                               "P(2) -> SOURCE_PIPE_HAS_MORE 2", "Sink(2)"}));
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_EVEN 1002", "Sink(1002)"}));
  EXPECT_EQ(StepLane(group), "finished");
  EXPECT_EQ(log.Take(), (Calls{"B() -> FINISHED", "A() -> FINISHED"}));
}

// 2. The shared pipe returns BLOCKED for channel A. B does not feed it until A is woken
//    and has taken the output: the lane waits for P, though B is ready.
TEST_P(CoreTest, SharedPipeBlockedForAKeepsBOutUntilAIsWokenAndTakesItsOutput) {
  CallLog log;
  BlockingListSource b(/*dop=*/1, {2}, /*block_first=*/true, &log, "B");
  BlockingListSource a(/*dop=*/1, {1}, /*block_first=*/false, &log, "A");
  LoggingPipe p("P", /*dop=*/1, log, LoggingPipe::Hold::kBlocked);
  LoggingSink sink(log);
  bp::Pipeline<Traits> pipeline("SharedPipe", {{&b, {&p}}, {&a, {&p}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  auto group = MakeGroup(exec, GetParam());

  // B waits for its source. A feeds P, which blocks holding A's output.
  EXPECT_EQ(StepLane(group), "blocked");
  EXPECT_EQ(log.Take(), (Calls{"B() -> BLOCKED", "A() -> SOURCE_PIPE_HAS_MORE 1",
                               "P(1) -> BLOCKED"}));
  // B's source is ready, but P still holds A's output: the lane calls nothing.
  b.ResumeAll();
  EXPECT_EQ(StepLane(group), "blocked");
  EXPECT_EQ(log.Take(), Calls{});
  // P wakes. A takes its output first; only then does B feed P (which blocks again).
  p.Wake();
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_EVEN 1001", "Sink(1001)"}));
  EXPECT_EQ(StepLane(group), "blocked");
  EXPECT_EQ(log.Take(), (Calls{"B() -> SOURCE_PIPE_HAS_MORE 2", "P(2) -> BLOCKED"}));
  p.Wake();
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_EVEN 1002", "Sink(1002)"}));
  EXPECT_EQ(StepLane(group), "finished");
  EXPECT_EQ(log.Take(), (Calls{"B() -> FINISHED", "A() -> FINISHED"}));
}

// 3. The same holds through the PIPE_YIELD / PIPE_YIELD_BACK handshake: B does not
//    feed the shared pipe until A has finished the handshake and taken the output.
TEST_P(CoreTest, SharedPipeYieldingForAKeepsBOutUntilATakesItsOutput) {
  CallLog log;
  BlockingListSource b(/*dop=*/1, {2}, /*block_first=*/true, &log, "B");
  BlockingListSource a(/*dop=*/1, {1}, /*block_first=*/false, &log, "A");
  LoggingPipe p("P", /*dop=*/1, log, LoggingPipe::Hold::kYield);
  LoggingSink sink(log);
  bp::Pipeline<Traits> pipeline("SharedPipe", {{&b, {&p}}, {&a, {&p}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  auto group = MakeGroup(exec, GetParam());

  // B waits for its source. A feeds P, which yields.
  EXPECT_EQ(StepLane(group), "yield");
  EXPECT_EQ(log.Take(), (Calls{"B() -> BLOCKED", "A() -> SOURCE_PIPE_HAS_MORE 1",
                               "P(1) -> PIPE_YIELD"}));
  // B's source is ready. A, which yielded, goes first and yields back...
  b.ResumeAll();
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_YIELD_BACK"}));
  // ... and still has output in P: A takes it before B feeds P.
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_EVEN 1001", "Sink(1001)"}));
  EXPECT_EQ(StepLane(group), "yield");
  EXPECT_EQ(log.Take(), (Calls{"B() -> SOURCE_PIPE_HAS_MORE 2", "P(2) -> PIPE_YIELD"}));
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_YIELD_BACK"}));
  EXPECT_EQ(StepLane(group), "continue");
  EXPECT_EQ(log.Take(), (Calls{"P() -> PIPE_EVEN 1002", "Sink(1002)"}));
  EXPECT_EQ(StepLane(group), "finished");
  EXPECT_EQ(log.Take(), (Calls{"B() -> FINISHED", "A() -> FINISHED"}));
}

// 4. A shared pipe with a drain is drained once per lane, by the last channel to end:
//    the others stop at the pipe, and only that one carries on downstream (to Q, which
//    channels sharing P share too).
TEST_P(CoreTest, SharedPipeIsDrainedOncePerLaneByTheLastChannelToEnd) {
  constexpr std::size_t kDop = 2;
  CallLog log;
  BlockingListSource a(kDop, {1}, /*block_first=*/false, &log, "A");
  BlockingListSource b(kDop, {2}, /*block_first=*/false, &log, "B");
  LoggingPipe p("P", kDop, log, LoggingPipe::Hold::kNothing, /*has_drain=*/true);
  LoggingPipe q("Q", kDop, log, LoggingPipe::Hold::kNothing, /*has_drain=*/true);
  LoggingSink sink(log);
  bp::Pipeline<Traits> pipeline("SharedPipe", {{&a, {&p, &q}}, {&b, {&p, &q}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  auto group = MakeGroup(exec, GetParam());

  // Every lane does the same, on its own: lane 1 drains P although lane 0 has.
  for (bp::TaskId lane = 0; lane < kDop; ++lane) {
    SCOPED_TRACE("lane " + std::to_string(lane));
    EXPECT_EQ(StepLane(group, lane), "continue");
    EXPECT_EQ(log.Take(), (Calls{"A() -> SOURCE_PIPE_HAS_MORE 1", "P(1) -> PIPE_EVEN 1",
                                 "Q(1) -> PIPE_EVEN 1", "Sink(1)"}));
    // A ends first and stops at P: B may still feed it.
    EXPECT_EQ(StepLane(group, lane), "continue");
    EXPECT_EQ(log.Take(),
              (Calls{"A() -> FINISHED", "B() -> SOURCE_PIPE_HAS_MORE 2",
                     "P(2) -> PIPE_EVEN 2", "Q(2) -> PIPE_EVEN 2", "Sink(2)"}));
    // B ends last: it drains P, after both of P's inputs, and carries on to Q...
    EXPECT_EQ(StepLane(group, lane), "continue");
    EXPECT_EQ(log.Take(), (Calls{"B() -> FINISHED", "P.Drain() -> FINISHED -2",
                                 "Q(-2) -> PIPE_EVEN -2", "Sink(-2)"}));
    // ... which it drains too, also once.
    EXPECT_EQ(StepLane(group, lane), "continue");
    EXPECT_EQ(log.Take(), (Calls{"Q.Drain() -> FINISHED -3", "Sink(-3)"}));
    EXPECT_EQ(StepLane(group, lane), "finished");
    EXPECT_EQ(log.Take(), Calls{});
  }
}

// 5. A shared pipe S is followed by J, whose implicit source SJ roots the next stage,
//    and T. SJ's stage comes after every channel feeding J; T runs in both stages and is
//    drained only in the last one, after all of its input.
TEST_P(CoreTest, PipeAfterASharedPipeThatSpansStagesIsDrainedOnlyInTheLastOne) {
  CallLog log;
  BlockingListSource a(/*dop=*/1, {1}, /*block_first=*/false, &log, "A");
  BlockingListSource b(/*dop=*/1, {2}, /*block_first=*/false, &log, "B");
  LoggingPipe s("S", /*dop=*/1, log, LoggingPipe::Hold::kNothing, /*has_drain=*/true);
  LoggingPipe j("J", /*dop=*/1, log, LoggingPipe::Hold::kNothing, /*has_drain=*/false,
                /*implicit_values=*/{100});
  LoggingPipe t("T", /*dop=*/1, log, LoggingPipe::Hold::kNothing, /*has_drain=*/true);
  LoggingSink sink(log);
  bp::Pipeline<Traits> pipeline("SharedPipe", {{&a, {&s, &j, &t}}, {&b, {&s, &j, &t}}},
                                &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);
  ASSERT_EQ(StageSources(exec),
            (std::vector<std::vector<std::string>>{{"A", "B"}, {"SJ"}}));

  // Stage 0: S is drained once both channels have ended; T is not drained.
  auto stage0 = MakeGroup(exec, GetParam(), /*stage_id=*/0);
  EXPECT_EQ(StepLane(stage0), "continue");
  EXPECT_EQ(log.Take(), (Calls{"A() -> SOURCE_PIPE_HAS_MORE 1", "S(1) -> PIPE_EVEN 1",
                               "J(1) -> PIPE_EVEN 1", "T(1) -> PIPE_EVEN 1", "Sink(1)"}));
  EXPECT_EQ(StepLane(stage0), "continue");
  EXPECT_EQ(log.Take(), (Calls{"A() -> FINISHED", "B() -> SOURCE_PIPE_HAS_MORE 2",
                               "S(2) -> PIPE_EVEN 2", "J(2) -> PIPE_EVEN 2",
                               "T(2) -> PIPE_EVEN 2", "Sink(2)"}));
  EXPECT_EQ(StepLane(stage0), "continue");
  EXPECT_EQ(log.Take(),
            (Calls{"B() -> FINISHED", "S.Drain() -> FINISHED -2", "J(-2) -> PIPE_EVEN -2",
                   "T(-2) -> PIPE_EVEN -2", "Sink(-2)"}));
  // T gets more input in stage 1, so stage 0 ends without draining it.
  EXPECT_EQ(StepLane(stage0), "finished");
  EXPECT_EQ(log.Take(), Calls{});

  // Stage 1: SJ feeds T, which is drained at the end, after all four of its inputs.
  auto stage1 = MakeGroup(exec, GetParam(), /*stage_id=*/1);
  EXPECT_EQ(StepLane(stage1), "continue");
  EXPECT_EQ(log.Take(), (Calls{"SJ() -> SOURCE_PIPE_HAS_MORE 100",
                               "T(100) -> PIPE_EVEN 100", "Sink(100)"}));
  EXPECT_EQ(StepLane(stage1), "continue");
  EXPECT_EQ(log.Take(),
            (Calls{"SJ() -> FINISHED", "T.Drain() -> FINISHED -4", "Sink(-4)"}));
  EXPECT_EQ(StepLane(stage1), "finished");
  EXPECT_EQ(log.Take(), Calls{});
}

// A pipe after a pipe with an implicit source runs in two pipelinexes: it gets input
// in the first, and again from the implicit source in the second. It must be drained
// once per lane, at the end of the second, and never fed after that.
TEST_P(CoreTest, APipeInTwoStagesIsDrainedOnceAfterAllOfItsInput) {
  constexpr std::size_t kDop = 2;
  BlockingListSource source(kDop, {1, 2}, /*block_first=*/false);
  JoinLikePipe join(kDop, {100});
  CountingExpandPipe tail(kDop);
  RecordingSink sink(kDop);
  bp::Pipeline<Traits> pipeline("P", {{&source, {&join, &tail}}}, &sink);
  auto exec = bp::Compile(pipeline, kDop);
  ASSERT_EQ(exec.Pipelinexes().size(), 2u);
  EXPECT_FALSE(exec.Pipelinexes()[0].Drains(0, 1));  // the tail runs again later
  EXPECT_TRUE(exec.Pipelinexes()[1].Drains(0, 0));   // the tail's last stage

  for (std::size_t stage_id = 0; stage_id < 2; ++stage_id) {
    auto group = MakeGroup(exec, GetParam(), stage_id);
    ASSERT_NO_FATAL_FAILURE(RunLanes(group, MakeContext(), kDop, [] {}));
    for (std::size_t lane = 0; lane < kDop; ++lane) {
      EXPECT_EQ(tail.lanes_[lane].violations, std::vector<std::string>{})
          << "stage " << stage_id << ", lane " << lane;
    }
  }
  for (std::size_t lane = 0; lane < kDop; ++lane) {
    EXPECT_EQ(tail.lanes_[lane].drains, 1) << lane;
    auto batches = sink.batches[lane];
    std::sort(batches.begin(), batches.end());
    EXPECT_EQ(batches, (std::vector<long>{-3, 1, 2, 100, 1001, 1002, 1100})) << lane;
  }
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
