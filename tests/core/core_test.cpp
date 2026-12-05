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

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace bp::core_test {
namespace {

// The minimal Traits binding from the README.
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

struct Traits {
  using Batch = long;
  using Status = core_test::Status;

  template <class T>
  using Result = core_test::Result<T>;
};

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

TaskContext MakeContext() {
  TaskContext ctx;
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

TaskGroup MakeGroup(const bp::PipelineExec<Traits>& exec, Runtime runtime) {
  const auto& stage = exec.Pipelinexes().at(0);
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
