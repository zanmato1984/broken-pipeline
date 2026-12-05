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

// Early termination by convention, through whole `RunPipeline` runs on every bundled
// scheduler.
//
// tests/core/early_termination_test.cpp explains the convention and tests each case with
// the lanes driven by hand. This file adds what only a whole run has: a source backend,
// which RunPipeline waits for, and stages and pipelines that run after the one that
// stopped early. In short: a LIMIT-like pipe sets a "no more input needed" flag in the
// query context once it has enough rows, and emits its last batch normally; every
// source feeding it (and every backend feeding those) checks the flag and stops. The
// run ends Finished, not Cancelled.

#include <broken_pipeline/schedule/traits.h>

#include <broken_pipeline/schedule/async_dual_pool_scheduler.h>
#include <broken_pipeline/schedule/naive_parallel_scheduler.h>
#include <broken_pipeline/schedule/parallel_coro_scheduler.h>
#include <broken_pipeline/schedule/run_pipeline.h>
#include <broken_pipeline/schedule/sequential_coro_scheduler.h>

#include <arrow/record_batch.h>
#include <arrow/testing/gtest_util.h>
#include <arrow/type.h>

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace bp::schedule::early_termination_test {

namespace {

// --- Every bundled scheduler ---------------------------------------------------------

struct AsyncDualPoolSchedulerHolder {
  folly::CPUThreadPoolExecutor cpu_executor{4};
  folly::IOThreadPoolExecutor io_executor{2};
  AsyncDualPoolScheduler scheduler{&cpu_executor, &io_executor};
};

struct NaiveParallelSchedulerHolder {
  NaiveParallelScheduler scheduler;
};

struct ParallelCoroSchedulerHolder {
  ParallelCoroScheduler scheduler;
};

struct SequentialCoroSchedulerHolder {
  SequentialCoroScheduler scheduler;
};

template <typename SchedulerHolder>
class EarlyTerminationTest : public ::testing::Test {};

using SchedulerTypes =
    ::testing::Types<AsyncDualPoolSchedulerHolder, NaiveParallelSchedulerHolder,
                     ParallelCoroSchedulerHolder, SequentialCoroSchedulerHolder>;

/// Names each typed test after its scheduler, as in
/// `EarlyTerminationTest/AsyncDualPool.X`, so that a filter can select the schedulers to
/// run (the sanitizer CI does).
struct SchedulerNames {
  template <typename SchedulerHolder>
  static std::string GetName(int) {
    if constexpr (std::is_same_v<SchedulerHolder, AsyncDualPoolSchedulerHolder>) {
      return "AsyncDualPool";
    } else if constexpr (std::is_same_v<SchedulerHolder, NaiveParallelSchedulerHolder>) {
      return "NaiveParallel";
    } else if constexpr (std::is_same_v<SchedulerHolder, ParallelCoroSchedulerHolder>) {
      return "ParallelCoro";
    } else {
      static_assert(std::is_same_v<SchedulerHolder, SequentialCoroSchedulerHolder>);
      return "SequentialCoro";
    }
  }
};
TYPED_TEST_SUITE(EarlyTerminationTest, SchedulerTypes, SchedulerNames);

// --- The convention ------------------------------------------------------------------

/// A batch whose only content is its row count.
Batch Rows(int64_t num_rows) {
  return arrow::RecordBatch::Make(arrow::schema({}), num_rows, arrow::ArrayVector{});
}

/// The query context the host passes to every task (`TaskContext::context`): one "no
/// more input needed" flag per LIMIT-like pipe, each with a scope of its own, which the
/// host hands to the pipe and to every source feeding it.
class QueryContext {
 public:
  using Scope = std::size_t;

  explicit QueryContext(std::size_t num_scopes) : input_stopped_(num_scopes) {}

  /// Set by the pipe of `scope` once it has seen enough input.
  void StopInput(Scope scope) const { input_stopped_.at(scope).store(true); }

  /// Checked by every source of `scope`, and every backend feeding one.
  bool InputStopped(Scope scope) const { return input_stopped_.at(scope).load(); }

 private:
  mutable std::vector<std::atomic_bool> input_stopped_;
};

using Scope = QueryContext::Scope;

const QueryContext& Query(const TaskContext& ctx) {
  return ctx.ContextRef<QueryContext>();
}

constexpr Scope kLimitScope = 0;

/// A source that keeps the convention: every call first checks the flag of the pipe it
/// feeds, if any, and returns FINISHED once it is set. Otherwise each call produces a
/// batch of `batch_rows` rows: without end, or up to `num_batches` per lane.
class StoppableSource final : public SourceOp {
 public:
  StoppableSource(std::size_t dop, std::optional<Scope> scope, int64_t batch_rows,
                  std::optional<int64_t> num_batches = std::nullopt)
      : scope_(scope), batch_rows_(batch_rows), num_batches_(num_batches), lanes_(dop) {}

  PipelineSource Source() override {
    return [this](const TaskContext& ctx, ThreadId lane_id) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (scope_.has_value() && Query(ctx).InputStopped(*scope_)) {
        lane.stopped = true;
        return OpOutput::Finished();
      }
      if (num_batches_.has_value() && lane.batches == *num_batches_) {
        return OpOutput::Finished();
      }
      ++lane.batches;
      return OpOutput::SourcePipeHasMore(Rows(batch_rows_));
    };
  }

  int64_t Batches(ThreadId lane) const { return lanes_[lane].batches; }
  bool Stopped(ThreadId lane) const { return lanes_[lane].stopped; }

 private:
  struct Lane {
    int64_t batches = 0;
    bool stopped = false;
  };

  std::optional<Scope> scope_;
  int64_t batch_rows_;
  std::optional<int64_t> num_batches_;
  std::vector<Lane> lanes_;  // each lane touches its own
};

/// A source fed by its backend, as a scan reading ahead would be. The backend, an IO
/// task, reads batches of `batch_rows` rows into a queue, without end; the source hands
/// them out on every lane, and blocks a lane while the queue is empty.
///
/// Both keep the convention. The source checks the flag on every call. The backend
/// checks it before every read; once it is set, the backend stops and wakes the lanes
/// waiting for data, so that they see the flag too. It has to: RunPipeline waits for
/// every backend, so a backend that read on would keep the run from ever returning.
class BackendFedSource final : public SourceOp {
 public:
  BackendFedSource(Scope scope, int64_t batch_rows)
      : scope_(scope), batch_rows_(batch_rows) {}

  PipelineSource Source() override {
    return [this](const TaskContext& ctx, ThreadId) -> OpResult {
      std::lock_guard<std::mutex> lock(mutex_);
      // Checked under the lock the backend stops under: a lane that blocks below is
      // woken by the backend, whether it reads more or stops.
      if (Query(ctx).InputStopped(scope_)) {
        ++lanes_stopped_;
        return OpOutput::Finished();
      }
      if (!queue_.empty()) {
        auto batch = std::move(queue_.front());
        queue_.pop_front();
        return OpOutput::SourcePipeHasMore(std::move(batch));
      }
      ARROW_ASSIGN_OR_RAISE(auto resumer, ctx.resumer_factory());
      waiting_.push_back(resumer);
      return OpOutput::Blocked(std::move(resumer));
    };
  }

  std::optional<TaskGroup> Backend() override {
    Task task("ReadAhead",
              [this](const TaskContext& ctx, TaskId) -> Result<TaskStatus> {
                bool stop = false;
                bool read = false;
                std::vector<std::shared_ptr<Resumer>> wake;
                {
                  std::lock_guard<std::mutex> lock(mutex_);
                  if (Query(ctx).InputStopped(scope_)) {
                    stop = true;
                    backend_stopped_ = true;
                  } else if (queue_.size() < kReadAhead) {
                    queue_.push_back(Rows(batch_rows_));
                    read = true;
                  }
                  wake.swap(waiting_);
                }
                for (auto& resumer : wake) {
                  resumer->Resume();
                }
                if (stop) {
                  return TaskStatus::Finished();
                }
                if (!read) {  // the read-ahead is full
                  std::this_thread::sleep_for(std::chrono::microseconds(100));
                }
                return TaskStatus::Continue();
              },
              {TaskHint::Type::IO});
    return TaskGroup("ReadAhead", std::move(task), 1);
  }

  bool BackendStopped() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return backend_stopped_;
  }

  std::size_t LanesStopped() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return lanes_stopped_;
  }

 private:
  static constexpr std::size_t kReadAhead = 4;

  Scope scope_;
  int64_t batch_rows_;
  mutable std::mutex mutex_;
  std::deque<Batch> queue_;
  std::vector<std::shared_ptr<Resumer>> waiting_;
  bool backend_stopped_ = false;
  std::size_t lanes_stopped_ = 0;
};

/// A LIMIT: passes on the first `limit` rows, counted across all lanes, then drops its
/// input. The call that takes the last row allowed sets the flag of its scope, and emits
/// its batch, cut to the rows still allowed, normally.
class LimitPipe final : public PipeOp {
 public:
  LimitPipe(int64_t limit, Scope scope) : limit_(limit), scope_(scope) {}

  PipelinePipe Pipe() override {
    return
        [this](const TaskContext& ctx, ThreadId, std::optional<Batch> input) -> OpResult {
          if (!input.has_value()) {
            return OpOutput::PipeSinkNeedsMore();
          }
          int64_t taken = taken_.load();
          int64_t take = 0;
          do {
            take = std::min((*input)->num_rows(), limit_ - taken);
          } while (take > 0 && !taken_.compare_exchange_weak(taken, taken + take));
          if (take == 0) {
            return OpOutput::PipeSinkNeedsMore();
          }
          if (taken + take == limit_) {
            Query(ctx).StopInput(scope_);
          }
          return OpOutput::PipeEven((*input)->Slice(0, take));
        };
  }

 private:
  int64_t limit_;
  Scope scope_;
  std::atomic<int64_t> taken_{0};
};

// --- Other operators -----------------------------------------------------------------

/// Emits each input `copies` times, all but the last copy with SOURCE_PIPE_HAS_MORE; its
/// drain emits a tail of one row per lane. Before a LIMIT, the copies still pending and
/// the tail are input in flight once the flag is set, which the LIMIT drops.
class ExplodePipe final : public PipeOp {
 public:
  ExplodePipe(std::size_t dop, int copies) : copies_(copies), lanes_(dop) {}

  PipelinePipe Pipe() override {
    return [this](const TaskContext&, ThreadId lane_id,
                  std::optional<Batch> input) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (input.has_value()) {
        lane.pending = std::move(*input);
        lane.left = copies_;
      }
      if (lane.left == 0) {
        return OpOutput::PipeSinkNeedsMore();
      }
      return --lane.left > 0 ? OpOutput::SourcePipeHasMore(lane.pending)
                             : OpOutput::PipeEven(lane.pending);
    };
  }

  PipelineDrain Drain() override {
    return [](const TaskContext&, ThreadId) -> OpResult {
      return OpOutput::Finished(Rows(1));
    };
  }

 private:
  struct Lane {
    Batch pending;
    int left = 0;
  };

  int copies_;
  std::vector<Lane> lanes_;
};

/// Emits batches held on each lane, on that lane.
class HeldSource final : public SourceOp {
 public:
  explicit HeldSource(const std::vector<std::vector<Batch>>& held)
      : held_(held), next_(held.size(), 0) {}

  PipelineSource Source() override {
    return [this](const TaskContext&, ThreadId lane) -> OpResult {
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

/// Holds back all of its input; its implicit source emits it in a later stage. After a
/// LIMIT it does not feed the LIMIT, so its implicit source does not check the LIMIT's
/// flag: the later stage runs to its end.
class StageBreakPipe final : public PipeOp {
 public:
  explicit StageBreakPipe(std::size_t dop) : held_(dop) {}

  PipelinePipe Pipe() override {
    return [this](const TaskContext&, ThreadId lane,
                  std::optional<Batch> input) -> OpResult {
      if (input.has_value()) {
        held_[lane].push_back(std::move(*input));
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }

  std::unique_ptr<SourceOp> ImplicitSource() override {
    return std::make_unique<HeldSource>(held_);
  }

 private:
  std::vector<std::vector<Batch>> held_;
};

/// Collects its input. Its frontend records the rows collected by then, and its
/// implicit source emits the batches collected, for a later pipeline.
class CollectingSink final : public SinkOp {
 public:
  explicit CollectingSink(std::size_t dop) : batches_(dop) {}

  PipelineSink Sink() override {
    return [this](const TaskContext&, ThreadId lane,
                  std::optional<Batch> input) -> OpResult {
      if (input.has_value()) {
        rows_ += (*input)->num_rows();
        batches_[lane].push_back(std::move(*input));
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }

  std::vector<TaskGroup> Frontend() override {
    Task task("Collected", [this](const TaskContext&, TaskId) -> Result<TaskStatus> {
      rows_at_frontend_ = rows_.load();
      return TaskStatus::Finished();
    });
    return {TaskGroup("Collected", std::move(task), 1)};
  }

  std::unique_ptr<SourceOp> ImplicitSource() override {
    return std::make_unique<HeldSource>(batches_);
  }

  int64_t Rows() const { return rows_.load(); }
  int64_t RowsAtFrontend() const { return rows_at_frontend_.load(); }

 private:
  std::vector<std::vector<Batch>> batches_;  // each lane touches its own
  std::atomic<int64_t> rows_{0};
  std::atomic<int64_t> rows_at_frontend_{-1};
};

}  // namespace

// --- The cases -----------------------------------------------------------------------

// A whole run with the cases together: dop > 1; two channels sharing the LIMIT, each
// with a pipe before it that leaves output in flight; a third channel that does not
// feed the LIMIT and runs to its end; a later stage, rooted after the LIMIT; and the
// sink's frontend. The run ends Finished, with exactly the rows the LIMIT allows plus
// those of the third channel.
TYPED_TEST(EarlyTerminationTest, RunPipelineEndsFinishedWithExactlyTheLimit) {
  constexpr std::size_t kDop = 4;
  constexpr int64_t kLimit = 25;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource left(kDop, kLimitScope, /*batch_rows=*/2);   // endless
  StoppableSource right(kDop, kLimitScope, /*batch_rows=*/3);  // endless
  StoppableSource other(kDop, std::nullopt, /*batch_rows=*/2, /*num_batches=*/5);
  ExplodePipe left_explode(kDop, /*copies=*/3);
  ExplodePipe right_explode(kDop, /*copies=*/3);
  LimitPipe limit(kLimit, kLimitScope);
  StageBreakPipe stage_break(kDop);
  CollectingSink sink(kDop);
  Pipeline pipeline("Limit",
                    {{&left, {&left_explode, &limit, &stage_break}},
                     {&right, {&right_explode, &limit, &stage_break}},
                     {&other, {}}},
                    &sink);
  auto exec = Compile(pipeline, kDop);
  ASSERT_EQ(exec.Pipelinexes().size(), 2u);

  TypeParam holder;
  auto result =
      RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext(&query));
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsFinished()) << result->ToString();

  constexpr int64_t kOtherRows = static_cast<int64_t>(kDop) * 5 * 2;
  EXPECT_EQ(sink.Rows(), kLimit + kOtherRows);
  EXPECT_EQ(sink.RowsAtFrontend(), kLimit + kOtherRows);
  for (ThreadId lane = 0; lane < kDop; ++lane) {
    EXPECT_TRUE(left.Stopped(lane)) << lane;
    EXPECT_TRUE(right.Stopped(lane)) << lane;
    EXPECT_FALSE(other.Stopped(lane)) << lane;
    EXPECT_EQ(other.Batches(lane), 5) << lane;
  }
}

// A source fed by its backend. RunPipeline waits for the backend, so the backend checks
// the flag too; when it stops, it wakes the lanes waiting for data, which then see the
// flag. The run ends Finished, with exactly the rows the LIMIT allows.
TYPED_TEST(EarlyTerminationTest, ASourceBackendChecksTheFlag) {
  constexpr std::size_t kDop = 4;
  constexpr int64_t kLimit = 9;
  QueryContext query(/*num_scopes=*/1);
  BackendFedSource source(kLimitScope, /*batch_rows=*/2);  // endless
  LimitPipe limit(kLimit, kLimitScope);
  CollectingSink sink(kDop);
  Pipeline pipeline("BackendFed", {{&source, {&limit}}}, &sink);
  auto exec = Compile(pipeline, kDop);

  TypeParam holder;
  auto result =
      RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext(&query));
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsFinished()) << result->ToString();

  EXPECT_EQ(sink.Rows(), kLimit);
  EXPECT_TRUE(source.BackendStopped());
  EXPECT_EQ(source.LanesStopped(), kDop);
}

// The LIMIT ends the first pipeline early. A second pipeline, reading the first one's
// sink through its implicit source, still runs to its end. Both runs share the query
// context, flag set and all: the second pipeline's source does not feed the LIMIT, so
// it does not check the flag.
TYPED_TEST(EarlyTerminationTest, ALaterPipelineStillRunsToItsEnd) {
  constexpr std::size_t kDop = 4;
  constexpr int64_t kLimit = 11;
  QueryContext query(/*num_scopes=*/1);
  StoppableSource source(kDop, kLimitScope, /*batch_rows=*/3);  // endless
  LimitPipe limit(kLimit, kLimitScope);
  CollectingSink first_sink(kDop);
  Pipeline first("First", {{&source, {&limit}}}, &first_sink);
  auto first_exec = Compile(first, kDop);

  auto collected = first_sink.ImplicitSource();
  CollectingSink second_sink(kDop);
  Pipeline second("Second", {{collected.get(), {}}}, &second_sink);
  auto second_exec = Compile(second, kDop);

  TypeParam holder;
  const auto task_ctx = holder.scheduler.MakeTaskContext(&query);
  auto first_result = RunPipeline(holder.scheduler, first_exec, task_ctx);
  ASSERT_OK(first_result);
  EXPECT_TRUE(first_result->IsFinished()) << first_result->ToString();
  EXPECT_TRUE(query.InputStopped(kLimitScope));
  EXPECT_EQ(first_sink.Rows(), kLimit);

  auto second_result = RunPipeline(holder.scheduler, second_exec, task_ctx);
  ASSERT_OK(second_result);
  EXPECT_TRUE(second_result->IsFinished()) << second_result->ToString();
  EXPECT_EQ(second_sink.Rows(), kLimit);
  EXPECT_EQ(second_sink.RowsAtFrontend(), kLimit);
}

}  // namespace bp::schedule::early_termination_test
