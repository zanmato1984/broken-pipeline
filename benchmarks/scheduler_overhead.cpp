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

// The cost of running compiled pipelines with `RunPipeline` on each scheduler of the
// schedule library (null Arrow batches, so no data is touched; dop 4; best of several
// runs):
//
// - ns/batch: a batch flowing from a source through one pipe into a sink, per lane:
//   the scheduler's cost per step. Compare with `broken-pipeline-step-overhead`, the
//   runtime's own cost.
// - ns/blocked: a batch whose sink blocks once, on a resumer that has fired already
//   (as an IO completion would): the cost of a round trip through an awaiter.
// - us/run: one `RunPipeline` of a pipeline with one batch per lane and a source
//   backend: the fixed cost of a run (scheduling its groups, the backend's watcher).
//
// Usage: broken-pipeline-scheduler-overhead [batches per lane, default 200000]
// (a tenth of them block in the second measure; a thousandth, at least 20, are runs)

#include <broken_pipeline/schedule/async_dual_pool_scheduler.h>
#include <broken_pipeline/schedule/naive_parallel_scheduler.h>
#include <broken_pipeline/schedule/parallel_coro_scheduler.h>
#include <broken_pipeline/schedule/run_pipeline.h>
#include <broken_pipeline/schedule/sequential_coro_scheduler.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

using namespace bp::schedule;

constexpr std::size_t kDop = 4;
constexpr int kRuns = 3;

/// Emits `batches` null batches on each lane.
class CountingSource final : public SourceOp {
 public:
  CountingSource(long batches, std::size_t dop) : left_(dop, batches) {}
  PipelineSource Source() override {
    return [this](const TaskContext&, ThreadId lane) -> OpResult {
      if (left_[lane]-- <= 0) {
        return OpOutput::Finished();
      }
      return OpOutput::SourcePipeHasMore(Batch{});
    };
  }

 private:
  std::vector<long> left_;
};

class PassThrough final : public PipeOp {
 public:
  PipelinePipe Pipe() override {
    return [](const TaskContext&, ThreadId, std::optional<Batch> input) -> OpResult {
      if (!input.has_value()) {
        return OpOutput::PipeSinkNeedsMore();
      }
      return OpOutput::PipeEven(std::move(*input));
    };
  }
};

class Discard final : public SinkOp {
 public:
  PipelineSink Sink() override {
    return [](const TaskContext&, ThreadId, std::optional<Batch>) -> OpResult {
      return OpOutput::PipeSinkNeedsMore();
    };
  }
};

/// Blocks once per batch, on a resumer that has fired already.
class BlockingDiscard final : public SinkOp {
 public:
  PipelineSink Sink() override {
    return [](const TaskContext& task_ctx, ThreadId,
              std::optional<Batch> input) -> OpResult {
      if (!input.has_value()) {  // called again once unblocked
        return OpOutput::PipeSinkNeedsMore();
      }
      ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
      resumer->Resume();
      return OpOutput::Blocked(std::move(resumer));
    };
  }
};

/// A source whose backend finishes at once.
class SourceWithBackend final : public SourceOp {
 public:
  explicit SourceWithBackend(std::size_t dop) : source_(1, dop) {}
  PipelineSource Source() override { return source_.Source(); }
  std::optional<TaskGroup> Backend() override {
    Task task("Backend",
              [](const TaskContext&, TaskId) -> Result<TaskStatus> {
                return TaskStatus::Finished();
              },
              {TaskHint::Type::IO});
    return TaskGroup("Backend", std::move(task), 1);
  }

 private:
  CountingSource source_;
};

/// Nanoseconds per batch of one lane, best of `kRuns`; negative if a run failed.
template <typename Scheduler, typename Sink>
double PerBatch(Scheduler& scheduler, long batches) {
  double best = std::numeric_limits<double>::max();
  for (int run = 0; run < kRuns; ++run) {
    CountingSource source(batches, kDop);
    PassThrough pipe;
    Sink sink;
    Pipeline pipeline("Overhead", {{&source, {&pipe}}}, &sink);
    auto exec = Compile(pipeline, kDop);
    const auto task_ctx = scheduler.MakeTaskContext();
    const auto start = std::chrono::steady_clock::now();
    auto result = RunPipeline(scheduler, exec, task_ctx);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    if (!result.ok() || !result->IsFinished()) {
      return -1;
    }
    best = std::min(best,
                    std::chrono::duration<double, std::nano>(elapsed).count() / batches);
  }
  return best;
}

/// Microseconds per `RunPipeline` of a one-batch pipeline with a source backend, best
/// of `kRuns` averages over `runs` runs; negative if a run failed.
template <typename Scheduler>
double PerRun(Scheduler& scheduler, long runs) {
  double best = std::numeric_limits<double>::max();
  const auto task_ctx = scheduler.MakeTaskContext();
  for (int round = 0; round < kRuns; ++round) {
    const auto start = std::chrono::steady_clock::now();
    for (long run = 0; run < runs; ++run) {
      SourceWithBackend source(kDop);
      Discard sink;
      Pipeline pipeline("Run", {{&source, {}}}, &sink);
      auto exec = Compile(pipeline, kDop);
      auto result = RunPipeline(scheduler, exec, task_ctx);
      if (!result.ok() || !result->IsFinished()) {
        return -1;
      }
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    best =
        std::min(best, std::chrono::duration<double, std::micro>(elapsed).count() / runs);
  }
  return best;
}

}  // namespace

int main(int argc, char** argv) {
  const long batches = argc > 1 ? std::atol(argv[1]) : 200000;
  if (batches <= 0) {
    std::fprintf(stderr, "usage: %s [batches per lane > 0]\n", argv[0]);
    return 2;
  }
  const long blocking = std::max(1L, batches / 10);
  const long runs = std::max(20L, batches / 1000);
  std::printf("dop %zu, best of %d: %ld batches per lane, %ld blocking, %ld runs\n", kDop,
              kRuns, batches, blocking, runs);
  std::printf("%-16s %10s %12s %10s\n", "scheduler", "ns/batch", "ns/blocked", "us/run");
  bool ok = true;
  auto report = [&](const char* name, auto& scheduler) {
    const double flowing =
        PerBatch<std::decay_t<decltype(scheduler)>, Discard>(scheduler, batches);
    const double blocked =
        PerBatch<std::decay_t<decltype(scheduler)>, BlockingDiscard>(scheduler, blocking);
    const double run = PerRun(scheduler, runs);
    ok = ok && flowing >= 0 && blocked >= 0 && run >= 0;
    std::printf("%-16s %10.1f %12.1f %10.1f\n", name, flowing, blocked, run);
  };
  AsyncDualPoolScheduler async_dual_pool(kDop, 2);
  report("AsyncDualPool", async_dual_pool);
  NaiveParallelScheduler naive_parallel;
  report("NaiveParallel", naive_parallel);
  ParallelCoroScheduler parallel_coro;
  report("ParallelCoro", parallel_coro);
  SequentialCoroScheduler sequential_coro;
  report("SequentialCoro", sequential_coro);
  return ok ? 0 : 1;
}
