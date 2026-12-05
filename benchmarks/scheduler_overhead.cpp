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

// Per-batch cost of running a compiled pipeline with `RunPipeline` on each scheduler of
// the schedule library. Batches (null Arrow batches, so no data is touched) flow from a
// source through one pipe into a sink on every lane; the result is wall time per batch
// of one lane, the best of several runs. Compare with `broken-pipeline-step-overhead`,
// the runtime's own cost.
//
// Usage: broken-pipeline-scheduler-overhead [batches per lane, default 200000]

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

/// Nanoseconds per batch of one lane, best of `kRuns`; negative if a run failed.
template <typename Scheduler>
double Best(Scheduler& scheduler, long batches) {
  double best = std::numeric_limits<double>::max();
  for (int run = 0; run < kRuns; ++run) {
    CountingSource source(batches, kDop);
    PassThrough pipe;
    Discard sink;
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

}  // namespace

int main(int argc, char** argv) {
  const long batches = argc > 1 ? std::atol(argv[1]) : 200000;
  if (batches <= 0) {
    std::fprintf(stderr, "usage: %s [batches per lane > 0]\n", argv[0]);
    return 2;
  }
  std::printf("dop %zu, %ld batches per lane, best of %d runs\n", kDop, batches, kRuns);
  std::printf("%-16s %10s\n", "scheduler", "ns/batch");
  bool ok = true;
  auto report = [&ok](const char* name, double ns) {
    ok = ok && ns >= 0;
    std::printf("%-16s %10.1f\n", name, ns);
  };
  AsyncDualPoolScheduler async_dual_pool(kDop, 2);
  report("AsyncDualPool", Best(async_dual_pool, batches));
  NaiveParallelScheduler naive_parallel;
  report("NaiveParallel", Best(naive_parallel, batches));
  ParallelCoroScheduler parallel_coro;
  report("ParallelCoro", Best(parallel_coro, batches));
  SequentialCoroScheduler sequential_coro;
  report("SequentialCoro", Best(sequential_coro, batches));
  return ok ? 0 : 1;
}
