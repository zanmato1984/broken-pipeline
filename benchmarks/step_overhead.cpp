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

// Per-batch overhead of the two core runtimes, without Arrow, Folly or a scheduler.
// Each lane's task instance runs on a thread of its own and steps until it finishes,
// moving batches (a `long` each) from a source through one pipe into a sink. Reports
// wall time per batch of one lane, the best of several runs.
//
// Usage: broken-pipeline-step-overhead [batches per lane, default 1000000]

#include <broken_pipeline/broken_pipeline.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace {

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
  using Status = ::Status;
  template <class T>
  using Result = ::Result<T>;
};

using OpOutput = bp::OpOutput<Traits>;
using OpResult = bp::OpResult<Traits>;
using TaskContext = bp::TaskContext<Traits>;

/// Keeps per-lane state on cache lines of its own.
template <class T>
struct alignas(128) Padded {
  T value{};
};

/// Emits 1..n on every lane.
class CountingSource final : public bp::SourceOp<Traits> {
 public:
  CountingSource(std::size_t dop, long n) : next_(dop), n_(n) {}
  bp::PipelineSource<Traits> Source() override {
    return [this](const TaskContext&, bp::ThreadId lane) -> OpResult {
      auto& next = next_[lane].value;
      if (next < n_) {
        return OpOutput::SourcePipeHasMore(++next);
      }
      return OpOutput::Finished();
    };
  }

 private:
  std::vector<Padded<long>> next_;
  long n_;
};

class PassPipe final : public bp::PipeOp<Traits> {
 public:
  bp::PipelinePipe<Traits> Pipe() override {
    return [](const TaskContext&, bp::ThreadId, std::optional<long> input) -> OpResult {
      if (input.has_value()) {
        return OpOutput::PipeEven(*input);
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
};

class SumSink final : public bp::SinkOp<Traits> {
 public:
  explicit SumSink(std::size_t dop) : sums_(dop) {}
  bp::PipelineSink<Traits> Sink() override {
    return [this](const TaskContext&, bp::ThreadId lane,
                  std::optional<long> input) -> OpResult {
      if (input.has_value()) {
        sums_[lane].value += *input;
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  long Sum() const {
    long sum = 0;
    for (const auto& lane : sums_) {
      sum += lane.value;
    }
    return sum;
  }

 private:
  std::vector<Padded<long>> sums_;
};

/// Runs one pipeline of `dop` lanes to the end; returns nanoseconds per batch of a lane.
template <bool kCoro>
double RunOnce(std::size_t dop, long batches) {
  CountingSource source(dop, batches);
  PassPipe pipe;
  SumSink sink(dop);
  bp::Pipeline<Traits> pipeline("Bench", {{&source, {&pipe}}}, &sink);
  auto exec = bp::Compile(pipeline, dop);
  const auto& stage = exec.Pipelinexes().front();
  auto group = [&] {
    if constexpr (kCoro) {
      return stage.PipeExecCoro().TaskGroup();
    } else {
      return stage.PipeExec().TaskGroup();
    }
  }();
  // Nothing blocks, so the context needs no resumer or awaiter factory.
  const TaskContext ctx;

  std::atomic_bool failed = false;
  const auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> lanes;
  for (bp::TaskId lane = 0; lane < dop; ++lane) {
    lanes.emplace_back([&, lane] {
      while (true) {
        auto result = group.Task()(ctx, lane);
        if (!result.ok() ||
            !(result.ValueOrDie().IsContinue() || result.ValueOrDie().IsFinished())) {
          failed = true;
          return;
        }
        if (result.ValueOrDie().IsFinished()) {
          return;
        }
      }
    });
  }
  for (auto& lane : lanes) {
    lane.join();
  }
  const auto elapsed = std::chrono::steady_clock::now() - start;

  const long expected = static_cast<long>(dop) * batches * (batches + 1) / 2;
  if (failed || sink.Sum() != expected) {
    std::fprintf(stderr, "run failed: sum %ld, expected %ld\n", sink.Sum(), expected);
    std::exit(1);
  }
  return std::chrono::duration<double, std::nano>(elapsed).count() /
         static_cast<double>(batches);
}

template <bool kCoro>
double Best(std::size_t dop, long batches) {
  constexpr int kRuns = 5;
  double best = RunOnce<kCoro>(dop, batches);
  for (int i = 1; i < kRuns; ++i) {
    best = std::min(best, RunOnce<kCoro>(dop, batches));
  }
  return best;
}

}  // namespace

int main(int argc, char** argv) {
  const long batches = argc > 1 ? std::atol(argv[1]) : 1000000;
  if (batches <= 0) {
    std::fprintf(stderr, "usage: %s [batches per lane > 0]\n", argv[0]);
    return 2;
  }
  const std::size_t hardware = std::max(1u, std::thread::hardware_concurrency());
  std::vector<std::size_t> dops{1};
  if (hardware >= 4) {
    dops.push_back(4);
  }

  std::printf("%ld batches per lane, best of 5 runs\n", batches);
  std::printf("%-14s %4s %10s\n", "runtime", "dop", "ns/batch");
  for (const auto dop : dops) {
    std::printf("%-14s %4zu %10.1f\n", "PipeExec", dop, Best<false>(dop, batches));
    std::printf("%-14s %4zu %10.1f\n", "PipeExecCoro", dop, Best<true>(dop, batches));
  }
  return 0;
}
