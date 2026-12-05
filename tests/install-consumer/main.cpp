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

// Compiles and runs a one-channel pipeline against the installed headers only.

#include <broken_pipeline/broken_pipeline.h>

#include <cstdio>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {

struct Status {
  static Status OK() { return Status(); }
  Status() = default;
  explicit Status(std::string msg) : msg(std::move(msg)) {}
  bool ok() const { return msg.empty(); }
  std::string msg;
};

template <class T>
struct Result {
  Result(T value) : data(std::move(value)) {}
  Result(Status status) : data(std::move(status)) {}
  bool ok() const { return std::holds_alternative<T>(data); }
  Status status() const { return ok() ? Status::OK() : std::get<Status>(data); }
  T& ValueOrDie() & { return std::get<T>(data); }
  const T& ValueOrDie() const& { return std::get<T>(data); }
  T ValueOrDie() && { return std::move(std::get<T>(data)); }
  std::variant<T, Status> data;
};

struct Traits {
  using Batch = long;
  using Status = ::Status;
  template <class T>
  using Result = ::Result<T>;
};

static_assert(bp::PipelineBreaker<Traits>);

using OpOutput = bp::OpOutput<Traits>;
using OpResult = bp::OpResult<Traits>;

/// Emits 1, 2, 3 on its only lane.
class CountSource final : public bp::SourceOp<Traits> {
 public:
  CountSource() : bp::SourceOp<Traits>("Count") {}
  bp::PipelineSource<Traits> Source() override {
    return [this](const bp::TaskContext<Traits>&, bp::ThreadId) -> OpResult {
      if (next_ > 3) {
        return OpOutput::Finished();
      }
      return OpOutput::SourcePipeHasMore(next_++);
    };
  }
  std::vector<bp::TaskGroup<Traits>> Frontend() override { return {}; }
  std::optional<bp::TaskGroup<Traits>> Backend() override { return std::nullopt; }

 private:
  long next_ = 1;
};

/// Sums what it receives.
class SumSink final : public bp::SinkOp<Traits> {
 public:
  SumSink() : bp::SinkOp<Traits>("Sum") {}
  bp::PipelineSink<Traits> Sink() override {
    return [this](const bp::TaskContext<Traits>&, bp::ThreadId,
                  std::optional<long> input) -> OpResult {
      sum += input.value_or(0);
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::vector<bp::TaskGroup<Traits>> Frontend() override { return {}; }
  std::optional<bp::TaskGroup<Traits>> Backend() override { return std::nullopt; }
  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override { return nullptr; }

  long sum = 0;
};

}  // namespace

int main() {
  CountSource source;
  SumSink sink;
  bp::Pipeline<Traits> pipeline("consumer", {{&source, {}}}, &sink);
  auto exec = bp::Compile(pipeline, /*dop=*/1);

  bp::TaskContext<Traits> task_ctx;
  for (auto& pipelinexe : exec.Pipelinexes()) {
    auto group = pipelinexe.PipeExec().TaskGroup();
    for (int step = 0; step < 100; ++step) {
      auto status = group.Task()(task_ctx, /*task_id=*/0);
      if (!status.ok()) {
        std::fprintf(stderr, "error: %s\n", status.status().msg.c_str());
        return 1;
      }
      if (status.ValueOrDie().IsFinished()) {
        break;
      }
    }
  }
  std::printf("sum = %ld\n", sink.sum);
  return sink.sum == 6 ? 0 : 1;
}
