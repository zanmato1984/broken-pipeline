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

#include <broken_pipeline/schedule/traits.h>

#include <broken_pipeline/schedule/async_dual_pool_scheduler.h>
#include <broken_pipeline/schedule/naive_parallel_scheduler.h>
#include <broken_pipeline/schedule/parallel_coro_scheduler.h>
#include <broken_pipeline/schedule/sequential_coro_scheduler.h>

#include <broken_pipeline/schedule/detail/coro_awaiter.h>
#include <broken_pipeline/schedule/detail/single_thread_awaiter.h>

#include <arrow/testing/gtest_util.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace bp::test {

using bp::schedule::AsyncDualPoolScheduler;
using bp::schedule::Awaiter;
using bp::schedule::Batch;
using bp::schedule::Compile;
using bp::schedule::Continuation;
using bp::schedule::NaiveParallelScheduler;
using bp::schedule::OpOutput;
using bp::schedule::OpResult;
using bp::schedule::ParallelCoroScheduler;
using bp::schedule::Pipeline;
using bp::schedule::PipelineChannel;
using bp::schedule::PipelineDrain;
using bp::schedule::PipelinePipe;
using bp::schedule::PipelineSink;
using bp::schedule::PipelineSource;
using bp::schedule::PipeOp;
using bp::schedule::Result;
using bp::schedule::Resumer;
using bp::schedule::SequentialCoroScheduler;
using bp::schedule::SinkOp;
using bp::schedule::SourceOp;
using bp::schedule::Status;
using bp::schedule::Task;
using bp::schedule::TaskContext;
using bp::schedule::TaskGroup;
using bp::schedule::TaskHint;
using bp::schedule::TaskId;
using bp::schedule::TaskStatus;
using bp::schedule::ThreadId;
using bp::schedule::Traits;
using bp::schedule::detail::ConditionalAwaiter;
using bp::schedule::detail::CoroAwaiter;
using bp::schedule::detail::FutureAwaiter;
using bp::schedule::detail::SingleThreadAwaiter;

namespace {

Batch B(int token) {
  static auto schema = arrow::schema({});
  static std::unordered_map<int, Batch> cache;
  auto& batch = cache[token];
  if (!batch) {
    batch = arrow::RecordBatch::Make(schema, /*num_rows=*/0, arrow::ArrayVector{});
  }
  return batch;
}

struct Trace {
  std::string op;
  std::string method;
  std::optional<Batch> input;
  std::string output;

  bool operator==(const Trace& other) const {
    return op == other.op && method == other.method && input == other.input &&
           output == other.output;
  }

  friend void PrintTo(const Trace& trace, std::ostream* os) {
    *os << trace.op << "::" << trace.method << "(";
    if (trace.input.has_value()) {
      *os << *trace.input;
    } else {
      *os << "null";
    }
    *os << ") -> " << trace.output;
  }
};

struct Step {
  enum class Kind {
    OUTPUT,
    BLOCKED,
    ERROR,
  };

  Kind kind = Kind::OUTPUT;
  std::optional<std::optional<Batch>> expected_input;
  std::optional<OpOutput> output;
  std::optional<Status> error;
};

Step OutputStep(OpOutput out, std::optional<std::optional<Batch>> expected_input = {}) {
  Step s;
  s.kind = Step::Kind::OUTPUT;
  s.expected_input = std::move(expected_input);
  s.output = std::move(out);
  return s;
}

Step BlockedStep(std::optional<std::optional<Batch>> expected_input = {}) {
  Step s;
  s.kind = Step::Kind::BLOCKED;
  s.expected_input = std::move(expected_input);
  return s;
}

Step ErrorStep(Status status, std::optional<std::optional<Batch>> expected_input = {}) {
  Step s;
  s.kind = Step::Kind::ERROR;
  s.expected_input = std::move(expected_input);
  s.error = std::move(status);
  return s;
}

std::optional<std::optional<Batch>> ExpectInput(std::optional<Batch> input) {
  return std::optional<std::optional<Batch>>(std::move(input));
}

const std::vector<std::shared_ptr<Resumer>>* GetResumers(const Awaiter* awaiter) {
  if (awaiter == nullptr) {
    return nullptr;
  }
  if (auto* sync_awaiter = dynamic_cast<const ConditionalAwaiter*>(awaiter)) {
    return &sync_awaiter->GetResumers();
  }
  if (auto* single_awaiter = dynamic_cast<const SingleThreadAwaiter*>(awaiter)) {
    return &single_awaiter->GetResumers();
  }
  if (auto* coro_awaiter = dynamic_cast<const CoroAwaiter*>(awaiter)) {
    return &coro_awaiter->GetResumers();
  }
  if (auto* async_awaiter = dynamic_cast<const FutureAwaiter*>(awaiter)) {
    return &async_awaiter->GetResumers();
  }
  return nullptr;
}

struct AutoResumeState {
  void Start() {
    std::lock_guard<std::mutex> lock(mutex);
    stopping = false;
    waiters.clear();
  }

  void Stop() {
    std::vector<std::shared_ptr<Resumer>> to_wake;
    {
      std::lock_guard<std::mutex> lock(mutex);
      stopping = true;
      to_wake.swap(waiters);
    }
    for (auto& waiter : to_wake) {
      if (waiter != nullptr && !waiter->IsResumed()) {
        waiter->Resume();
      }
    }
  }

  void Enqueue(std::shared_ptr<Resumer> resumer) {
    std::vector<std::shared_ptr<Resumer>> to_wake;
    {
      std::lock_guard<std::mutex> lock(mutex);
      queue.push_back(std::move(resumer));
      to_wake.swap(waiters);
    }
    for (auto& waiter : to_wake) {
      if (waiter != nullptr && !waiter->IsResumed()) {
        waiter->Resume();
      }
    }
  }

  Result<TaskStatus> BackendStep(const TaskContext& task_ctx) {
    std::deque<std::shared_ptr<Resumer>> to_resume;
    {
      std::lock_guard<std::mutex> lock(mutex);
      to_resume.swap(queue);
    }

    for (auto& resumer : to_resume) {
      if (resumer != nullptr && !resumer->IsResumed()) {
        resumer->Resume();
      }
    }

    {
      std::lock_guard<std::mutex> lock(mutex);
      if (stopping && queue.empty()) {
        return TaskStatus::Finished();
      }
      if (!queue.empty()) {
        return TaskStatus::Continue();
      }
    }

    ARROW_ASSIGN_OR_RAISE(auto waiter, task_ctx.resumer_factory());
    std::vector<std::shared_ptr<Resumer>> one{waiter};
    ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory(std::move(one)));

    {
      std::lock_guard<std::mutex> lock(mutex);
      if (stopping) {
        return TaskStatus::Finished();
      }
      if (!queue.empty()) {
        return TaskStatus::Continue();
      }
      waiters.push_back(waiter);
    }

    return TaskStatus::Blocked(std::move(awaiter));
  }

  std::mutex mutex;
  std::deque<std::shared_ptr<Resumer>> queue;
  std::vector<std::shared_ptr<Resumer>> waiters;
  bool stopping = false;
};

class ScriptedSource final : public SourceOp {
 public:
  ScriptedSource(std::string name, std::vector<std::vector<Step>> steps,
                 std::vector<Trace>* traces,
                 std::shared_ptr<AutoResumeState> auto_resume_state = nullptr)
      : SourceOp(std::move(name)),
        steps_(std::move(steps)),
        pcs_(steps_.size(), 0),
        traces_(traces),
        auto_resume_state_(std::move(auto_resume_state)) {}

  PipelineSource Source() override {
    return [this](const TaskContext& task_ctx, ThreadId tid) -> OpResult {
      auto step = NextStep(tid);
      if (step.kind == Step::Kind::ERROR) {
        traces_->push_back(Trace{Name(), "Source", std::nullopt, step.error->ToString()});
        return *step.error;
      }
      if (step.kind == Step::Kind::BLOCKED) {
        auto resumer_r = task_ctx.resumer_factory();
        if (!resumer_r.ok()) {
          traces_->push_back(
              Trace{Name(), "Source", std::nullopt, resumer_r.status().ToString()});
          return resumer_r.status();
        }
        auto resumer = std::move(resumer_r).ValueOrDie();
        if (auto_resume_state_ != nullptr) {
          auto_resume_state_->Enqueue(resumer);
        }
        auto out = OpOutput::Blocked(std::move(resumer));
        traces_->push_back(Trace{Name(), "Source", std::nullopt, out.ToString()});
        return out;
      }

      auto out = std::move(*step.output);
      traces_->push_back(Trace{Name(), "Source", std::nullopt, out.ToString()});
      return out;
    };
  }

  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override {
    if (auto_resume_state_ == nullptr) {
      return std::nullopt;
    }

    Task task(Name() + ".BackendAutoResume",
              [state = auto_resume_state_](const TaskContext& task_ctx, TaskId)
                  -> Result<TaskStatus> { return state->BackendStep(task_ctx); },
              {TaskHint::Type::IO});
    return TaskGroup(Name() + ".BackendAutoResume", std::move(task), /*num_tasks=*/1);
  }

 private:
  Step NextStep(ThreadId tid) {
    if (tid >= steps_.size()) {
      ADD_FAILURE() << "ScriptedSource thread_id out of range";
      return ErrorStep(Status::Invalid("ScriptedSource thread_id out of range"));
    }
    if (pcs_[tid] >= steps_[tid].size()) {
      ADD_FAILURE() << "ScriptedSource script exhausted";
      return ErrorStep(Status::Invalid("ScriptedSource script exhausted"));
    }
    return steps_[tid][pcs_[tid]++];
  }

  std::vector<std::vector<Step>> steps_;
  std::vector<std::size_t> pcs_;
  std::vector<Trace>* traces_;
  std::shared_ptr<AutoResumeState> auto_resume_state_;
};

class ScriptedPipe final : public PipeOp {
 public:
  ScriptedPipe(std::string name, std::vector<std::vector<Step>> pipe_steps,
               std::vector<std::vector<Step>> drain_steps, std::vector<Trace>* traces,
               std::unique_ptr<SourceOp> implicit_source = nullptr,
               std::shared_ptr<AutoResumeState> auto_resume_state = nullptr)
      : PipeOp(std::move(name)),
        pipe_steps_(std::move(pipe_steps)),
        drain_steps_(std::move(drain_steps)),
        pipe_pcs_(pipe_steps_.size(), 0),
        drain_pcs_(drain_steps_.size(), 0),
        traces_(traces),
        implicit_source_(std::move(implicit_source)),
        auto_resume_state_(std::move(auto_resume_state)) {}

  PipelinePipe Pipe() override {
    return [this](const TaskContext& task_ctx, ThreadId tid,
                  std::optional<Batch> input) -> OpResult {
      auto step = NextPipeStep(tid, input);
      return ExecuteStep(task_ctx, tid, "Pipe", std::move(step), std::move(input));
    };
  }

  PipelineDrain Drain() override {
    if (drain_steps_.empty()) {
      return {};
    }
    return [this](const TaskContext& task_ctx, ThreadId tid) -> OpResult {
      auto step = NextDrainStep(tid);
      return ExecuteStep(task_ctx, tid, "Drain", std::move(step), std::nullopt);
    };
  }

  std::unique_ptr<SourceOp> ImplicitSource() override {
    return std::move(implicit_source_);
  }

 private:
  Step NextPipeStep(ThreadId tid, const std::optional<Batch>& input) {
    if (tid >= pipe_steps_.size()) {
      ADD_FAILURE() << "ScriptedPipe thread_id out of range";
      return ErrorStep(Status::Invalid("ScriptedPipe thread_id out of range"));
    }
    if (pipe_pcs_[tid] >= pipe_steps_[tid].size()) {
      ADD_FAILURE() << "ScriptedPipe pipe script exhausted";
      return ErrorStep(Status::Invalid("ScriptedPipe pipe script exhausted"));
    }
    Step step = pipe_steps_[tid][pipe_pcs_[tid]++];
    CheckExpectedInput(step, input);
    return step;
  }

  Step NextDrainStep(ThreadId tid) {
    if (tid >= drain_steps_.size()) {
      ADD_FAILURE() << "ScriptedPipe thread_id out of range (drain)";
      return ErrorStep(Status::Invalid("ScriptedPipe thread_id out of range"));
    }
    if (drain_pcs_[tid] >= drain_steps_[tid].size()) {
      ADD_FAILURE() << "ScriptedPipe drain script exhausted";
      return ErrorStep(Status::Invalid("ScriptedPipe drain script exhausted"));
    }
    return drain_steps_[tid][drain_pcs_[tid]++];
  }

  static void CheckExpectedInput(const Step& step, const std::optional<Batch>& input) {
    if (!step.expected_input.has_value()) {
      return;
    }
    ASSERT_EQ(input.has_value(), step.expected_input->has_value());
    if (input.has_value()) {
      ASSERT_EQ(*input, **step.expected_input);
    }
  }

  OpResult ExecuteStep(const TaskContext& task_ctx, ThreadId /*tid*/, std::string method,
                       Step step, std::optional<Batch> input) {
    if (step.kind == Step::Kind::ERROR) {
      traces_->push_back(
          Trace{Name(), std::move(method), std::move(input), step.error->ToString()});
      return *step.error;
    }

    if (step.kind == Step::Kind::BLOCKED) {
      auto resumer_r = task_ctx.resumer_factory();
      if (!resumer_r.ok()) {
        traces_->push_back(Trace{Name(), std::move(method), std::move(input),
                                 resumer_r.status().ToString()});
        return resumer_r.status();
      }
      auto resumer = std::move(resumer_r).ValueOrDie();
      if (auto_resume_state_ != nullptr) {
        auto_resume_state_->Enqueue(resumer);
      }
      auto out = OpOutput::Blocked(std::move(resumer));
      traces_->push_back(
          Trace{Name(), std::move(method), std::move(input), out.ToString()});
      return out;
    }

    auto out = std::move(*step.output);
    traces_->push_back(
        Trace{Name(), std::move(method), std::move(input), out.ToString()});
    return out;
  }

  std::vector<std::vector<Step>> pipe_steps_;
  std::vector<std::vector<Step>> drain_steps_;
  std::vector<std::size_t> pipe_pcs_;
  std::vector<std::size_t> drain_pcs_;
  std::vector<Trace>* traces_;
  std::unique_ptr<SourceOp> implicit_source_;
  std::shared_ptr<AutoResumeState> auto_resume_state_;
};

class ScriptedSink final : public SinkOp {
 public:
  ScriptedSink(std::string name, std::vector<std::vector<Step>> steps,
               std::vector<Trace>* traces,
               std::shared_ptr<AutoResumeState> auto_resume_state = nullptr)
      : SinkOp(std::move(name)),
        steps_(std::move(steps)),
        pcs_(steps_.size(), 0),
        traces_(traces),
        auto_resume_state_(std::move(auto_resume_state)) {}

  PipelineSink Sink() override {
    return [this](const TaskContext& task_ctx, ThreadId tid,
                  std::optional<Batch> input) -> OpResult {
      auto step = NextStep(tid, input);
      if (step.kind == Step::Kind::ERROR) {
        traces_->push_back(
            Trace{Name(), "Sink", std::move(input), step.error->ToString()});
        return *step.error;
      }
      if (step.kind == Step::Kind::BLOCKED) {
        auto resumer_r = task_ctx.resumer_factory();
        if (!resumer_r.ok()) {
          traces_->push_back(
              Trace{Name(), "Sink", std::move(input), resumer_r.status().ToString()});
          return resumer_r.status();
        }
        auto resumer = std::move(resumer_r).ValueOrDie();
        if (auto_resume_state_ != nullptr) {
          auto_resume_state_->Enqueue(resumer);
        }
        auto out = OpOutput::Blocked(std::move(resumer));
        traces_->push_back(Trace{Name(), "Sink", std::move(input), out.ToString()});
        return out;
      }

      auto out = std::move(*step.output);
      traces_->push_back(Trace{Name(), "Sink", std::move(input), out.ToString()});
      return out;
    };
  }

  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override {
    if (auto_resume_state_ == nullptr) {
      return std::nullopt;
    }

    Task task(Name() + ".BackendAutoResume",
              [state = auto_resume_state_](const TaskContext& task_ctx, TaskId)
                  -> Result<TaskStatus> { return state->BackendStep(task_ctx); },
              {TaskHint::Type::IO});
    return TaskGroup(Name() + ".BackendAutoResume", std::move(task), /*num_tasks=*/1);
  }
  std::unique_ptr<SourceOp> ImplicitSource() override { return nullptr; }

 private:
  Step NextStep(ThreadId tid, const std::optional<Batch>& input) {
    if (tid >= steps_.size()) {
      ADD_FAILURE() << "ScriptedSink thread_id out of range";
      return ErrorStep(Status::Invalid("ScriptedSink thread_id out of range"));
    }
    if (pcs_[tid] >= steps_[tid].size()) {
      ADD_FAILURE() << "ScriptedSink script exhausted";
      return ErrorStep(Status::Invalid("ScriptedSink script exhausted"));
    }
    Step step = steps_[tid][pcs_[tid]++];
    if (step.expected_input.has_value()) {
      EXPECT_EQ(input.has_value(), step.expected_input->has_value());
      if (input.has_value()) {
        EXPECT_EQ(*input, **step.expected_input);
      }
    }
    return step;
  }

  std::vector<std::vector<Step>> steps_;
  std::vector<std::size_t> pcs_;
  std::vector<Trace>* traces_;
  std::shared_ptr<AutoResumeState> auto_resume_state_;
};

}  // namespace

using PipelineExec = bp::PipelineExec<Traits>;

struct LegacyPipeExecRunner {
  static constexpr const char* kName = "PipeExec";

  static TaskGroup MakeTaskGroup(const PipelineExec& exec, std::size_t idx) {
    return exec.Pipelinexes()[idx].PipeExec().TaskGroup();
  }
};

struct CoroPipeExecRunner {
  static constexpr const char* kName = "PipeExecCoro";

  static TaskGroup MakeTaskGroup(const PipelineExec& exec, std::size_t idx) {
    return exec.Pipelinexes()[idx].PipeExecCoro().TaskGroup();
  }
};

template <class RunnerT, class SchedulerT>
struct PipeExecTestType {
  using Runner = RunnerT;
  using Scheduler = SchedulerT;

  static TaskGroup MakeTaskGroup(const PipelineExec& exec, std::size_t idx) {
    return Runner::MakeTaskGroup(exec, idx);
  }
};

using PipeExecTestTypes =
    ::testing::Types<PipeExecTestType<LegacyPipeExecRunner, NaiveParallelScheduler>,
                     PipeExecTestType<LegacyPipeExecRunner, AsyncDualPoolScheduler>,
                     PipeExecTestType<LegacyPipeExecRunner, ParallelCoroScheduler>,
                     PipeExecTestType<LegacyPipeExecRunner, SequentialCoroScheduler>,
                     PipeExecTestType<CoroPipeExecRunner, NaiveParallelScheduler>,
                     PipeExecTestType<CoroPipeExecRunner, AsyncDualPoolScheduler>,
                     PipeExecTestType<CoroPipeExecRunner, ParallelCoroScheduler>,
                     PipeExecTestType<CoroPipeExecRunner, SequentialCoroScheduler>>;

template <class Param>
class PipeExecTest : public ::testing::Test {
 public:
  using Scheduler = typename Param::Scheduler;

  PipeExecTest() { task_ctx_ = scheduler_.MakeTaskContext(); }

 private:
 protected:
  Status RunToDone(const TaskGroup& group, const PipelineExec& exec, std::size_t idx,
                   std::vector<TaskStatus>* statuses = nullptr) {
    auto_resume_state_->Start();
    auto backend_groups = CollectBackendGroups(exec, idx);

    std::vector<typename Scheduler::TaskGroupHandle> backend_handles;
    backend_handles.reserve(backend_groups.size());
    for (const auto& backend : backend_groups) {
      backend_handles.push_back(scheduler_.ScheduleTaskGroup(backend, task_ctx_));
    }

    auto handle = scheduler_.ScheduleTaskGroup(group, task_ctx_, statuses);
    auto result = scheduler_.WaitTaskGroup(handle);

    auto_resume_state_->Stop();
    for (auto& backend_handle : backend_handles) {
      (void)scheduler_.WaitTaskGroup(backend_handle);
    }

    if (!result.ok()) {
      return result.status();
    }

    if (!result->IsFinished() && !result->IsCancelled()) {
      return Status::Invalid("PipeExecTest: unexpected final status: " +
                             result->ToString());
    }
    return Status::OK();
  }

  Status RunToDone(const PipelineExec& exec, std::size_t idx,
                   std::vector<TaskStatus>* statuses = nullptr) {
    auto group = Param::MakeTaskGroup(exec, idx);
    return RunToDone(group, exec, idx, statuses);
  }

  std::shared_ptr<AutoResumeState> auto_resume_state_ =
      std::make_shared<AutoResumeState>();
  Scheduler scheduler_;
  TaskContext task_ctx_;

 private:
  std::vector<TaskGroup> CollectBackendGroups(const PipelineExec& exec,
                                              std::size_t idx) const {
    std::vector<TaskGroup> backend_groups;

    if (const auto& sink_backend = exec.Sink().backend; sink_backend.has_value()) {
      backend_groups.push_back(*sink_backend);
    }

    auto source_execs = exec.Pipelinexes()[idx].SourceExecs();
    for (auto& src_exec : source_execs) {
      if (src_exec.backend.has_value()) {
        backend_groups.push_back(std::move(*src_exec.backend));
      }
    }

    return backend_groups;
  }
};

/// Names each typed test after its runtime and scheduler, as in
/// `PipeExecTest/PipeExecCoro_AsyncDualPool.X`, so that a filter can select them (the
/// sanitizer CI does).
struct PipeExecTestNames {
  template <typename Param>
  static std::string GetName(int) {
    using Scheduler = typename Param::Scheduler;
    std::string scheduler;
    if constexpr (std::is_same_v<Scheduler, AsyncDualPoolScheduler>) {
      scheduler = "AsyncDualPool";
    } else if constexpr (std::is_same_v<Scheduler, NaiveParallelScheduler>) {
      scheduler = "NaiveParallel";
    } else if constexpr (std::is_same_v<Scheduler, ParallelCoroScheduler>) {
      scheduler = "ParallelCoro";
    } else {
      static_assert(std::is_same_v<Scheduler, SequentialCoroScheduler>);
      scheduler = "SequentialCoro";
    }
    return std::string(Param::Runner::kName) + "_" + scheduler;
  }
};

TYPED_TEST_SUITE(PipeExecTest, PipeExecTestTypes, PipeExecTestNames);

TYPED_TEST(PipeExecTest, EmptySourceFinishesWithoutCallingSink) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);
  ScriptedSink sink("Sink", {{}}, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  ASSERT_EQ(exec.Pipelinexes().size(), 1);

  auto group = TypeParam::MakeTaskGroup(exec, 0);

  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));
  ASSERT_FALSE(statuses.empty());
  EXPECT_TRUE(statuses.back().IsFinished());

  ASSERT_EQ(traces.size(), 1);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, EmptySourceNotReady) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{BlockedStep(), OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);
  ScriptedSink sink("Sink", {{}}, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  ASSERT_EQ(exec.Pipelinexes().size(), 1);

  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsBlocked());
  ASSERT_EQ(traces.size(), 1);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "BLOCKED"}));

  // Calling again without resuming stays blocked and does not re-invoke Source().
  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsBlocked());
  ASSERT_EQ(traces.size(), 1);

  const auto* resumers = GetResumers(status_r->GetAwaiter().get());
  ASSERT_NE(resumers, nullptr);
  for (auto& resumer : *resumers) {
    resumer->Resume();
  }

  ASSERT_OK(this->RunToDone(group, exec, 0));
  ASSERT_EQ(traces.size(), 2);
  EXPECT_EQ(traces[1], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, TwoSourceOneNotReady) {
  std::vector<Trace> traces;

  ScriptedSource source1("Source1", {{BlockedStep(), OutputStep(OpOutput::Finished())}},
                         &traces, this->auto_resume_state_);
  ScriptedSource source2("Source2", {{OutputStep(OpOutput::Finished())}}, &traces,
                         this->auto_resume_state_);
  ScriptedSink sink("Sink", {{}}, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source1, {}}, PipelineChannel{&source2, {}}},
                    &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  ASSERT_EQ(exec.Pipelinexes().size(), 1);

  auto group = TypeParam::MakeTaskGroup(exec, 0);

  // First run can make progress on channel 2 even if channel 1 is blocked.
  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsContinue());

  ASSERT_EQ(traces.size(), 2);
  EXPECT_EQ(traces[0], (Trace{"Source1", "Source", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[1], (Trace{"Source2", "Source", std::nullopt, "FINISHED"}));

  // Now only channel 1 is unfinished and blocked -> task blocks.
  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsBlocked());

  const auto* resumers = GetResumers(status_r2->GetAwaiter().get());
  ASSERT_NE(resumers, nullptr);
  ASSERT_EQ(resumers->size(), 1);
  (*resumers)[0]->Resume();

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 3);
  EXPECT_EQ(traces[2], (Trace{"Source1", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, YieldedChannelResumesBeforeAnEarlierReadyChannel) {
  std::vector<Trace> traces;

  ScriptedSource earlier("Earlier",
                         {{BlockedStep(), OutputStep(OpOutput::SourcePipeHasMore(B(2))),
                           OutputStep(OpOutput::Finished())}},
                         &traces);
  ScriptedSource later(
      "Later",
      {{OutputStep(OpOutput::SourcePipeHasMore(B(1))), OutputStep(OpOutput::Finished())}},
      &traces);
  ScriptedPipe pipe(
      "Pipe",
      {{OutputStep(OpOutput::PipeYield(), std::optional<std::optional<Batch>>(B(1))),
        OutputStep(OpOutput::PipeYieldBack(),
                   std::optional<std::optional<Batch>>(std::nullopt)),
        OutputStep(OpOutput::PipeEven(B(1)),
                   std::optional<std::optional<Batch>>(std::nullopt))}},
      {}, &traces);
  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(2))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(1)))}},
                    &traces);

  Pipeline pipeline(
      "P", {PipelineChannel{&earlier, {}}, PipelineChannel{&later, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  // Capture the resumer the blocked source creates so the test can resume it while
  // the other channel is mid-yield.
  std::vector<std::shared_ptr<Resumer>> created;
  TaskContext ctx = this->task_ctx_;
  ctx.resumer_factory =
      [&created,
       base = this->task_ctx_.resumer_factory]() -> Result<std::shared_ptr<Resumer>> {
    auto resumer_r = base();
    if (resumer_r.ok()) {
      created.push_back(*resumer_r);
    }
    return resumer_r;
  };

  auto status_r = group.Task()(ctx, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsYield());
  ASSERT_EQ(created.size(), 1u);
  created[0]->Resume();

  // The yield-back step belongs to the yielding channel, even though the earlier
  // channel is runnable again.
  status_r = group.Task()(ctx, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsContinue());
  ASSERT_EQ(traces.size(), 4u);
  EXPECT_EQ(traces[0], (Trace{"Earlier", "Source", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[1], (Trace{"Later", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[2], (Trace{"Pipe", "Pipe", B(1), "PIPE_YIELD"}));
  EXPECT_EQ(traces[3], (Trace{"Pipe", "Pipe", std::nullopt, "PIPE_YIELD_BACK"}));

  for (int i = 0; i < 16; ++i) {
    status_r = group.Task()(ctx, 0);
    ASSERT_TRUE(status_r.ok());
    if (status_r->IsFinished()) {
      break;
    }
    ASSERT_TRUE(status_r->IsContinue()) << status_r->ToString();
  }
  ASSERT_TRUE(status_r->IsFinished());
}

namespace {

/// Records the `int` query context visible to every Source() call.
class ContextRecordingSource final : public SourceOp {
 public:
  explicit ContextRecordingSource(std::vector<int>* seen)
      : SourceOp("ContextRecordingSource"), seen_(seen) {}

  PipelineSource Source() override {
    return [this](const TaskContext& task_ctx, ThreadId) -> OpResult {
      seen_->push_back(*task_ctx.ContextAs<int>());
      if (seen_->size() < 3) {
        return OpOutput::SourcePipeHasMore(B(static_cast<int>(seen_->size())));
      }
      return OpOutput::Finished();
    };
  }
  std::vector<TaskGroup> Frontend() override { return {}; }
  std::optional<TaskGroup> Backend() override { return std::nullopt; }

 private:
  std::vector<int>* seen_;
};

}  // namespace

TYPED_TEST(PipeExecTest, EachCallUsesTheTaskContextItWasGiven) {
  std::vector<Trace> traces;
  std::vector<int> seen;
  ContextRecordingSource source(&seen);
  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore()),
                      OutputStep(OpOutput::PipeSinkNeedsMore())}},
                    &traces);
  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  // Every call gets a distinct TaskContext object, as with a scheduler that builds
  // contexts on the fly. (They are all kept alive so that a runtime holding on to the
  // first context reads stale-but-valid memory and the assertion below catches it.)
  std::vector<int> query_contexts = {10, 20, 30, 40};
  std::vector<std::unique_ptr<TaskContext>> contexts;
  for (std::size_t call = 0; call < query_contexts.size(); ++call) {
    contexts.push_back(std::make_unique<TaskContext>(this->task_ctx_));
    contexts.back()->context = &query_contexts[call];
    auto status_r = group.Task()(*contexts.back(), 0);
    ASSERT_TRUE(status_r.ok());
    if (status_r->IsFinished()) {
      break;
    }
  }

  EXPECT_EQ(seen, (std::vector<int>{10, 20, 30}));
}

TYPED_TEST(PipeExecTest, OnePass) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(1)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));

  ASSERT_GE(statuses.size(), 2u);
  EXPECT_TRUE(statuses[0].IsContinue());
  EXPECT_TRUE(statuses.back().IsFinished());

  ASSERT_EQ(traces.size(), 3);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Sink", "Sink", B(1), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[2], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, OnePassDirectFinish) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::Finished(std::optional<Batch>(B(1))))}},
                        &traces, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(1)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));

  ASSERT_GE(statuses.size(), 2u);
  EXPECT_TRUE(statuses[0].IsContinue());
  EXPECT_TRUE(statuses.back().IsFinished());

  ASSERT_EQ(traces.size(), 2);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[1], (Trace{"Sink", "Sink", B(1), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, OnePassWithPipe) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe", {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 4);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "PIPE_EVEN"}));
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", B(10), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[3], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, PipeNeedsMoreGoesBackToSource) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished(std::optional<Batch>(B(2))))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe("Pipe",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(1))),
                      OutputStep(OpOutput::PipeEven(/*batch=*/B(2)),
                                 std::optional<std::optional<Batch>>(B(2)))}},
                    /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr,
                    this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(2)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 5);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[2], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[3], (Trace{"Pipe", "Pipe", B(2), "PIPE_EVEN"}));
  EXPECT_EQ(traces[4], (Trace{"Sink", "Sink", B(2), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, PipeHasMoreResumesPipeBeforeSource) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(10)),
                   std::optional<std::optional<Batch>>(B(1))),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(11)),
                   std::optional<std::optional<Batch>>(std::optional<Batch>{}))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(10))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(11)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 6);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", B(10), "PIPE_SINK_NEEDS_MORE"}));

  // Pipe is re-entered (input=nullopt) before source finishes.
  EXPECT_EQ(traces[3], (Trace{"Pipe", "Pipe", std::nullopt, "PIPE_EVEN"}));
  EXPECT_EQ(traces[4], (Trace{"Sink", "Sink", B(11), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[5], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, PipeYieldHandshake) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      {{OutputStep(OpOutput::PipeYield(), std::optional<std::optional<Batch>>(B(1))),
        OutputStep(OpOutput::PipeYieldBack(),
                   std::optional<std::optional<Batch>>(std::optional<Batch>{})),
        OutputStep(OpOutput::PipeSinkNeedsMore(),
                   std::optional<std::optional<Batch>>(std::optional<Batch>{}))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsYield());

  // Re-enter after yield: yield-back + continue running.
  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));

  ASSERT_FALSE(traces.empty());
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "PIPE_YIELD"}));
  EXPECT_EQ(traces[2], (Trace{"Pipe", "Pipe", std::nullopt, "PIPE_YIELD_BACK"}));
}

TYPED_TEST(PipeExecTest, PipeAsyncSpill) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      {{BlockedStep(ExpectInput(B(1))),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(std::nullopt))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 4);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "BLOCKED"}));
  EXPECT_EQ(traces[2], (Trace{"Pipe", "Pipe", std::nullopt, "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[3], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, PipeBlockedResumesWithNullInput) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      {{BlockedStep(std::optional<std::optional<Batch>>(B(1))),
        OutputStep(OpOutput::PipeSinkNeedsMore(),
                   std::optional<std::optional<Batch>>(std::optional<Batch>{}))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsBlocked());

  // Calling again without resuming stays blocked and does not re-invoke Pipe().
  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsBlocked());

  // Resume and complete.
  const auto* resumers = GetResumers(status_r->GetAwaiter().get());
  ASSERT_NE(resumers, nullptr);
  for (auto& resumer : *resumers) {
    resumer->Resume();
  }
  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_GE(traces.size(), 2u);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "BLOCKED"}));
}

TYPED_TEST(PipeExecTest, SinkBackpressureResumesWithNullInput) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished())}},
                        &traces, this->auto_resume_state_);

  ScriptedSink sink(
      "Sink",
      {{BlockedStep(std::optional<std::optional<Batch>>(B(1))),
        BlockedStep(std::optional<std::optional<Batch>>(std::optional<Batch>{})),
        OutputStep(OpOutput::PipeSinkNeedsMore(),
                   std::optional<std::optional<Batch>>(std::optional<Batch>{}))}},
      &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  // First call blocks in sink.
  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsBlocked());

  const auto* resumers = GetResumers(status_r->GetAwaiter().get());
  ASSERT_NE(resumers, nullptr);
  for (auto& resumer : *resumers) {
    resumer->Resume();
  }

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_GE(traces.size(), 2u);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Sink", "Sink", B(1), "BLOCKED"}));

  // Sink is re-entered with input=nullopt (backpressure re-entry path).
  ASSERT_GE(traces.size(), 3u);
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", std::nullopt, "BLOCKED"}));
}

TYPED_TEST(PipeExecTest, DrainProducesTailOutput) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);

  ScriptedPipe pipe("Pipe",
                    /*pipe_steps=*/{{}},
                    /*drain_steps=*/
                    {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                      OutputStep(OpOutput::Finished(std::optional<Batch>(B(2))))}},
                    &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(1))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(),
                                 std::optional<std::optional<Batch>>(B(2)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 5);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Drain", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", B(1), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[3], (Trace{"Pipe", "Drain", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[4], (Trace{"Sink", "Sink", B(2), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, Drain) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished(std::optional<Batch>(B(2))))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      /*pipe_steps=*/
      {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1))),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(20)), ExpectInput(B(2)))}},
      /*drain_steps=*/
      {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(30))),
        OutputStep(OpOutput::PipeYield()), OutputStep(OpOutput::PipeYieldBack()),
        OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(31))), BlockedStep(),
        OutputStep(OpOutput::Finished(std::optional<Batch>(B(32))))}},
      &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(20))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(30))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(31))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(32)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));

  // Draining includes a yield handshake.
  ASSERT_FALSE(statuses.empty());
  EXPECT_TRUE(std::any_of(statuses.begin(), statuses.end(),
                          [](const TaskStatus& s) { return s.IsYield(); }));

  ASSERT_EQ(traces.size(), 15);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "PIPE_EVEN"}));
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", B(10), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[3], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[4], (Trace{"Pipe", "Pipe", B(2), "PIPE_EVEN"}));
  EXPECT_EQ(traces[5], (Trace{"Sink", "Sink", B(20), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[6], (Trace{"Pipe", "Drain", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[7], (Trace{"Sink", "Sink", B(30), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[8], (Trace{"Pipe", "Drain", std::nullopt, "PIPE_YIELD"}));
  EXPECT_EQ(traces[9], (Trace{"Pipe", "Drain", std::nullopt, "PIPE_YIELD_BACK"}));
  EXPECT_EQ(traces[10], (Trace{"Pipe", "Drain", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[11], (Trace{"Sink", "Sink", B(31), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[12], (Trace{"Pipe", "Drain", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[13], (Trace{"Pipe", "Drain", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[14], (Trace{"Sink", "Sink", B(32), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, ImplicitSource) {
  std::vector<Trace> traces;

  auto implicit_source_up = std::make_unique<ScriptedSource>(
      "ImplicitSource",
      std::vector<std::vector<Step>>{
          {OutputStep(OpOutput::Finished(std::optional<Batch>(B(2))))}},
      &traces, this->auto_resume_state_);
  auto* implicit_source = implicit_source_up.get();

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::Finished(std::optional<Batch>(B(1))))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe", {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1)))}},
      /*drain_steps=*/{}, &traces, std::move(implicit_source_up),
      this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(2)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  ASSERT_EQ(exec.Pipelinexes().size(), 2);
  ASSERT_EQ(exec.Pipelinexes()[1].Channels().size(), 1);
  ASSERT_EQ(exec.Pipelinexes()[1].Channels()[0].source_op, implicit_source);

  ASSERT_OK(this->RunToDone(exec, 0));
  ASSERT_OK(this->RunToDone(exec, 1));

  ASSERT_EQ(traces.size(), 5);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "PIPE_EVEN"}));
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", B(10), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[3], (Trace{"ImplicitSource", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[4], (Trace{"Sink", "Sink", B(2), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, Backpressure) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::Finished(std::optional<Batch>(B(2))))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      /*pipe_steps=*/
      {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1))),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(20)), ExpectInput(B(2)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink(
      "Sink",
      {{BlockedStep(ExpectInput(B(10))), BlockedStep(ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(20)))}},
      &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 8);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe", "Pipe", B(1), "PIPE_EVEN"}));
  EXPECT_EQ(traces[2], (Trace{"Sink", "Sink", B(10), "BLOCKED"}));
  EXPECT_EQ(traces[3], (Trace{"Sink", "Sink", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[4], (Trace{"Sink", "Sink", std::nullopt, "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[5], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[6], (Trace{"Pipe", "Pipe", B(2), "PIPE_EVEN"}));
  EXPECT_EQ(traces[7], (Trace{"Sink", "Sink", B(20), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, MultiPipe) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(2))),
                          OutputStep(OpOutput::Finished(std::optional<Batch>(B(3))))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe1(
      "Pipe1",
      /*pipe_steps=*/
      {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1))),
        OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(11)), ExpectInput(B(2))),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(13)), ExpectInput(B(3)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedPipe pipe2(
      "Pipe2",
      /*pipe_steps=*/
      {{OutputStep(OpOutput::PipeYield(), ExpectInput(B(10))),
        OutputStep(OpOutput::PipeYieldBack(), ExpectInput(std::nullopt)),
        OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(100)),
                   ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(200)), ExpectInput(B(11))),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(300)), ExpectInput(B(13)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink(
      "Sink",
      {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(100))),
        BlockedStep(ExpectInput(B(200))),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(300)))}},
      &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe1, &pipe2}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));
  EXPECT_TRUE(std::any_of(statuses.begin(), statuses.end(),
                          [](const TaskStatus& s) { return s.IsYield(); }));

  ASSERT_EQ(traces.size(), 17);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe1", "Pipe", B(1), "PIPE_EVEN"}));
  EXPECT_EQ(traces[2], (Trace{"Pipe2", "Pipe", B(10), "PIPE_YIELD"}));
  EXPECT_EQ(traces[3], (Trace{"Pipe2", "Pipe", std::nullopt, "PIPE_YIELD_BACK"}));
  EXPECT_EQ(traces[4], (Trace{"Pipe2", "Pipe", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[5], (Trace{"Sink", "Sink", B(100), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[6], (Trace{"Pipe2", "Pipe", std::nullopt, "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[7], (Trace{"Source", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[8], (Trace{"Pipe1", "Pipe", B(2), "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[9], (Trace{"Pipe2", "Pipe", B(11), "PIPE_EVEN"}));
  EXPECT_EQ(traces[10], (Trace{"Sink", "Sink", B(200), "BLOCKED"}));
  EXPECT_EQ(traces[11], (Trace{"Sink", "Sink", std::nullopt, "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[12], (Trace{"Pipe1", "Pipe", std::nullopt, "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[13], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[14], (Trace{"Pipe1", "Pipe", B(3), "PIPE_EVEN"}));
  EXPECT_EQ(traces[15], (Trace{"Pipe2", "Pipe", B(13), "PIPE_EVEN"}));
  EXPECT_EQ(traces[16], (Trace{"Sink", "Sink", B(300), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, MultiDrain) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);

  ScriptedPipe pipe1("Pipe1", /*pipe_steps=*/{{}},
                     /*drain_steps=*/
                     {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                       OutputStep(OpOutput::Finished())}},
                     &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedPipe pipe2(
      "Pipe2",
      /*pipe_steps=*/
      {{OutputStep(OpOutput::PipeYield(), ExpectInput(B(1))),
        OutputStep(OpOutput::PipeYieldBack(), ExpectInput(std::nullopt)),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(std::nullopt))}},
      /*drain_steps=*/
      {{BlockedStep(), OutputStep(OpOutput::Finished(std::optional<Batch>(B(2))))}},
      &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(2)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe1, &pipe2}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  std::vector<TaskStatus> statuses;
  ASSERT_OK(this->RunToDone(group, exec, 0, &statuses));
  EXPECT_TRUE(std::any_of(statuses.begin(), statuses.end(),
                          [](const TaskStatus& s) { return s.IsYield(); }));

  ASSERT_EQ(traces.size(), 10);
  EXPECT_EQ(traces[0], (Trace{"Source", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[1], (Trace{"Pipe1", "Drain", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[2], (Trace{"Pipe2", "Pipe", B(1), "PIPE_YIELD"}));
  EXPECT_EQ(traces[3], (Trace{"Pipe2", "Pipe", std::nullopt, "PIPE_YIELD_BACK"}));
  EXPECT_EQ(traces[4], (Trace{"Pipe2", "Pipe", std::nullopt, "PIPE_EVEN"}));
  EXPECT_EQ(traces[5], (Trace{"Sink", "Sink", B(10), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[6], (Trace{"Pipe1", "Drain", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[7], (Trace{"Pipe2", "Drain", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[8], (Trace{"Pipe2", "Drain", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[9], (Trace{"Sink", "Sink", B(2), "PIPE_SINK_NEEDS_MORE"}));
}

TYPED_TEST(PipeExecTest, MultiChannel) {
  std::vector<Trace> traces;

  ScriptedSource source1(
      "Source1",
      {{BlockedStep(), OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
        OutputStep(OpOutput::Finished())}},
      &traces);
  ScriptedPipe pipe1(
      "Pipe1", {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1)))}},
      /*drain_steps=*/{}, &traces);

  ScriptedSource source2(
      "Source2",
      {{BlockedStep(), OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(2))),
        OutputStep(OpOutput::Finished())}},
      &traces);
  ScriptedPipe pipe2(
      "Pipe2",
      {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(20)), ExpectInput(B(2))),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(21)), ExpectInput(std::nullopt))}},
      /*drain_steps=*/{}, &traces);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(20))),
                      OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(21)))}},
                    &traces);

  Pipeline pipeline(
      "P", {PipelineChannel{&source1, {&pipe1}}, PipelineChannel{&source2, {&pipe2}}},
      &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  // Both channels start blocked.
  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsBlocked());

  const auto* resumers = GetResumers(status_r->GetAwaiter().get());
  ASSERT_NE(resumers, nullptr);
  ASSERT_EQ(resumers->size(), 2);

  // Resume only channel 0 first (leave channel 1 blocked).
  (*resumers)[0]->Resume();

  // Channel 0 can now run and reach sink.
  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsContinue());

  // Finish channel 0; task still continues because channel 1 is blocked.
  auto status_r3 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r3.ok());
  ASSERT_TRUE(status_r3->IsContinue());

  // Now the only unfinished channel is blocked -> task blocks with a single resumer.
  auto status_r4 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r4.ok());
  ASSERT_TRUE(status_r4->IsBlocked());
  const auto* resumers2 = GetResumers(status_r4->GetAwaiter().get());
  ASSERT_NE(resumers2, nullptr);
  ASSERT_EQ(resumers2->size(), 1);
  (*resumers2)[0]->Resume();

  ASSERT_OK(this->RunToDone(group, exec, 0));

  ASSERT_EQ(traces.size(), 12);
  EXPECT_EQ(traces[0], (Trace{"Source1", "Source", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[1], (Trace{"Source2", "Source", std::nullopt, "BLOCKED"}));
  EXPECT_EQ(traces[2],
            (Trace{"Source1", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[3], (Trace{"Pipe1", "Pipe", B(1), "PIPE_EVEN"}));
  EXPECT_EQ(traces[4], (Trace{"Sink", "Sink", B(10), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[5], (Trace{"Source1", "Source", std::nullopt, "FINISHED"}));
  EXPECT_EQ(traces[6],
            (Trace{"Source2", "Source", std::nullopt, "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[7], (Trace{"Pipe2", "Pipe", B(2), "SOURCE_PIPE_HAS_MORE"}));
  EXPECT_EQ(traces[8], (Trace{"Sink", "Sink", B(20), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[9], (Trace{"Pipe2", "Pipe", std::nullopt, "PIPE_EVEN"}));
  EXPECT_EQ(traces[10], (Trace{"Sink", "Sink", B(21), "PIPE_SINK_NEEDS_MORE"}));
  EXPECT_EQ(traces[11], (Trace{"Source2", "Source", std::nullopt, "FINISHED"}));
}

TYPED_TEST(PipeExecTest, MultiChannelAllBlockedReturnsTaskBlocked) {
  std::vector<Trace> traces;

  ScriptedSource source1("Source1", {{BlockedStep()}}, &traces);
  ScriptedSource source2("Source2", {{BlockedStep()}}, &traces);
  ScriptedSink sink("Sink", {{}}, &traces);

  Pipeline pipeline("P", {PipelineChannel{&source1, {}}, PipelineChannel{&source2, {}}},
                    &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r.ok());
  ASSERT_TRUE(status_r->IsBlocked());

  const auto* resumers = GetResumers(status_r->GetAwaiter().get());
  ASSERT_NE(resumers, nullptr);
  ASSERT_EQ(resumers->size(), 2);
}

TYPED_TEST(PipeExecTest, ErrorCancelsSubsequentCalls) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{ErrorStep(Status::UnknownError("boom"))}}, &traces);
  ScriptedSink sink("Sink", {{}}, &traces);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto status_r = group.Task()(this->task_ctx_, 0);
  ASSERT_FALSE(status_r.ok());
  ASSERT_EQ(status_r.status().message(), "boom");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, DirectSourceError) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{ErrorStep(Status::UnknownError("42"))}}, &traces,
                        this->auto_resume_state_);
  ScriptedPipe pipe("Pipe", {{}} /*unused*/, /*drain_steps=*/{}, &traces,
                    /*implicit_source=*/nullptr, this->auto_resume_state_);
  ScriptedSink sink("Sink", {{}}, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, SourceErrorAfterBlocked) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{BlockedStep(), ErrorStep(Status::UnknownError("42"))}}, &traces,
                        this->auto_resume_state_);
  ScriptedPipe pipe("Pipe", {{}} /*unused*/, /*drain_steps=*/{}, &traces,
                    /*implicit_source=*/nullptr, this->auto_resume_state_);
  ScriptedSink sink("Sink", {{}}, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, SourceError) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          ErrorStep(Status::UnknownError("42"))}},
                        &traces, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(1)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, PipeError) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1)))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe("Pipe", {{ErrorStep(Status::UnknownError("42"), ExpectInput(B(1)))}},
                    /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr,
                    this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, PipeErrorAfterEven) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(2)))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe("Pipe",
                    {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1))),
                      ErrorStep(Status::UnknownError("42"), ExpectInput(B(2)))}},
                    /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr,
                    this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, PipeErrorAfterNeedsMore) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(2)))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe("Pipe",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(1))),
                      ErrorStep(Status::UnknownError("42"), ExpectInput(B(2)))}},
                    /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr,
                    this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, PipeErrorAfterHasMore) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1)))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe",
      {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(10)), ExpectInput(B(1))),
        ErrorStep(Status::UnknownError("42"), ExpectInput(std::nullopt))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, PipeErrorAfterYieldBack) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1)))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe("Pipe",
                    {{OutputStep(OpOutput::PipeYield(), ExpectInput(B(1))),
                      OutputStep(OpOutput::PipeYieldBack(), ExpectInput(std::nullopt)),
                      ErrorStep(Status::UnknownError("42"), ExpectInput(std::nullopt))}},
                    /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr,
                    this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, PipeErrorAfterBlocked) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1)))}},
                        &traces, this->auto_resume_state_);

  ScriptedPipe pipe("Pipe",
                    {{BlockedStep(ExpectInput(B(1))),
                      ErrorStep(Status::UnknownError("42"), ExpectInput(std::nullopt))}},
                    /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr,
                    this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, DrainError) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);

  ScriptedPipe pipe("Pipe", /*pipe_steps=*/{{}},
                    {{ErrorStep(Status::UnknownError("42"))}}, &traces,
                    /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, DrainErrorAfterHasMore) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);

  ScriptedPipe pipe("Pipe", /*pipe_steps=*/{{}},
                    {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                      ErrorStep(Status::UnknownError("42"))}},
                    &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(1)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, DrainErrorAfterYieldBack) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);

  ScriptedPipe pipe(
      "Pipe", /*pipe_steps=*/{{}},
      {{OutputStep(OpOutput::PipeYield()), OutputStep(OpOutput::PipeYieldBack()),
        ErrorStep(Status::UnknownError("42"))}},
      &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, DrainErrorAfterBlocked) {
  std::vector<Trace> traces;

  ScriptedSource source("Source", {{OutputStep(OpOutput::Finished())}}, &traces,
                        this->auto_resume_state_);

  ScriptedPipe pipe("Pipe", /*pipe_steps=*/{{}},
                    {{BlockedStep(), ErrorStep(Status::UnknownError("42"))}}, &traces,
                    /*implicit_source=*/nullptr, this->auto_resume_state_);

  ScriptedSink sink("Sink", {{}} /*unused*/, &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, SinkError) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1)))}},
                        &traces, this->auto_resume_state_);
  ScriptedPipe pipe(
      "Pipe", {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);
  ScriptedSink sink("Sink", {{ErrorStep(Status::UnknownError("42"), ExpectInput(B(10)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, SinkErrorAfterNeedsMore) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1))),
                          OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(2)))}},
                        &traces, this->auto_resume_state_);
  ScriptedPipe pipe(
      "Pipe",
      {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1))),
        OutputStep(OpOutput::PipeEven(/*batch=*/B(20)), ExpectInput(B(2)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);
  ScriptedSink sink("Sink",
                    {{OutputStep(OpOutput::PipeSinkNeedsMore(), ExpectInput(B(10))),
                      ErrorStep(Status::UnknownError("42"), ExpectInput(B(20)))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

TYPED_TEST(PipeExecTest, SinkErrorAfterBlocked) {
  std::vector<Trace> traces;

  ScriptedSource source("Source",
                        {{OutputStep(OpOutput::SourcePipeHasMore(/*batch=*/B(1)))}},
                        &traces, this->auto_resume_state_);
  ScriptedPipe pipe(
      "Pipe", {{OutputStep(OpOutput::PipeEven(/*batch=*/B(10)), ExpectInput(B(1)))}},
      /*drain_steps=*/{}, &traces, /*implicit_source=*/nullptr, this->auto_resume_state_);
  ScriptedSink sink("Sink",
                    {{BlockedStep(ExpectInput(B(10))),
                      ErrorStep(Status::UnknownError("42"), ExpectInput(std::nullopt))}},
                    &traces, this->auto_resume_state_);

  Pipeline pipeline("P", {PipelineChannel{&source, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, /*dop=*/1);
  auto group = TypeParam::MakeTaskGroup(exec, 0);

  auto st = this->RunToDone(group, exec, 0);
  ASSERT_FALSE(st.ok());
  ASSERT_TRUE(st.IsUnknownError());
  ASSERT_EQ(st.message(), "42");

  auto status_r2 = group.Task()(this->task_ctx_, 0);
  ASSERT_TRUE(status_r2.ok());
  ASSERT_TRUE(status_r2->IsCancelled());
}

}  // namespace bp::test
