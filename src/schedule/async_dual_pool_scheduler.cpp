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

#include <broken_pipeline/schedule/async_dual_pool_scheduler.h>

#include <broken_pipeline/schedule/detail/task_group_runtime.h>

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/IOThreadPoolExecutor.h>

#include <exception>
#include <utility>

namespace bp::schedule {

namespace {

/// How many consecutive steps a task may run in place, without a trip through an
/// executor's queue, while each returns `Continue`. A trip per step costs more than a
/// typical step; a small budget keeps that cost off most steps and still bounds how
/// long a task holds a worker before others get a turn.
constexpr int kInlineContinueBudget = 16;

/// The executor on which the calling thread runs a step or a continuation of an
/// `AsyncDualPoolScheduler` group at the moment, if any.
thread_local const folly::Executor* running_on = nullptr;

/// Marks the calling thread as running group work on `executor` while in scope.
class RunningOn {
 public:
  explicit RunningOn(const folly::Executor* executor)
      : previous_(std::exchange(running_on, executor)) {}
  ~RunningOn() { running_on = previous_; }

  RunningOn(const RunningOn&) = delete;
  RunningOn& operator=(const RunningOn&) = delete;

 private:
  const folly::Executor* previous_;
};

}  // namespace

struct AsyncDualPoolScheduler::TaskState {
  Task task;
  TaskContext task_ctx;
  TaskId task_id;
  std::shared_ptr<std::vector<TaskStatus>> status_log;
  std::shared_ptr<detail::GroupCancellation> cancellation;

  Result<TaskStatus> result = TaskStatus::Continue();

  TaskState(const Task& task_, TaskContext task_ctx_, TaskId task_id_,
            std::shared_ptr<std::vector<TaskStatus>> status_log_,
            std::shared_ptr<detail::GroupCancellation> cancellation_)
      : task(task_),
        task_ctx(std::move(task_ctx_)),
        task_id(task_id_),
        status_log(std::move(status_log_)),
        cancellation(std::move(cancellation_)) {}

  /// Runs one step of the task, unless the group was cancelled meanwhile.
  void Step() {
    if (cancellation->IsCancelled()) {
      result = TaskStatus::Cancelled();
      return;
    }
    result = detail::InvokeTask(task, task_ctx, task_id);
    if (!result.ok()) {
      cancellation->Fail(task_id);
      return;
    }
    if (status_log != nullptr) {
      status_log->push_back(*result);
    }
  }

  /// Runs up to `budget` steps in place, on a worker of `executor`, while each returns
  /// `Continue`.
  void Steps(int budget, const folly::Executor* executor) {
    RunningOn running(executor);
    for (int step = 0; step < budget; ++step) {
      Step();
      if (!result.ok() || !result->IsContinue()) {
        return;
      }
    }
  }
};

AsyncDualPoolScheduler::~AsyncDualPoolScheduler() = default;
// A moved-from scheduler holds no executors (rather than pointers to executors that it
// no longer owns).
AsyncDualPoolScheduler::AsyncDualPoolScheduler(AsyncDualPoolScheduler&& other) noexcept
    : owned_cpu_executor_(std::move(other.owned_cpu_executor_)),
      owned_io_executor_(std::move(other.owned_io_executor_)),
      cpu_executor_(std::exchange(other.cpu_executor_, nullptr)),
      io_executor_(std::exchange(other.io_executor_, nullptr)) {}

AsyncDualPoolScheduler& AsyncDualPoolScheduler::operator=(
    AsyncDualPoolScheduler&& other) noexcept {
  if (this != &other) {
    owned_cpu_executor_ = std::move(other.owned_cpu_executor_);
    owned_io_executor_ = std::move(other.owned_io_executor_);
    cpu_executor_ = std::exchange(other.cpu_executor_, nullptr);
    io_executor_ = std::exchange(other.io_executor_, nullptr);
  }
  return *this;
}

AsyncDualPoolScheduler::AsyncDualPoolScheduler(std::size_t cpu_threads,
                                               std::size_t io_threads)
    : owned_cpu_executor_(std::make_unique<folly::CPUThreadPoolExecutor>(cpu_threads)),
      owned_io_executor_(std::make_unique<folly::IOThreadPoolExecutor>(io_threads)),
      cpu_executor_(owned_cpu_executor_.get()),
      io_executor_(owned_io_executor_.get()) {}

AsyncDualPoolScheduler::AsyncDualPoolScheduler(folly::Executor* cpu_executor,
                                               folly::Executor* io_executor)
    : cpu_executor_(cpu_executor), io_executor_(io_executor) {}

TaskContext AsyncDualPoolScheduler::MakeTaskContext(const void* context) const {
  TaskContext task_ctx;
  task_ctx.context = context;
  task_ctx.resumer_factory = []() -> Result<std::shared_ptr<Resumer>> {
    return std::make_shared<detail::CallbackResumer>();
  };
  task_ctx.awaiter_factory = [](std::vector<std::shared_ptr<Resumer>> resumers)
      -> Result<std::shared_ptr<Awaiter>> {
    ARROW_ASSIGN_OR_RAISE(auto awaiter, detail::FutureAwaiter::MakeFutureAwaiter(
                                            /*num_readies=*/1, std::move(resumers)));
    return std::static_pointer_cast<Awaiter>(std::move(awaiter));
  };
  return task_ctx;
}

AsyncDualPoolScheduler::TaskFuture AsyncDualPoolScheduler::MakeTaskFuture(
    std::shared_ptr<TaskState> state) const {
  auto pred = [state]() {
    return state->result.ok() && !state->result->IsFinished() &&
           !state->result->IsCancelled();
  };

  // Executors by value, not `this`: the scheduler may be moved while tasks run.
  auto thunk = [cpu_executor = cpu_executor_, io_executor = io_executor_,
                state]() -> folly::Future<folly::Unit> {
    if (state->result->IsBlocked()) {
      auto awaiter =
          std::dynamic_pointer_cast<detail::FutureAwaiter>(state->result->GetAwaiter());
      if (awaiter == nullptr) {
        state->cancellation->Fail(state->task_id);
        state->result = Status::Invalid(
            "AsyncDualPoolScheduler expects awaiter type detail::FutureAwaiter");
        return folly::makeFuture();
      }
      if (!state->cancellation->Park(state->task_id,
                                     [awaiter]() { awaiter->Interrupt(); })) {
        state->result = TaskStatus::Cancelled();
        return folly::makeFuture();
      }
      return std::move(awaiter->GetFuture())
          .via(cpu_executor)
          .thenTry([state](folly::Try<folly::Unit>&&) {
            state->cancellation->Unpark(state->task_id);
            state->result = TaskStatus::Continue();
          });
    }

    // Yielded tasks continue on the IO pool, others according to their hint. The step
    // after a yield runs alone, so that the one after it returns to the hinted pool.
    const bool yielded = state->result->IsYield();
    folly::Executor* executor = yielded || state->task.Hint().type == TaskHint::Type::IO
                                    ? io_executor
                                    : cpu_executor;
    const int budget = yielded ? 1 : kInlineContinueBudget;
    return folly::via(executor).thenValue(
        [state, budget, executor](auto&&) { state->Steps(budget, executor); });
  };

  return folly::via(cpu_executor_).thenValue([pred, thunk, state](auto&&) {
    return folly::whileDo(pred, thunk).thenValue([state](auto&&) {
      return std::move(state->result);
    });
  });
}

AsyncDualPoolScheduler::TaskGroupHandle AsyncDualPoolScheduler::ScheduleTaskGroup(
    const TaskGroup& group, TaskContext task_ctx, std::vector<TaskStatus>* statuses) {
  auto statuses_shared =
      statuses != nullptr
          ? std::shared_ptr<std::vector<TaskStatus>>(statuses, [](auto*) {})
          : std::make_shared<std::vector<TaskStatus>>();

  const auto num_tasks = group.NumTasks();
  auto cancellation = std::make_shared<detail::GroupCancellation>(num_tasks);
  std::vector<std::shared_ptr<std::vector<TaskStatus>>> task_statuses;
  std::vector<TaskFuture> task_futures;
  task_statuses.reserve(num_tasks);
  task_futures.reserve(num_tasks);
  for (TaskId task_id = 0; task_id < num_tasks; ++task_id) {
    // Statuses are recorded only on request: a long-running group would otherwise keep
    // every step's status (and awaiter) until it finishes.
    auto status_log =
        statuses != nullptr ? std::make_shared<std::vector<TaskStatus>>() : nullptr;
    task_statuses.push_back(status_log);
    task_futures.push_back(MakeTaskFuture(std::make_shared<TaskState>(
        group.Task(), task_ctx, task_id, std::move(status_log), cancellation)));
  }

  auto group_future =
      folly::collectAll(std::move(task_futures))
          .via(cpu_executor_)
          .thenValue([cpu_executor = cpu_executor_, cont = group.Continuation(), task_ctx,
                      statuses = statuses_shared,
                      task_statuses = std::move(task_statuses),
                      cancellation](std::vector<folly::Try<Result<TaskStatus>>>&& tries)
                         -> Result<TaskStatus> {
            RunningOn running(cpu_executor);  // the continuation may run here
            std::vector<Result<TaskStatus>> results;
            results.reserve(tries.size());
            for (auto& t : tries) {
              if (t.hasValue()) {
                results.push_back(std::move(t).value());
              } else {
                results.push_back(Status::UnknownError(
                    "AsyncDualPoolScheduler: ", t.exception().what().toStdString()));
              }
            }
            return detail::FinishTaskGroup(results, cont, task_ctx, task_statuses,
                                           statuses.get(), cancellation->FirstFailure());
          })
          .semi();

  return TaskGroupHandle{std::move(group_future), std::move(statuses_shared),
                         cancellation, detail::CancelOnDrop(cancellation)};
}

bool AsyncDualPoolScheduler::IsWorkerThread() const {
  return running_on != nullptr &&
         (running_on == cpu_executor_ || running_on == io_executor_);
}

namespace {

Status WaitFromWorkerThread() {
  return Status::Invalid(
      "AsyncDualPoolScheduler: refused to wait for a task group on a worker thread of "
      "the scheduler (in one of its tasks): the group may need that worker, so the "
      "wait could deadlock");
}

}  // namespace

Result<TaskStatus> AsyncDualPoolScheduler::WaitTaskGroup(TaskGroupHandle& handle) const {
  if (IsWorkerThread()) {
    return WaitFromWorkerThread();
  }
  if (!handle.future.valid()) {
    return Status::Invalid(
        "AsyncDualPoolScheduler: the task group was waited for already");
  }
  try {
    return std::move(handle.future).get();
  } catch (const std::exception& e) {
    return Status::UnknownError("AsyncDualPoolScheduler: ", e.what());
  }
}

void AsyncDualPoolScheduler::CancelTaskGroup(const TaskGroupHandle& handle) const {
  if (handle.cancellation != nullptr) {
    handle.cancellation->Cancel();
  }
}

void AsyncDualPoolScheduler::OnFirstFailure(
    const TaskGroupHandle& handle, std::function<void(std::uint64_t)> hook) const {
  if (handle.cancellation != nullptr) {
    handle.cancellation->OnFirstFailure(std::move(hook));
  }
}

Result<TaskStatus> AsyncDualPoolScheduler::ScheduleAndWait(
    const TaskGroup& group, const void* context, std::vector<TaskStatus>* statuses) {
  if (IsWorkerThread()) {
    return WaitFromWorkerThread();  // before the group starts
  }
  auto task_ctx = MakeTaskContext(context);
  auto handle = ScheduleTaskGroup(group, std::move(task_ctx), statuses);
  return WaitTaskGroup(handle);
}

}  // namespace bp::schedule
