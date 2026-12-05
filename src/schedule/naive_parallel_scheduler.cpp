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

#include <broken_pipeline/schedule/naive_parallel_scheduler.h>

#include <broken_pipeline/schedule/detail/task_group_runtime.h>

#include <future>
#include <utility>

namespace bp::schedule {

TaskContext NaiveParallelScheduler::MakeTaskContext(const void* context) const {
  TaskContext task_ctx;
  task_ctx.context = context;
  task_ctx.resumer_factory = []() -> Result<std::shared_ptr<Resumer>> {
    return std::make_shared<detail::CallbackResumer>();
  };
  task_ctx.awaiter_factory = [](std::vector<std::shared_ptr<Resumer>> resumers)
      -> Result<std::shared_ptr<Awaiter>> {
    ARROW_ASSIGN_OR_RAISE(auto awaiter,
                          detail::ConditionalAwaiter::MakeConditionalAwaiter(
                              /*num_readies=*/1, std::move(resumers)));
    return std::static_pointer_cast<Awaiter>(std::move(awaiter));
  };
  return task_ctx;
}

namespace {

/// Runs task instance `task_id` to completion on the calling thread.
Result<TaskStatus> RunTask(const Task& task, const TaskContext& task_ctx, TaskId task_id,
                           std::vector<TaskStatus>* status_log,
                           detail::GroupCancellation& cancellation) {
  Result<TaskStatus> result = TaskStatus::Continue();
  while (true) {
    if (result->IsBlocked()) {
      auto awaiter =
          std::dynamic_pointer_cast<detail::ConditionalAwaiter>(result->GetAwaiter());
      if (awaiter == nullptr) {
        cancellation.Fail(task_id);
        return Status::Invalid(
            "NaiveParallelScheduler expects awaiter type detail::ConditionalAwaiter");
      }
      if (cancellation.Park(task_id, [awaiter]() { awaiter->Interrupt(); })) {
        awaiter->Wait();
        cancellation.Unpark(task_id);
      }
    }
    if (cancellation.IsCancelled()) {
      return TaskStatus::Cancelled();
    }

    result = detail::InvokeTask(task, task_ctx, task_id);
    if (!result.ok()) {
      cancellation.Fail(task_id);
      return result;
    }
    if (status_log != nullptr) {
      status_log->push_back(*result);
    }
    if (result->IsFinished() || result->IsCancelled()) {
      return result;
    }
  }
}

}  // namespace

NaiveParallelScheduler::TaskGroupHandle NaiveParallelScheduler::ScheduleTaskGroup(
    const TaskGroup& group, TaskContext task_ctx,
    std::vector<TaskStatus>* statuses) const {
  auto statuses_shared =
      statuses != nullptr
          ? std::shared_ptr<std::vector<TaskStatus>>(statuses, [](auto*) {})
          : std::make_shared<std::vector<TaskStatus>>();

  const auto num_tasks = group.NumTasks();
  auto cancellation = std::make_shared<detail::GroupCancellation>(num_tasks);
  std::vector<std::shared_ptr<std::vector<TaskStatus>>> task_statuses;
  // Shared with the group's thread, so that this frame owns the futures until it has
  // started that thread (see below).
  auto tasks = std::make_shared<std::vector<std::future<Result<TaskStatus>>>>();
  task_statuses.reserve(num_tasks);
  tasks->reserve(num_tasks);
  std::future<Result<TaskStatus>> fut;
  try {
    for (TaskId task_id = 0; task_id < num_tasks; ++task_id) {
      // Statuses are recorded only on request: a long-running group would otherwise
      // keep every step's status (and awaiter) until it finishes.
      auto status_log =
          statuses != nullptr ? std::make_shared<std::vector<TaskStatus>>() : nullptr;
      task_statuses.push_back(status_log);
      tasks->push_back(std::async(
          std::launch::async,
          [task = group.Task(), task_ctx, task_id, status_log, cancellation]() {
            return RunTask(task, task_ctx, task_id, status_log.get(), *cancellation);
          }));
    }

    fut = std::async(
        std::launch::async,
        [tasks, cont = group.Continuation(), task_ctx, statuses = statuses_shared,
         task_statuses = std::move(task_statuses),
         cancellation]() mutable -> Result<TaskStatus> {
          std::vector<Result<TaskStatus>> results;
          results.reserve(tasks->size());
          for (auto& task : *tasks) {
            results.push_back(task.get());
          }
          return detail::FinishTaskGroup(results, cont, task_ctx, task_statuses,
                                         statuses.get(), cancellation->FirstFailure());
        });
  } catch (...) {
    // A thread could not start (or a copy threw) partway: the futures created so far
    // wait for their task instances when `tasks` is released, as this throws. Cancel
    // the group first, so that those instances end instead of running on, or staying
    // blocked, forever.
    cancellation->Cancel();
    throw;
  }

  return TaskGroupHandle(std::move(fut), std::move(statuses_shared),
                         std::move(cancellation));
}

Result<TaskStatus> NaiveParallelScheduler::WaitTaskGroup(TaskGroupHandle& handle) const {
  if (!handle.future.valid()) {
    return Status::Invalid(
        "NaiveParallelScheduler: the task group was waited for already");
  }
  return handle.future.get();
}

void NaiveParallelScheduler::CancelTaskGroup(const TaskGroupHandle& handle) const {
  if (handle.cancellation != nullptr) {
    handle.cancellation->Cancel();
  }
}

void NaiveParallelScheduler::OnFirstFailure(
    const TaskGroupHandle& handle, std::function<void(std::uint64_t)> hook) const {
  if (handle.cancellation != nullptr) {
    handle.cancellation->OnFirstFailure(std::move(hook));
  }
}

Result<TaskStatus> NaiveParallelScheduler::ScheduleAndWait(
    const TaskGroup& group, const void* context,
    std::vector<TaskStatus>* statuses) const {
  auto task_ctx = MakeTaskContext(context);
  auto handle = ScheduleTaskGroup(group, std::move(task_ctx), statuses);
  return WaitTaskGroup(handle);
}

}  // namespace bp::schedule
