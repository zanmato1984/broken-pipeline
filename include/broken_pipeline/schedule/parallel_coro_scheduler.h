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

#pragma once

/// @file parallel_coro_scheduler.h
///
/// @brief Coroutine-based scheduler backed by a worker thread pool.
///
/// The scheduler runs each task instance as a coroutine and cooperatively
/// schedules them on a fixed-size worker pool.

#include "detail/cancel_on_drop.h"
#include "detail/coro_awaiter.h"
#include "detail/coro_resumer.h"
#include "traits.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <utility>
#include <vector>

namespace bp::schedule::detail {
class GroupCancellation;
}  // namespace bp::schedule::detail

namespace bp::schedule {

/// @brief Coroutine scheduler that runs tasks cooperatively on a worker pool.
///
/// Each scheduled task group gets its own pool of `min(num_tasks, hardware threads)`
/// workers, which resume ready task coroutines until all of them are done.
/// `TaskStatus::Yield()` re-queues the task instance behind the other ready ones.
/// - The first task instance to fail (return an error or throw) cancels the group: task
///   instances still waiting on an awaiter are woken and, like every task instance not
///   yet finished, end with `TaskStatus::Cancelled()` instead of running again.
class ParallelCoroScheduler {
 public:
  ParallelCoroScheduler() = default;

  /// @brief Create a TaskContext configured with coroutine resumers/awaiters.
  TaskContext MakeTaskContext(const void* context = nullptr) const;

  /// @brief Handle returned by ScheduleTaskGroup for later waiting or inspection.
  struct TaskGroupHandle {
    TaskGroupHandle() = default;
    TaskGroupHandle(std::future<Result<TaskStatus>> group_future,
                    std::shared_ptr<std::vector<TaskStatus>> group_statuses,
                    std::shared_ptr<detail::GroupCancellation> group_cancellation)
        : future(std::move(group_future)),
          statuses(std::move(group_statuses)),
          cancellation(group_cancellation),
          cancel_on_drop(std::move(group_cancellation)) {}

    TaskGroupHandle(TaskGroupHandle&&) noexcept = default;
    /// Assigning over a handle that was not waited for cancels its group, then waits
    /// for the group's threads to exit, as destroying it does. (Member-wise, releasing
    /// `future` would wait first, for a group that may never end.)
    TaskGroupHandle& operator=(TaskGroupHandle&& other) noexcept {
      if (this != &other) {
        cancel_on_drop = std::move(other.cancel_on_drop);  // cancels first
        future = std::move(other.future);
        statuses = std::move(other.statuses);
        cancellation = std::move(other.cancellation);
      }
      return *this;
    }

    std::future<Result<TaskStatus>> future;
    std::shared_ptr<std::vector<TaskStatus>> statuses;
    /// Cancels the group, see `CancelTaskGroup`.
    std::shared_ptr<detail::GroupCancellation> cancellation;
    /// Destroying a handle that was not waited for cancels its group, then waits for
    /// the group's threads to exit (as `future`'s destructor does): it is the last
    /// member, so it is destroyed first.
    detail::CancelOnDrop cancel_on_drop;
  };

  /// @brief Schedule all tasks in a TaskGroup and return a handle for completion.
  ///
  /// If `statuses` is non-null, per-task status traces are appended to it; it must
  /// outlive the group (wait for the group before destroying it).
  TaskGroupHandle ScheduleTaskGroup(const TaskGroup& group, TaskContext task_ctx,
                                    std::vector<TaskStatus>* statuses = nullptr) const;

  /// @brief Wait for a scheduled TaskGroup to finish and return its final status.
  ///
  /// A group is waited for once, by one thread: waiting again returns an error.
  Result<TaskStatus> WaitTaskGroup(TaskGroupHandle& handle) const;

  /// @brief Cancels a scheduled TaskGroup: steps already running finish, but no task
  /// instance runs another step (those waiting on an awaiter are woken for it), and the
  /// continuation does not run. Each task instance not yet done ends with
  /// `TaskStatus::Cancelled()`. So the group ends with the error of the first task to
  /// fail, if one does; else `Cancelled()` if a task instance did or the group has a
  /// continuation; else `Finished()`, every task instance having finished in the step it
  /// was running. Still wait for the group (`WaitTaskGroup`) before releasing what its
  /// tasks use. Thread-safe; cancelling a finished group has no effect.
  void CancelTaskGroup(const TaskGroupHandle& handle) const;

  /// @brief Calls `hook(sequence)` once, as soon as a task instance of the group fails
  /// (returns an error or throws): on the thread that runs that task instance, before
  /// the group is cancelled, or at once on this thread if one failed already. Never
  /// called if none fails (an error from the group's continuation is reported only by
  /// `WaitTaskGroup`). `hook` must be quick and must not wait for a group. It should not
  /// throw either: an exception it throws on the task instance's thread is dropped (the
  /// group still reports the task's error and is cancelled). Thread-safe.
  ///
  /// `sequence` orders the failure in time among the task failures of every group in
  /// the process: a smaller number was taken earlier. It is taken when the failure
  /// happens, so a hook registered after the group failed gets the failure's number,
  /// not one of its own. `RunPipeline` uses it to report the failure that happened
  /// first, rather than the group that ended first or was watched first.
  void OnFirstFailure(const TaskGroupHandle& handle,
                      std::function<void(std::uint64_t)> hook) const;

  /// @brief Convenience helper to schedule a TaskGroup and wait for completion.
  Result<TaskStatus> ScheduleAndWait(const TaskGroup& group,
                                     const void* context = nullptr,
                                     std::vector<TaskStatus>* statuses = nullptr) const;
};

}  // namespace bp::schedule
