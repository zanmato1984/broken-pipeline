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

/// @file sequential_coro_scheduler.h
///
/// @brief Single-threaded coroutine scheduler.
///
/// Runs task instances one at a time as C++20 coroutines, without creating threads.

#include "detail/single_thread_awaiter.h"
#include "detail/single_thread_resumer.h"
#include "traits.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

namespace bp::schedule::detail {
class SequentialCoroHandle;
}  // namespace bp::schedule::detail

namespace bp::schedule {

/// @brief Single-threaded scheduler using coroutine suspension.
///
/// Every task group scheduled by any `SequentialCoroScheduler` joins one process-wide
/// engine with a single ready queue. The engine has no threads of its own: a thread
/// blocked in `WaitTaskGroup()` drives it, resuming ready task instances of *every*
/// scheduled group (one thread at a time; other waiting threads sleep until their group
/// completes or take over driving). So at most one task instance runs at any moment,
/// and a scheduled group makes progress only while some thread waits on a group.
///
/// A task instance that returns `TaskStatus::Continue()` goes to the back of the ready
/// queue, so task instances interleave round-robin. A blocked task instance is resumed
/// when its resumer fires, from any thread.
///
/// The first task instance to fail (return an error or throw) cancels the group: task
/// instances still waiting on an awaiter are woken and, like every task instance not
/// yet finished, end with `TaskStatus::Cancelled()` instead of running again.
class SequentialCoroScheduler {
 public:
  SequentialCoroScheduler() = default;

  /// @brief Create a TaskContext configured with single-thread resumers/awaiters.
  TaskContext MakeTaskContext(const void* context = nullptr) const;

  /// @brief Handle returned by ScheduleTaskGroup for later waiting or inspection.
  struct TaskGroupHandle {
    std::shared_ptr<detail::SequentialCoroHandle> handle;
    std::shared_ptr<std::vector<TaskStatus>> statuses;
  };

  /// @brief Schedule all tasks in a TaskGroup and return a handle for completion.
  ///
  /// If `statuses` is non-null, per-task status traces are appended to it; it must
  /// outlive the group (wait for the group before destroying it).
  TaskGroupHandle ScheduleTaskGroup(const TaskGroup& group, TaskContext task_ctx,
                                    std::vector<TaskStatus>* statuses = nullptr) const;

  /// @brief Wait for a scheduled TaskGroup to finish and return its final status.
  ///
  /// Any number of threads may wait for a group, and waiting again returns the same
  /// result.
  Result<TaskStatus> WaitTaskGroup(TaskGroupHandle& handle) const;

  /// @brief Cancels a scheduled TaskGroup: steps already running finish, but no task
  /// instance runs another step (those waiting on an awaiter are woken for it), and the
  /// continuation does not run. Each task instance not yet done ends with
  /// `TaskStatus::Cancelled()`. So the group ends with the error of the first task to
  /// fail, if one does; else `Cancelled()` if a task instance did or the group has a
  /// continuation; else `Finished()`, every task instance having finished in the step it
  /// was running. Still wait for the group (`WaitTaskGroup`) before releasing what its
  /// tasks use. Thread-safe (the group stops once a thread drives the engine);
  /// cancelling a finished group has no effect.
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
                                     std::vector<TaskStatus>* statuses = nullptr);
};

}  // namespace bp::schedule
