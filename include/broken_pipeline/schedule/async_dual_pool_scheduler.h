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

/// @file async_dual_pool_scheduler.h
///
/// @brief Folly-based dual-pool scheduler for Broken Pipeline task groups.
///
/// This scheduler binds to Folly executors, routes CPU-bound work to a CPU pool,
/// IO-bound work to an IO pool, and integrates with
/// `detail::CallbackResumer`/`detail::FutureAwaiter` for blocked tasks.

#include "detail/callback_resumer.h"
#include "detail/cancel_on_drop.h"
#include "detail/future_awaiter.h"
#include "traits.h"

#include <folly/Executor.h>
#include <folly/futures/Future.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <vector>

namespace folly {
class CPUThreadPoolExecutor;
class IOThreadPoolExecutor;
}  // namespace folly

namespace bp::schedule::detail {
class GroupCancellation;
}  // namespace bp::schedule::detail

namespace bp::schedule {

/// @brief Production-oriented scheduler using separate CPU and IO pools.
///
/// Behavior overview:
/// - Uses `detail::CallbackResumer` and `detail::FutureAwaiter` to suspend and resume
/// blocked tasks.
/// - Routes tasks to the IO pool when `TaskHint::Type::IO` is set.
/// - Treats `TaskStatus::Yield()` as a handoff point to the IO pool for a single
///   step, then resumes normal scheduling.
/// - After `TaskStatus::Continue()`, up to 16 further steps run in place on the same
///   worker; then the task goes back through its executor's queue behind other work.
///   (A trip through the queue costs more than a typical step.)
/// - Aggregates per-task results and optionally invokes the TaskGroup continuation.
/// - The first task instance to fail (return an error or throw) cancels the group: task
///   instances still waiting on an awaiter are woken and, like every task instance not
///   yet finished, end with `TaskStatus::Cancelled()` instead of running again.
///
/// The scheduler can either own its executors (constructed with thread counts) or
/// attach to externally managed Folly executors.
///
/// A task (or continuation) must not wait for a task group of the same scheduler, with
/// `WaitTaskGroup`, `ScheduleAndWait` or `RunPipeline`: it would hold a worker that the
/// group may need, and once every worker waits, nothing runs the groups. Such a wait
/// does not block: it returns `Status::Invalid`, and `RunPipeline` returns that before
/// it starts anything (see `IsWorkerThread`). Have the task return `Blocked` on a
/// resumer that the other group resumes instead.
class AsyncDualPoolScheduler {
 public:
  /// @brief Construct and own CPU/IO thread pools.
  explicit AsyncDualPoolScheduler(std::size_t cpu_threads = 1,
                                  std::size_t io_threads = 1);

  /// @brief Bind to externally managed Folly executors.
  AsyncDualPoolScheduler(folly::Executor* cpu_executor, folly::Executor* io_executor);

  ~AsyncDualPoolScheduler();

  AsyncDualPoolScheduler(const AsyncDualPoolScheduler&) = delete;
  AsyncDualPoolScheduler& operator=(const AsyncDualPoolScheduler&) = delete;
  /// Moving is safe while task groups run: they hold the executors, not the scheduler.
  /// A moved-from scheduler must not schedule anything. Destroying a scheduler that owns
  /// its pools joins them, so do it only after every task group it scheduled has
  /// finished.
  AsyncDualPoolScheduler(AsyncDualPoolScheduler&&) noexcept;
  AsyncDualPoolScheduler& operator=(AsyncDualPoolScheduler&&) noexcept;

  /// @brief Create a TaskContext configured with future-based resumers/awaiters.
  TaskContext MakeTaskContext(const void* context = nullptr) const;

  /// @brief Handle returned by ScheduleTaskGroup for later waiting or inspection.
  ///
  /// - `future` resolves to the TaskGroup's final status.
  /// - `statuses` points to an optional, accumulated per-task status trace.
  struct TaskGroupHandle {
    folly::SemiFuture<Result<TaskStatus>> future;
    std::shared_ptr<std::vector<TaskStatus>> statuses;
    /// Cancels the group, see `CancelTaskGroup`.
    std::shared_ptr<detail::GroupCancellation> cancellation;
    /// Destroying a handle that was not waited for cancels its group, which ends on
    /// the executors; the destructor does not wait for it.
    detail::CancelOnDrop cancel_on_drop;
  };

  /// @brief Schedule all tasks in a TaskGroup and return a handle for completion.
  ///
  /// If `statuses` is non-null, per-task status traces are appended to it; it must
  /// outlive the group (wait for the group before destroying it).
  TaskGroupHandle ScheduleTaskGroup(const TaskGroup& group, TaskContext task_ctx,
                                    std::vector<TaskStatus>* statuses = nullptr);

  /// @brief Wait for a scheduled TaskGroup to finish and return its final status.
  ///
  /// A group is waited for once, by one thread: waiting again returns an error.
  /// Waiting on a worker thread of this scheduler (`IsWorkerThread()`) returns
  /// `Status::Invalid` instead of blocking, and leaves the group running: the handle
  /// can still be waited for elsewhere, and destroying it cancels the group.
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
  ///
  /// On a worker thread of this scheduler (`IsWorkerThread()`), it schedules nothing and
  /// returns `Status::Invalid`.
  Result<TaskStatus> ScheduleAndWait(const TaskGroup& group,
                                     const void* context = nullptr,
                                     std::vector<TaskStatus>* statuses = nullptr);

  /// @brief Whether the calling thread is running a task step or a continuation of a
  /// group on this scheduler's executors (scheduled by this scheduler, or by another
  /// one on the same executors).
  ///
  /// Waiting for a group of this scheduler there could deadlock, so `WaitTaskGroup`,
  /// `ScheduleAndWait` and `RunPipeline` refuse to. Other work that a host runs on the
  /// same executors is not detected.
  bool IsWorkerThread() const;

 private:
  struct TaskState;
  using TaskFuture = folly::Future<Result<TaskStatus>>;

  TaskFuture MakeTaskFuture(std::shared_ptr<TaskState> state) const;

  std::unique_ptr<folly::CPUThreadPoolExecutor> owned_cpu_executor_;
  std::unique_ptr<folly::IOThreadPoolExecutor> owned_io_executor_;

  folly::Executor* cpu_executor_;
  folly::Executor* io_executor_;
};

}  // namespace bp::schedule
