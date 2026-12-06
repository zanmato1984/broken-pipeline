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

/// @file task_group_runtime.h
///
/// @brief Bookkeeping shared by every scheduler in `bp::schedule`: group-wide
/// cancellation, exception-safe task invocation, and result aggregation.

#include "../traits.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace bp::schedule::detail {

/// @brief Takes the next number of a process-wide sequence that orders task failures
/// in time: of two numbers, the smaller was taken first. `GroupCancellation::Fail`
/// takes one as a group records its first failure; `RunPipeline` takes one as it sees a
/// group end other than `Finished`. Thread-safe.
std::uint64_t NextFailureSequence() noexcept;

/// @brief Cancellation shared by the task instances of one scheduled task group.
///
/// When a task instance fails, its scheduler cancels the group: no task instance is
/// invoked again (each reports `TaskStatus::Cancelled()`), and task instances waiting
/// on an awaiter are woken so that they observe it. Without the wake-up, a sibling
/// blocked on a resumer that only the failed task would have resumed waits forever.
class GroupCancellation {
 public:
  explicit GroupCancellation(std::size_t num_tasks) : interrupts_(num_tasks) {}

  bool IsCancelled() const { return cancelled_.load(std::memory_order_acquire); }

  /// @brief Records how to wake task `task_id`, which is about to wait on an awaiter.
  ///
  /// Returns false, and records nothing, if the group is already cancelled: the caller
  /// must then not wait. Registration and cancellation are serialized, so a task
  /// instance is either woken by its awaiter, or by `Cancel()`, or never waits.
  bool Park(TaskId task_id, std::function<void()> interrupt) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (IsCancelled()) {
      return false;
    }
    interrupts_[task_id] = std::move(interrupt);
    return true;
  }

  /// @brief Forgets the wake-up of task `task_id` once its wait is over.
  void Unpark(TaskId task_id) {
    std::function<void()> interrupt;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      interrupt = std::exchange(interrupts_[task_id], nullptr);
    }
  }

  /// @brief Records that task `task_id` failed, then cancels the group. The first task
  /// to fail is the one whose error the group reports (see `FinishTaskGroup`); its
  /// failure takes a number of `NextFailureSequence()` and runs the hooks of
  /// `OnFirstFailure()` with it first.
  ///
  /// It is called on a scheduler's thread, after the task's error was recorded (in a
  /// coroutine scheduler, from a `noexcept` `unhandled_exception()`): there is nobody
  /// to report a hook's exception to, and letting it escape would skip the rest of the
  /// hooks and `Cancel()`, leaving siblings blocked on an awaiter forever. So an
  /// exception a hook throws here is dropped, and every hook and `Cancel()` still run.
  void Fail(TaskId task_id) {
    TaskId none = kNoTask;
    if (first_failure_.compare_exchange_strong(none, task_id,
                                               std::memory_order_acq_rel)) {
      const auto sequence = NextFailureSequence();
      std::vector<std::function<void(std::uint64_t)>> hooks;
      {
        std::lock_guard<std::mutex> lock(mutex_);
        failed_ = true;
        failure_sequence_ = sequence;
        hooks.swap(failure_hooks_);
      }
      for (auto& hook : hooks) {
        try {
          hook(sequence);
        } catch (...) {
          // Dropped, see above: the group reports the task's error.
        }
      }
    }
    Cancel();
  }

  /// @brief Runs `hook(sequence)` once, when a task of the group first fails: on the
  /// thread that records the failure, before the group is cancelled, or at once on this
  /// thread if a task failed already. Either way `sequence` is the number the failure
  /// took when it was recorded, so a hook registered late still orders it by when it
  /// happened. Never runs if no task fails. An exception `hook` throws on the failing
  /// task's thread is dropped (see `Fail`); one it throws when run at once propagates
  /// to the caller.
  void OnFirstFailure(std::function<void(std::uint64_t)> hook) {
    std::uint64_t sequence = 0;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!failed_) {
        failure_hooks_.push_back(std::move(hook));
        return;
      }
      sequence = failure_sequence_;
    }
    hook(sequence);
  }

  /// @brief The task that failed first, if any.
  std::optional<TaskId> FirstFailure() const {
    const auto task_id = first_failure_.load(std::memory_order_acquire);
    return task_id == kNoTask ? std::nullopt : std::optional<TaskId>(task_id);
  }

  /// @brief Cancels the group and wakes every waiting task instance.
  void Cancel() {
    std::vector<std::function<void()>> interrupts;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      cancelled_.store(true, std::memory_order_release);
      for (auto& interrupt : interrupts_) {
        if (interrupt) {
          interrupts.push_back(std::exchange(interrupt, nullptr));
        }
      }
    }
    for (auto& interrupt : interrupts) {
      interrupt();
    }
  }

 private:
  static constexpr TaskId kNoTask = static_cast<TaskId>(-1);

  std::mutex mutex_;
  std::atomic_bool cancelled_{false};
  std::atomic<TaskId> first_failure_{kNoTask};
  std::vector<std::function<void()>> interrupts_;
  /// Set, under `mutex_`, once the first failure's hooks were taken.
  bool failed_ = false;
  /// The first failure's number of `NextFailureSequence()`, once `failed_`.
  std::uint64_t failure_sequence_ = 0;
  std::vector<std::function<void(std::uint64_t)>> failure_hooks_;
};

/// @brief Runs one step of `task`, reporting a thrown exception as an error.
inline Result<TaskStatus> InvokeTask(const Task& task, const TaskContext& task_ctx,
                                     TaskId task_id) {
  try {
    return task(task_ctx, task_id);
  } catch (const std::exception& e) {
    return Status::UnknownError("task '", task.Name(), "' threw: ", e.what());
  } catch (...) {
    return Status::UnknownError("task '", task.Name(), "' threw a non-std exception");
  }
}

/// @brief Runs `cont`, reporting a thrown exception as an error.
inline Result<TaskStatus> InvokeContinuation(const Continuation& cont,
                                             const TaskContext& task_ctx) {
  try {
    return cont(task_ctx);
  } catch (const std::exception& e) {
    return Status::UnknownError("continuation '", cont.Name(), "' threw: ", e.what());
  } catch (...) {
    return Status::UnknownError("continuation '", cont.Name(),
                                "' threw a non-std exception");
  }
}

/// @brief Computes the result of a task group once every task instance is done.
///
/// The result is the error of the first task to fail (`cancellation.FirstFailure()`:
/// steps that were already running when the group was cancelled may fail too, often
/// because of that first failure), else the first error in task-id order, else
/// `Cancelled()` if any task instance was cancelled. Else, if the group has a
/// continuation, `Cancelled()` if the group was cancelled (the continuation is then not
/// run, like any step after the cancel), else the continuation's result. Else
/// `Finished()`: every task instance finished, if need be in the step it was running
/// when the group was cancelled. Per-task status logs are appended to `statuses` (if
/// non-null) in task-id order.
inline Result<TaskStatus> FinishTaskGroup(
    const std::vector<Result<TaskStatus>>& results,
    const std::optional<Continuation>& cont, const TaskContext& task_ctx,
    const std::vector<std::shared_ptr<std::vector<TaskStatus>>>& task_statuses,
    std::vector<TaskStatus>* statuses, const GroupCancellation& cancellation) {
  if (statuses != nullptr) {
    for (const auto& per_task : task_statuses) {
      if (per_task != nullptr) {
        statuses->insert(statuses->end(), per_task->begin(), per_task->end());
      }
    }
  }

  const auto first_failure = cancellation.FirstFailure();
  if (first_failure.has_value() && *first_failure < results.size() &&
      !results[*first_failure].ok()) {
    return results[*first_failure].status();
  }
  bool any_cancelled = false;
  for (const auto& result : results) {
    if (!result.ok()) {
      return result.status();
    }
    any_cancelled = any_cancelled || result->IsCancelled();
  }
  if (any_cancelled) {
    return TaskStatus::Cancelled();
  }
  if (cont.has_value()) {
    if (cancellation.IsCancelled()) {
      return TaskStatus::Cancelled();
    }
    return InvokeContinuation(*cont, task_ctx);
  }
  return TaskStatus::Finished();
}

}  // namespace bp::schedule::detail
