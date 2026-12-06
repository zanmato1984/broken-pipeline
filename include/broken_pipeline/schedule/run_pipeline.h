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

/// @file run_pipeline.h
///
/// @brief Runs every task group of a compiled pipeline on a `bp::schedule` scheduler.

#include "detail/task_group_runtime.h"
#include "traits.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

namespace bp::schedule {

namespace detail {
template <typename Scheduler>
class PipelineRun;
}  // namespace detail

/// @brief Stops a `RunPipeline` from another thread, such as for a query abort.
///
/// It ends the run `TaskStatus::Cancelled()`. To stop early because the result is
/// complete (a `LIMIT`), use the early-termination convention in docs/design.md
/// instead, which ends the run `Finished()`.
///
/// Copies share one token, and any number of runs may use it at once (for example the
/// pipelines on both sides of a join, each run on its own thread): cancelling it stops
/// all of them. Once cancelled, a token stays cancelled: a run started with it returns
/// `TaskStatus::Cancelled()` at once.
class CancellationToken {
 public:
  CancellationToken() : state_(std::make_shared<State>()) {}

  /// @brief Cancels every run using this token: the group each one waits for is
  /// cancelled, and each returns `Cancelled()` (or an error a group reported first)
  /// once its backends still running are cancelled and waited for. Thread-safe; it
  /// may be called from inside a task of the run.
  void Cancel() const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    state_->cancelled = true;
    for (auto& [run, current] : state_->runs) {
      if (current) {
        current();
      }
    }
  }

  bool IsCancelled() const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    return state_->cancelled;
  }

 private:
  struct State {
    std::mutex mutex;
    bool cancelled = false;
    std::uint64_t next_run = 0;
    /// Per run using the token: what cancels the group it waits for at the moment.
    std::map<std::uint64_t, std::function<void()>> runs;
  };

  /// Registers a run; returns its id.
  std::uint64_t Register() const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    const auto run = state_->next_run++;
    state_->runs.emplace(run, nullptr);
    return run;
  }

  void Unregister(std::uint64_t run) const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    state_->runs.erase(run);
  }

  /// Makes `current` what `Cancel()` stops for `run`, running it at once if cancelled
  /// already. Holding the lock while calling `current` lets the run clear it before
  /// the group it refers to goes away.
  void SetCurrent(std::uint64_t run, std::function<void()> current) const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->cancelled && current) {
      current();
    }
    state_->runs[run] = std::move(current);
  }

  template <typename Scheduler>
  friend class detail::PipelineRun;

  std::shared_ptr<State> state_;
};

namespace detail {

/// @brief Calls an operator hook (`Frontend()`, `Backend()`, `Source()`, ...),
/// reporting a thrown exception as an error, as the schedulers do for tasks.
template <typename Fn>
auto CallHook(Fn&& fn) -> Result<decltype(fn())> {
  try {
    return fn();
  } catch (const std::exception& e) {
    return Status::UnknownError("RunPipeline: operator hook threw: ", e.what());
  } catch (...) {
    return Status::UnknownError("RunPipeline: operator hook threw a non-std exception");
  }
}

/// @brief Whether `Scheduler` reports task failures as they happen, numbered in time
/// (`OnFirstFailure`), as every scheduler of `bp::schedule` does.
template <typename Scheduler>
concept ReportsFirstFailure = requires(const Scheduler& scheduler,
                                       const typename Scheduler::TaskGroupHandle& handle,
                                       std::function<void(std::uint64_t)> hook) {
  scheduler.OnFirstFailure(handle, std::move(hook));
};

/// @brief Whether `Scheduler` can tell that the calling thread is one of its workers
/// (`IsWorkerThread`), where waiting for one of its groups could deadlock, as
/// `AsyncDualPoolScheduler` does.
template <typename Scheduler>
concept KnowsItsWorkerThreads = requires(const Scheduler& scheduler) {
  { scheduler.IsWorkerThread() } -> std::convertible_to<bool>;
};

/// @brief One run of `RunPipeline`: its backends, and what stops it.
///
/// Each backend is waited for by a thread of its own, so that a backend that fails
/// while another group runs (which may be blocked on the data the backend was to
/// deliver) cancels that group at once. Backends still running when the run ends are
/// cancelled and waited for.
///
/// The run reports the group that failed first, in time: the first whose task failed
/// (`OnFirstFailure`) or that ended other than `Finished`, whichever happened first. A
/// group that fails because of an earlier failure (the run cancelled it, or it lost
/// the data a failed group was to deliver) is not reported in its place, even when it
/// ends first.
///
/// "First" is by `NextFailureSequence()`: a task failure carries the number its group
/// took as it failed, and a group seen to end other than `Finished` takes one then. So
/// a failure is ordered by when it happened even when its hook is registered later
/// (a task may fail before `ScheduleTaskGroup` returns): a failure with a smaller
/// number replaces the one recorded so far.
template <typename Scheduler>
class PipelineRun {
 public:
  using Result = bp::schedule::Result<TaskStatus>;

  PipelineRun(Scheduler& scheduler, const TaskContext& task_ctx, CancellationToken cancel)
      : scheduler_(scheduler),
        task_ctx_(task_ctx),
        cancel_(std::move(cancel)),
        run_id_(cancel_.Register()) {}

  PipelineRun(const PipelineRun&) = delete;
  PipelineRun& operator=(const PipelineRun&) = delete;

  ~PipelineRun() {
    cancel_.Unregister(run_id_);
    for (auto& backend : backends_) {
      if (backend->watcher.joinable()) {
        scheduler_.CancelTaskGroup(backend->handle);
      }
    }
    for (auto& backend : backends_) {
      if (backend->watcher.joinable()) {
        backend->watcher.join();
      }
    }
  }

  std::size_t NumBackends() const { return backends_.size(); }

  /// @brief Starts a backend, and a thread that waits for it.
  Status StartBackend(const TaskGroup& group) {
    const GroupId id = next_group_++;
    backends_.push_back(
        std::make_unique<Backend>(id, scheduler_.ScheduleTaskGroup(group, task_ctx_)));
    Backend* watched = backends_.back().get();
    WatchFailure(watched->handle, id, /*backend=*/true);
    try {
      watched->watcher = std::thread([this, watched] {
        auto result = scheduler_.WaitTaskGroup(watched->handle);
        const bool finished = result.ok() && result->IsFinished();
        std::lock_guard<std::mutex> lock(mutex_);
        watched->result = std::move(result);
        if (!finished) {
          EndedLocked(watched->id, /*backend=*/true);
        }
      });
    } catch (const std::exception& e) {
      scheduler_.CancelTaskGroup(watched->handle);
      (void)scheduler_.WaitTaskGroup(watched->handle);
      backends_.pop_back();
      return Status::UnknownError("RunPipeline: could not start a thread: ", e.what());
    }
    return Status::OK();
  }

  /// @brief Runs `group` to its end. Returns what `RunPipeline` returns if the run
  /// stops there, else nullopt.
  std::optional<Result> Run(const TaskGroup& group) {
    const GroupId id = next_group_++;
    auto handle = scheduler_.ScheduleTaskGroup(group, task_ctx_);
    WatchFailure(handle, id, /*backend=*/false);
    auto result =
        WaitCancellable([this, &handle] { scheduler_.CancelTaskGroup(handle); },
                        [this, &handle] { return scheduler_.WaitTaskGroup(handle); });
    return Check(id, std::move(result));
  }

  /// @brief Waits, in start order, for the backends started at `first` or later.
  /// Returns what `RunPipeline` returns if the run stops, else nullopt.
  std::optional<Result> WaitBackendsFrom(std::size_t first) {
    while (backends_.size() > first) {
      Backend& backend = *backends_[first];
      auto result = WaitCancellable(
          [this, &backend] { scheduler_.CancelTaskGroup(backend.handle); },
          [this, &backend] { return Join(backend); });
      if (auto stop = Check(backend.id, std::move(result))) {
        return stop;
      }
      backends_.erase(backends_.begin() + static_cast<std::ptrdiff_t>(first));
    }
    return std::nullopt;
  }

 private:
  /// Identifies a group of the run: its backends, and the groups it waits for.
  using GroupId = std::uint64_t;

  struct Backend {
    Backend(GroupId group_id, typename Scheduler::TaskGroupHandle group_handle)
        : id(group_id), handle(std::move(group_handle)) {}

    const GroupId id;
    typename Scheduler::TaskGroupHandle handle;
    std::thread watcher;
    /// Set by the watcher once the backend is done.
    std::optional<Result> result;
  };

  /// A failed group, and the number of `NextFailureSequence()` its failure took.
  struct Failure {
    GroupId id;
    std::uint64_t sequence;
  };

  /// Records that group `id` failed, once a task of it fails (if the scheduler says).
  void WatchFailure(const typename Scheduler::TaskGroupHandle& handle, GroupId id,
                    bool backend) {
    if constexpr (ReportsFirstFailure<Scheduler>) {
      scheduler_.OnFirstFailure(handle, [this, id, backend](std::uint64_t sequence) {
        std::lock_guard<std::mutex> lock(mutex_);
        FailedLocked(id, backend, sequence);
      });
    }
  }

  /// Group `id` ended other than `Finished`, as the caller (holding `mutex_`) just saw.
  void EndedLocked(GroupId id, bool backend) {
    // Taken under `mutex_`: without `OnFirstFailure`, groups are ordered by when the
    // run saw them end.
    FailedLocked(id, backend, NextFailureSequence());
  }

  /// Group `id` failed (`sequence` says when) or ended other than `Finished`: it is
  /// the run's first failure unless one with a smaller number was recorded, and a
  /// backend cancels the group the run waits for.
  void FailedLocked(GroupId id, bool backend, std::uint64_t sequence) {
    if (!first_failure_.has_value() || sequence < first_failure_->sequence) {
      first_failure_ = Failure{id, sequence};
    }
    if (backend && current_) {
      current_();
    }
  }

  /// Waits for a backend's watcher; returns the backend's result.
  Result Join(Backend& backend) {
    if (backend.watcher.joinable()) {
      backend.watcher.join();
    }
    std::lock_guard<std::mutex> lock(mutex_);
    return *backend.result;
  }

  /// Waits with `wait`, while a failure or the token cancels with `cancel` (at once if
  /// either already happened).
  template <typename CancelFn, typename WaitFn>
  Result WaitCancellable(CancelFn cancel, WaitFn wait) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (first_failure_.has_value()) {
        cancel();
      }
      current_ = cancel;
    }
    cancel_.SetCurrent(run_id_, cancel);
    auto result = wait();
    cancel_.SetCurrent(run_id_, nullptr);
    std::lock_guard<std::mutex> lock(mutex_);
    current_ = nullptr;
    return result;
  }

  /// What `RunPipeline` returns if the run stops after group `id` ended with `result`.
  ///
  /// Group `id` has ended, so its failure, if any, is recorded: hooks run on the
  /// failing task's thread, or at once when registered after the failure. The groups
  /// waited for before it finished. So the first failure is group `id`'s or that of a
  /// backend not yet waited for, which (if a task of it failed) ends soon.
  std::optional<Result> Check(GroupId id, Result result) {
    bool failed = false;
    Backend* failed_first = nullptr;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!(result.ok() && result->IsFinished())) {
        EndedLocked(id, /*backend=*/false);
      }
      failed = first_failure_.has_value();
      if (failed && first_failure_->id != id) {
        // Only backends run alongside the group the run waits for.
        for (auto& backend : backends_) {
          if (backend->id == first_failure_->id) {
            failed_first = backend.get();
          }
        }
      }
    }
    if (failed_first != nullptr) {
      // A task of it failed, which cancelled it: it ends soon.
      return Join(*failed_first);
    }
    if (failed) {
      return result;
    }
    if (cancel_.IsCancelled()) {
      return Result(TaskStatus::Cancelled());
    }
    return std::nullopt;
  }

  Scheduler& scheduler_;
  const TaskContext& task_ctx_;
  CancellationToken cancel_;
  const std::uint64_t run_id_;
  GroupId next_group_ = 0;

  std::mutex mutex_;
  /// The group that failed (a task of it failed) or ended other than `Finished` first,
  /// by number: it may be replaced by one whose hook ran later but that failed before.
  std::optional<Failure> first_failure_;
  /// Cancels the group being waited for, if any.
  std::function<void()> current_;
  /// Started and not yet waited for, in start order.
  std::vector<std::unique_ptr<Backend>> backends_;
};

}  // namespace detail

/// @brief Runs every task group of `exec` on `scheduler`, in the order the protocol
/// prescribes:
///
/// 1. The sink's backend, if any, starts and runs alongside everything else.
/// 2. Each pipelinexe in turn: the backends of its sources start; their frontends run
///    one after another; the pipelinexe itself (`Pipelinexe::PipeExec()`) runs; then
///    the source backends are waited for.
/// 3. The sink's frontends run one after another.
/// 4. The sink's backend is waited for.
///
/// Returns `TaskStatus::Finished()` once every group has finished. Otherwise it stops
/// once a group fails or ends otherwise (for example `Cancelled()`), and returns the
/// result of the group that did so first, in time: the first whose task failed, or that
/// ended other than `Finished`. A group that fails because of an earlier failure is not
/// reported in its place, even if it ends first: say a pipelinexe fails while one of its
/// task instances is still in a long step, and meanwhile a backend fails because the
/// pipelinexe stopped feeding it. (With a scheduler other than those of `bp::schedule`,
/// lacking `OnFirstFailure`, failures are ordered by when their groups end.)
///
/// A backend that fails while other groups run cancels the group being waited for at
/// the time (which may be blocked on the data the backend was to deliver), and the
/// backend's result is returned, not that of a group the run cancelled because of it.
/// `cancel` stops the run from another thread. Either way, the backends still
/// running are cancelled and waited for before `RunPipeline` returns. An exception
/// thrown by an operator hook it calls (`SourceOp::Frontend()`, `Backend()`,
/// `Source()`, ...) becomes an error.
///
/// Every backend must end on its own (finish or fail) once its work is done:
/// `RunPipeline` waits for each one, so a backend that runs until it is cancelled (an
/// IO service, say) keeps a successful run from returning.
///
/// Each backend is waited for by a thread `RunPipeline` starts for it.
///
/// Called on a worker thread of `scheduler` (by a task of an `AsyncDualPoolScheduler`
/// that runs a pipeline on the same scheduler, see its `IsWorkerThread`), the run would
/// hold a worker that its groups may need, and could deadlock. It then starts nothing
/// and returns `Status::Invalid`.
///
/// `Scheduler` is any scheduler of `bp::schedule` (or one with the same
/// `ScheduleTaskGroup`, `WaitTaskGroup` and `CancelTaskGroup` members, and optionally
/// `OnFirstFailure` and `IsWorkerThread`, waiting and cancelling being safe from
/// different threads; an `OnFirstFailure` passes its hooks a number of
/// `detail::NextFailureSequence()` taken as the failure happened). A host that needs
/// another policy (overlapping pipelinexes, its own error handling) can follow the same
/// order with those members.
template <typename Scheduler>
Result<TaskStatus> RunPipeline(Scheduler& scheduler, const PipelineExec& exec,
                               const TaskContext& task_ctx,
                               const CancellationToken& cancel = CancellationToken()) {
  if constexpr (detail::KnowsItsWorkerThreads<Scheduler>) {
    if (scheduler.IsWorkerThread()) {
      return Status::Invalid(
          "RunPipeline: called on a worker thread of the scheduler, where waiting for "
          "the pipeline's task groups could deadlock; nothing was started");
    }
  }
  if (cancel.IsCancelled()) {
    return TaskStatus::Cancelled();
  }
  detail::PipelineRun<Scheduler> run(scheduler, task_ctx, cancel);
  if (exec.Sink().backend.has_value()) {
    if (auto status = run.StartBackend(*exec.Sink().backend); !status.ok()) {
      return status;
    }
  }
  for (const auto& pipelinexe : exec.Pipelinexes()) {
    auto sources = detail::CallHook([&] { return pipelinexe.SourceExecs(); });
    if (!sources.ok()) {
      return sources.status();
    }
    const auto first_source_backend = run.NumBackends();
    for (const auto& source : *sources) {
      if (source.backend.has_value()) {
        if (auto status = run.StartBackend(*source.backend); !status.ok()) {
          return status;
        }
      }
    }
    for (const auto& source : *sources) {
      for (const auto& group : source.frontend) {
        if (auto stop = run.Run(group)) {
          return *stop;
        }
      }
    }
    auto group = detail::CallHook([&] { return pipelinexe.PipeExec().TaskGroup(); });
    if (!group.ok()) {
      return group.status();
    }
    if (auto stop = run.Run(*group)) {
      return *stop;
    }
    if (auto stop = run.WaitBackendsFrom(first_source_backend)) {
      return *stop;
    }
  }
  for (const auto& group : exec.Sink().frontend) {
    if (auto stop = run.Run(group)) {
      return *stop;
    }
  }
  if (auto stop = run.WaitBackendsFrom(0)) {
    return *stop;
  }
  return TaskStatus::Finished();
}

}  // namespace bp::schedule
