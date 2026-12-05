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

#include "traits.h"

#include <cstddef>
#include <exception>
#include <functional>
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

/// @brief Stops a `RunPipeline` from another thread (a query abort, a satisfied
/// `LIMIT`).
///
/// Copies share one token. Once cancelled, a token stays cancelled: a run started with
/// it returns `TaskStatus::Cancelled()` at once.
class CancellationToken {
 public:
  CancellationToken() : state_(std::make_shared<State>()) {}

  /// @brief Cancels the run using this token, if any: the group it waits for is
  /// cancelled, and it returns `Cancelled()` (or an error a group reported first)
  /// once the backends still running are cancelled and waited for. Thread-safe.
  void Cancel() const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    state_->cancelled = true;
    if (state_->current) {
      state_->current();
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
    /// Cancels the group the run waits for at the moment.
    std::function<void()> current;
  };

  /// Makes `current` what `Cancel()` stops, running it at once if cancelled already.
  /// Holding the lock while calling `current` lets the run clear it before the group
  /// it refers to goes away.
  void SetCurrent(std::function<void()> current) const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->cancelled && current) {
      current();
    }
    state_->current = std::move(current);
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

/// @brief One run of `RunPipeline`: its backends, and what stops it.
///
/// Each backend is waited for by a thread of its own, so that a backend that fails
/// while another group runs (which may be blocked on the data the backend was to
/// deliver) cancels that group at once. Backends still running when the run ends are
/// cancelled and waited for.
template <typename Scheduler>
class PipelineRun {
 public:
  using Result = bp::schedule::Result<TaskStatus>;

  PipelineRun(Scheduler& scheduler, const TaskContext& task_ctx, CancellationToken cancel)
      : scheduler_(scheduler), task_ctx_(task_ctx), cancel_(std::move(cancel)) {}

  PipelineRun(const PipelineRun&) = delete;
  PipelineRun& operator=(const PipelineRun&) = delete;

  ~PipelineRun() {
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

  void StartBackend(const TaskGroup& group) {
    auto backend =
        std::make_unique<Backend>(scheduler_.ScheduleTaskGroup(group, task_ctx_));
    Backend* watched = backend.get();
    backends_.push_back(std::move(backend));
    watched->watcher = std::thread([this, watched] {
      auto result = scheduler_.WaitTaskGroup(watched->handle);
      const bool finished = result.ok() && result->IsFinished();
      std::lock_guard<std::mutex> lock(mutex_);
      watched->result = std::move(result);
      if (!finished) {
        backend_failed_ = true;
        if (current_) {
          current_();
        }
      }
    });
  }

  /// @brief Runs `group` to its end. Returns what `RunPipeline` returns if the run
  /// stops there, else nullopt.
  std::optional<Result> Run(const TaskGroup& group) {
    auto handle = scheduler_.ScheduleTaskGroup(group, task_ctx_);
    auto result =
        WaitCancellable([this, &handle] { scheduler_.CancelTaskGroup(handle); },
                        [this, &handle] { return scheduler_.WaitTaskGroup(handle); });
    return Check(std::move(result));
  }

  /// @brief Waits, in start order, for the backends started at `first` or later.
  /// Returns what `RunPipeline` returns if the run stops, else nullopt.
  std::optional<Result> WaitBackendsFrom(std::size_t first) {
    while (backends_.size() > first) {
      Backend& backend = *backends_[first];
      auto result = WaitCancellable(
          [this, &backend] { scheduler_.CancelTaskGroup(backend.handle); },
          [this, &backend] {
            backend.watcher.join();
            std::lock_guard<std::mutex> lock(mutex_);
            return *backend.result;
          });
      if (auto stop = Check(std::move(result))) {
        return stop;
      }
      backends_.erase(backends_.begin() + static_cast<std::ptrdiff_t>(first));
    }
    return std::nullopt;
  }

 private:
  struct Backend {
    explicit Backend(typename Scheduler::TaskGroupHandle group_handle)
        : handle(std::move(group_handle)) {}

    typename Scheduler::TaskGroupHandle handle;
    std::thread watcher;
    /// Set by the watcher once the backend is done.
    std::optional<Result> result;
  };

  /// Waits with `wait`, while a failing backend or the token cancels with `cancel`
  /// (at once if either already happened).
  template <typename CancelFn, typename WaitFn>
  Result WaitCancellable(CancelFn cancel, WaitFn wait) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (backend_failed_) {
        cancel();
      }
      current_ = cancel;
    }
    cancel_.SetCurrent(cancel);
    auto result = wait();
    cancel_.SetCurrent(nullptr);
    std::lock_guard<std::mutex> lock(mutex_);
    current_ = nullptr;
    return result;
  }

  /// What `RunPipeline` returns if the run stops after a group ended with `result`.
  std::optional<Result> Check(Result result) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (backend_failed_) {
        for (const auto& backend : backends_) {
          const auto& failure = backend->result;
          if (failure.has_value() && !(failure->ok() && (*failure)->IsFinished())) {
            return *failure;
          }
        }
      }
    }
    if (!result.ok() || !result->IsFinished()) {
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

  std::mutex mutex_;
  bool backend_failed_ = false;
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
/// Returns `TaskStatus::Finished()` once every group has finished. Stops at the first
/// group that fails or ends otherwise (for example `Cancelled()`) and returns its
/// result. A backend that fails while other groups run cancels the group being waited
/// for at the time (which may be blocked on the data the backend was to deliver), and
/// the backend's result is returned. `cancel` stops the run from another thread.
/// Either way, the backends still running are cancelled and waited for before
/// `RunPipeline` returns. An exception thrown by an operator hook it calls
/// (`SourceOp::Frontend()`, `Backend()`, `Source()`, ...) becomes an error.
///
/// Each backend is waited for by a thread `RunPipeline` starts for it.
///
/// `Scheduler` is any scheduler of `bp::schedule` (or one with the same
/// `ScheduleTaskGroup`, `WaitTaskGroup` and `CancelTaskGroup` members, waiting and
/// cancelling being safe from different threads). A host that needs another policy
/// (overlapping pipelinexes, its own error handling) can follow the same order with
/// those members.
template <typename Scheduler>
Result<TaskStatus> RunPipeline(Scheduler& scheduler, const PipelineExec& exec,
                               const TaskContext& task_ctx,
                               const CancellationToken& cancel = CancellationToken()) {
  if (cancel.IsCancelled()) {
    return TaskStatus::Cancelled();
  }
  detail::PipelineRun<Scheduler> run(scheduler, task_ctx, cancel);
  if (exec.Sink().backend.has_value()) {
    run.StartBackend(*exec.Sink().backend);
  }
  for (const auto& pipelinexe : exec.Pipelinexes()) {
    auto sources = detail::CallHook([&] { return pipelinexe.SourceExecs(); });
    if (!sources.ok()) {
      return sources.status();
    }
    const auto first_source_backend = run.NumBackends();
    for (const auto& source : *sources) {
      if (source.backend.has_value()) {
        run.StartBackend(*source.backend);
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
