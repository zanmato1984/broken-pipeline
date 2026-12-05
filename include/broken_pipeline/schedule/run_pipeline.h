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
#include <utility>
#include <vector>

namespace bp::schedule {

namespace detail {

/// @brief Backend task groups that run alongside the rest of a pipeline. Those still
/// running when the pipeline stops early are cancelled and waited for.
template <typename Scheduler>
class RunningBackends {
 public:
  using Handle = typename Scheduler::TaskGroupHandle;

  explicit RunningBackends(Scheduler& scheduler) : scheduler_(scheduler) {}
  RunningBackends(const RunningBackends&) = delete;
  RunningBackends& operator=(const RunningBackends&) = delete;

  ~RunningBackends() {
    for (auto& handle : handles_) {
      scheduler_.CancelTaskGroup(handle);
    }
    for (auto& handle : handles_) {
      (void)scheduler_.WaitTaskGroup(handle);
    }
  }

  /// @brief Starts `group`; returns its position, for `WaitFrom`.
  std::size_t Start(const TaskGroup& group, const TaskContext& task_ctx) {
    handles_.push_back(scheduler_.ScheduleTaskGroup(group, task_ctx));
    return handles_.size() - 1;
  }

  /// @brief Waits, in start order, for the backends started at `first` or later and
  /// forgets them. Stops at the first that does not finish and returns its result (the
  /// others are cancelled later, with the rest); returns `Finished()` otherwise.
  Result<TaskStatus> WaitFrom(std::size_t first) {
    while (handles_.size() > first) {
      auto handle = std::move(handles_[first]);
      handles_.erase(handles_.begin() + static_cast<std::ptrdiff_t>(first));
      auto result = scheduler_.WaitTaskGroup(handle);
      if (!result.ok() || !result->IsFinished()) {
        return result;
      }
    }
    return TaskStatus::Finished();
  }

 private:
  Scheduler& scheduler_;
  std::vector<Handle> handles_;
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
/// result, after cancelling the backends still running and waiting for them.
///
/// `Scheduler` is any scheduler of `bp::schedule` (or one with the same
/// `ScheduleTaskGroup`, `WaitTaskGroup` and `CancelTaskGroup` members). A host that
/// needs another policy (overlapping pipelinexes, its own error handling) can follow
/// the same order with those members.
template <typename Scheduler>
Result<TaskStatus> RunPipeline(Scheduler& scheduler, const PipelineExec& exec,
                               const TaskContext& task_ctx) {
  // Runs a group to its end; a result other than `Finished()` ends the pipeline.
  auto run = [&](const TaskGroup& group) {
    auto handle = scheduler.ScheduleTaskGroup(group, task_ctx);
    return scheduler.WaitTaskGroup(handle);
  };
  auto finished = [](const Result<TaskStatus>& result) {
    return result.ok() && result->IsFinished();
  };

  detail::RunningBackends<Scheduler> backends(scheduler);
  if (exec.Sink().backend.has_value()) {
    backends.Start(*exec.Sink().backend, task_ctx);
  }
  for (const auto& pipelinexe : exec.Pipelinexes()) {
    const auto sources = pipelinexe.SourceExecs();
    std::size_t first_source_backend = static_cast<std::size_t>(-1);
    for (const auto& source : sources) {
      if (source.backend.has_value()) {
        const auto position = backends.Start(*source.backend, task_ctx);
        if (first_source_backend == static_cast<std::size_t>(-1)) {
          first_source_backend = position;
        }
      }
    }
    for (const auto& source : sources) {
      for (const auto& group : source.frontend) {
        auto result = run(group);
        if (!finished(result)) {
          return result;
        }
      }
    }
    auto result = run(pipelinexe.PipeExec().TaskGroup());
    if (!finished(result)) {
      return result;
    }
    if (first_source_backend != static_cast<std::size_t>(-1)) {
      result = backends.WaitFrom(first_source_backend);
      if (!finished(result)) {
        return result;
      }
    }
  }
  for (const auto& group : exec.Sink().frontend) {
    auto result = run(group);
    if (!finished(result)) {
      return result;
    }
  }
  return backends.WaitFrom(0);
}

}  // namespace bp::schedule
