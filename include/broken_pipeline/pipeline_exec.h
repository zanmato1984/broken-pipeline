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

#include <algorithm>
#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <broken_pipeline/concepts.h>
#include <broken_pipeline/operator.h>
#include <broken_pipeline/pipeline.h>
#include <broken_pipeline/result.h>
#include <broken_pipeline/task.h>
#include <broken_pipeline/types.h>

namespace bp {

/// @brief Source-provided task groups collected during compilation.
///
/// Contains the task groups returned by `SourceOp::Frontend()` and `SourceOp::Backend()`.
/// The host decides scheduling order. A common pattern is:
/// - schedule `frontend` before running the pipelinexe(s) that invoke `Source()`
/// - schedule `backend` ahead as an IO-readiness task (if present)
///
/// These task groups are opaque to Broken Pipeline core. A scheduler may route them using
/// `TaskHint` (for example, CPU vs IO pools).
template <PipelineBreaker Traits>
struct SourceExec {
  /// @brief Source frontend task groups.
  std::vector<TaskGroup<Traits>> frontend;

  /// @brief Optional source backend task group.
  std::optional<TaskGroup<Traits>> backend;
};

/// @brief Sink-provided task groups collected during compilation.
///
/// Contains the task groups returned by `SinkOp::Frontend()` and `SinkOp::Backend()`.
/// The host decides scheduling order. A common pattern is:
/// - schedule `backend` ahead as an IO-readiness task (if present)
/// - schedule `frontend` strictly after all pipelinexes feeding the sink have finished
///
/// These task groups are opaque to Broken Pipeline core. A scheduler may route them using
/// `TaskHint` (for example, CPU vs IO pools).
template <PipelineBreaker Traits>
struct SinkExec {
  /// @brief Sink frontend task groups.
  std::vector<TaskGroup<Traits>> frontend;

  /// @brief Optional sink backend task group.
  std::optional<TaskGroup<Traits>> backend;
};

template <PipelineBreaker Traits>
class Pipelinexe;

namespace detail {

/// @brief Reports an operator that broke the `OpOutput` contract.
///
/// If the binding defines `static Status Traits::ProtocolError(std::string_view)`, the
/// violation becomes an ordinary error: the plan is cancelled exactly as for an error
/// returned by an operator. Otherwise the process aborts with `message`, because
/// carrying on would silently drop or misroute batches (a plain `assert` would do just
/// that in release builds).
template <PipelineBreaker Traits>
OpResult<Traits> ProtocolViolation(const char* message) {
  if constexpr (requires(std::string_view msg) {
                  {
                    Traits::ProtocolError(msg)
                  } -> std::convertible_to<typename Traits::Status>;
                }) {
    return OpResult<Traits>(typename Traits::Status(Traits::ProtocolError(message)));
  } else {
    std::fprintf(stderr, "broken_pipeline: operator protocol violation: %s\n", message);
    std::abort();
  }
}

/// @brief Adds `resumer` to the resumers a blocked task waits on, unless it is already
/// there: channels may block on one shared resumer (for example a sink's per-lane
/// backpressure), and an awaiter must count each resumer once.
inline void AddResumer(std::vector<std::shared_ptr<Resumer>>& resumers,
                       const std::shared_ptr<Resumer>& resumer) {
  if (std::find(resumers.begin(), resumers.end(), resumer) == resumers.end()) {
    resumers.push_back(resumer);
  }
}

/// @brief Lets several channels of one stage share a pipe (fan-in into one operator).
///
/// Operators keep their state per lane, not per channel, so on each lane:
/// - While a channel has output pending in a shared pipe (the pipe returned
///   SOURCE_PIPE_HAS_MORE, BLOCKED, PIPE_YIELD or PIPE_YIELD_BACK and must be re-entered
///   with no input), no other channel containing that pipe runs: it would feed the pipe
///   a new batch before the pending output is out.
/// - A shared pipe is drained once, after all of its inputs are exhausted: every channel
///   reaching it while draining "arrives", and only the last arrival drains it and
///   carries on downstream; the others finish there. `Compile` makes channels that share
///   a pipe share every pipe after it, so it does not matter which channel carries on.
///
/// Both runtimes use it the same way. Each lane only touches its own entries.
template <PipelineBreaker Traits>
class SharedPipes {
 public:
  SharedPipes(const std::vector<typename Pipeline<Traits>::Channel>& channels,
              std::size_t dop)
      : ids_(channels.size()), shared_ids_(channels.size()) {
    std::unordered_map<PipeOp<Traits>*, std::size_t> ids;
    std::vector<std::unordered_set<const void*>> predecessors;
    std::vector<std::size_t> num_channels;
    for (std::size_t channel = 0; channel < channels.size(); ++channel) {
      const auto& pipes = channels[channel].pipe_ops;
      for (std::size_t position = 0; position < pipes.size(); ++position) {
        auto [it, inserted] = ids.emplace(pipes[position], ids.size());
        if (inserted) {
          predecessors.emplace_back();
          num_channels.push_back(0);
        }
        ids_[channel].push_back(it->second);
        ++num_channels[it->second];
        // An input of the pipe: the channel's own source, or the pipe before it (which,
        // if shared, lets only one channel through when drained).
        predecessors[it->second].insert(
            position == 0 ? static_cast<const void*>(channels[channel].source_op)
                          : static_cast<const void*>(pipes[position - 1]));
      }
    }
    num_inputs_.reserve(predecessors.size());
    for (const auto& inputs : predecessors) {
      num_inputs_.push_back(inputs.size());
    }
    for (std::size_t channel = 0; channel < channels.size(); ++channel) {
      for (auto id : ids_[channel]) {
        if (num_channels[id] > 1) {
          shared_ids_[channel].push_back(id);
        }
      }
    }
    holders_.assign(dop, std::vector<std::size_t>(num_inputs_.size(), kNone));
    arrivals_.assign(dop, std::vector<std::size_t>(num_inputs_.size(), 0));
  }

  SharedPipes(const SharedPipes&) = delete;
  SharedPipes& operator=(const SharedPipes&) = delete;

  /// @brief Wraps `pipe`, channel `channel`'s pipe at `position`, to record whether it
  /// has output pending for that channel. Pipes no other channel shares are returned
  /// as they are.
  PipelinePipe<Traits> Track(std::size_t channel, std::size_t position,
                             PipelinePipe<Traits> pipe) {
    const auto id = ids_[channel][position];
    if (std::find(shared_ids_[channel].begin(), shared_ids_[channel].end(), id) ==
        shared_ids_[channel].end()) {
      return pipe;
    }
    return [this, channel, id, pipe = std::move(pipe)](
               const TaskContext<Traits>& ctx, ThreadId lane,
               std::optional<typename Traits::Batch> input) -> OpResult<Traits> {
      auto result = pipe(ctx, lane, std::move(input));
      if (result.ok()) {
        const auto& out = result.ValueOrDie();
        const bool pending = out.IsSourcePipeHasMore() || out.IsBlocked() ||
                             out.IsPipeYield() || out.IsPipeYieldBack();
        holders_[lane][id] = pending ? channel : kNone;
      }
      return result;
    };
  }

  /// @brief Whether `channel` may run on `lane`: no other channel has output pending
  /// in a pipe they share.
  bool MayRun(std::size_t channel, ThreadId lane) const {
    for (auto id : shared_ids_[channel]) {
      const auto holder = holders_[lane][id];
      if (holder != kNone && holder != channel) {
        return false;
      }
    }
    return true;
  }

  /// @brief Records that `channel`, draining on `lane`, delivered all of its input to
  /// its pipe at `position`. Returns whether all inputs of the pipe have: the caller
  /// then drains it and carries on downstream; otherwise the caller is done.
  bool Arrive(std::size_t channel, std::size_t position, ThreadId lane) {
    const auto id = ids_[channel][position];
    return ++arrivals_[lane][id] == num_inputs_[id];
  }

 private:
  static constexpr std::size_t kNone = static_cast<std::size_t>(-1);

  std::vector<std::vector<std::size_t>> ids_;         // [channel][position]
  std::vector<std::vector<std::size_t>> shared_ids_;  // [channel]
  std::vector<std::size_t> num_inputs_;               // [pipe]
  std::vector<std::vector<std::size_t>> holders_;     // [lane][pipe]
  std::vector<std::vector<std::size_t>> arrivals_;    // [lane][pipe]
};

/// @brief Cancels the plan unless dismissed: armed around a task step, it turns an
/// exception escaping an operator into cancellation (the exception still propagates).
struct CancelUnlessDismissed {
  std::atomic_bool& cancelled;
  bool dismissed = false;

  ~CancelUnlessDismissed() {
    if (!dismissed) {
      cancelled.store(true);
    }
  }
};

}  // namespace detail

/// @brief Reference small-step runtime for a pipelinexe.
///
/// `PipeExec::TaskGroup()` returns a `TaskGroup` with `dop` task instances.
///
/// Execution model:
/// - Each task instance represents one execution lane (the reference runtime uses
///   `ThreadId = TaskId`).
/// - Each invocation performs bounded work and can be invoked repeatedly by a scheduler.
/// - Operator callbacks are invoked in a push-style path (source produces, pipes
///   transform, sink consumes). Source output is obtained by the runtime via `Source()`.
///
/// Control propagation:
/// - `TaskStatus::Yield()` is returned when an operator returns `OpOutput::PipeYield()`.
///   On the next invocation after a yield, the runtime re-enters the yielding operator
///   (input=nullopt) and expects `OpOutput::PipeYieldBack()` as the yield-back handshake.
///   This yield/yield-back handshake provides a natural two-phase scheduling point: run
///   the yielded step in an IO-oriented pool, then schedule subsequent work back on a CPU
///   pool.
/// - `TaskStatus::Blocked(awaiter)` is returned when all unfinished channels are blocked;
///   the awaiter is created by `TaskContext::awaiter_factory` from the channels'
///   resumers.
/// - `TaskStatus::Finished()` is returned when all channels are finished.
/// - After an error, a protocol violation or an exception thrown by an operator (which
///   propagates to the caller), subsequent calls return `TaskStatus::Cancelled()`.
///
/// The task group owns the implicit sources its channels start from, so it may outlive
/// the `PipelineExec` it came from. The host's own operators must outlive it.
template <PipelineBreaker Traits>
class PipeExec {
 public:
  /// @brief The stage as a task group named after the pipelinexe.
  bp::TaskGroup<Traits> TaskGroup() const {
    Task<Traits> task(name_,
                      [exec = exec_](const TaskContext<Traits>& ctx, TaskId task_id) {
                        return (*exec)(ctx, task_id);
                      });
    return bp::TaskGroup<Traits>(name_, std::move(task), dop_);
  }

 private:
  PipeExec(std::string name,
           const std::vector<typename Pipeline<Traits>::Channel>& channels,
           const std::vector<std::vector<bool>>& drains,
           std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources,
           SinkOp<Traits>* sink_op, std::size_t dop)
      : name_(std::move(name)),
        dop_(dop),
        exec_(std::make_shared<Exec>(channels, drains, std::move(implicit_sources),
                                     sink_op, dop_)) {}

  friend class Pipelinexe<Traits>;

  class Exec {
   public:
    class Channel {
     public:
      Channel(std::size_t index, const typename Pipeline<Traits>::Channel& channel,
              const std::vector<bool>& drains, SinkOp<Traits>* sink_op, std::size_t dop,
              detail::SharedPipes<Traits>& shared_pipes, std::atomic_bool& cancelled)
          : index_(index),
            source_(channel.source_op->Source()),
            pipes_(channel.pipe_ops.size()),
            sink_(sink_op->Sink()),
            thread_locals_(dop),
            shared_pipes_(shared_pipes),
            cancelled_(cancelled) {
        for (std::size_t i = 0; i < channel.pipe_ops.size(); ++i) {
          // A pipe that also runs in a later stage is drained there (see
          // `Pipelinexe::Drains`).
          pipes_[i] = {
              shared_pipes.Track(index, i, channel.pipe_ops[i]->Pipe()),
              drains[i] ? channel.pipe_ops[i]->Drain() : PipelineDrain<Traits>{}};
        }
      }

      OpResult<Traits> operator()(const TaskContext<Traits>& task_ctx,
                                  ThreadId thread_id) {
        if (cancelled_.load()) {
          return OpResult<Traits>(OpOutput<Traits>::Cancelled());
        }

        auto& tl = thread_locals_[thread_id];

        if (tl.sinking) {
          tl.sinking = false;
          return Sink(task_ctx, thread_id, std::nullopt);
        }

        if (!tl.pipe_stack.empty()) {
          const auto pipe_id = tl.pipe_stack.back();
          tl.pipe_stack.pop_back();
          return Pipe(task_ctx, thread_id, pipe_id, std::nullopt);
        }

        if (!tl.source_done) {
          auto src_r = source_(task_ctx, thread_id);
          if (!src_r.ok()) {
            cancelled_.store(true);
            return src_r;
          }
          auto& src_out = src_r.ValueOrDie();
          if (src_out.IsBlocked()) {
            return src_r;
          }
          if (src_out.IsFinished()) {
            tl.source_done = true;
            if (src_out.GetBatch().has_value()) {
              return Pipe(task_ctx, thread_id, 0, std::move(src_out.GetBatch()));
            }
          } else {
            if (!src_out.IsSourcePipeHasMore() || !src_out.GetBatch().has_value()) {
              return Violation(
                  "a source must return SOURCE_PIPE_HAS_MORE with a batch, FINISHED or "
                  "BLOCKED");
            }
            return Pipe(task_ctx, thread_id, 0, std::move(src_out.GetBatch()));
          }
        }

        if (tl.draining >= pipes_.size()) {
          return OpResult<Traits>(OpOutput<Traits>::Finished());
        }

        // Drain the pipes in order. A shared pipe is drained by the last of its inputs
        // to get here (see SharedPipes); the channel stops at it otherwise.
        for (; tl.draining < pipes_.size(); ++tl.draining) {
          const auto drain_id = tl.draining;
          if (tl.arrived <= drain_id) {
            tl.arrived = drain_id + 1;
            if (!shared_pipes_.Arrive(index_, drain_id, thread_id)) {
              tl.draining = pipes_.size();
              return OpResult<Traits>(OpOutput<Traits>::Finished());
            }
          }
          auto& drain_fn = pipes_[drain_id].second;
          if (!drain_fn) {
            continue;
          }

          auto drain_r = drain_fn(task_ctx, thread_id);
          if (!drain_r.ok()) {
            cancelled_.store(true);
            return drain_r;
          }

          auto& drain_out = drain_r.ValueOrDie();

          if (tl.yield) {
            if (!drain_out.IsPipeYieldBack()) {
              return Violation(
                  "a drain re-entered after PIPE_YIELD must return PIPE_YIELD_BACK");
            }
            tl.yield = false;
            return OpResult<Traits>(OpOutput<Traits>::PipeYieldBack());
          }

          if (drain_out.IsPipeYield()) {
            tl.yield = true;
            return OpResult<Traits>(OpOutput<Traits>::PipeYield());
          }

          if (drain_out.IsBlocked()) {
            return drain_r;
          }

          if (!(drain_out.IsSourcePipeHasMore() && drain_out.GetBatch().has_value()) &&
              !drain_out.IsFinished()) {
            return Violation(
                "a drain must return SOURCE_PIPE_HAS_MORE with a batch, FINISHED, "
                "BLOCKED or PIPE_YIELD");
          }
          if (drain_out.GetBatch().has_value()) {
            if (drain_out.IsFinished()) {
              ++tl.draining;
            }
            return Pipe(task_ctx, thread_id, drain_id + 1,
                        std::move(drain_out.GetBatch()));
          }
        }

        return OpResult<Traits>(OpOutput<Traits>::Finished());
      }

     private:
      OpResult<Traits> Pipe(const TaskContext<Traits>& task_ctx, ThreadId thread_id,
                            std::size_t pipe_id,
                            std::optional<typename Traits::Batch> input) {
        auto& tl = thread_locals_[thread_id];

        for (std::size_t i = pipe_id; i < pipes_.size(); ++i) {
          auto pipe_r = pipes_[i].first(task_ctx, thread_id, std::move(input));
          if (!pipe_r.ok()) {
            cancelled_.store(true);
            return pipe_r;
          }

          auto& out = pipe_r.ValueOrDie();

          if (tl.yield) {
            if (!out.IsPipeYieldBack()) {
              return Violation(
                  "a pipe re-entered after PIPE_YIELD must return PIPE_YIELD_BACK");
            }
            tl.pipe_stack.push_back(i);
            tl.yield = false;
            return OpResult<Traits>(OpOutput<Traits>::PipeYieldBack());
          }

          if (out.IsPipeYield()) {
            tl.pipe_stack.push_back(i);
            tl.yield = true;
            return OpResult<Traits>(OpOutput<Traits>::PipeYield());
          }

          if (out.IsBlocked()) {
            tl.pipe_stack.push_back(i);
            return pipe_r;
          }

          if (!out.IsPipeSinkNeedsMore() &&
              !((out.IsPipeEven() || out.IsSourcePipeHasMore()) &&
                out.GetBatch().has_value())) {
            return Violation(
                "a pipe must return PIPE_SINK_NEEDS_MORE, PIPE_EVEN or "
                "SOURCE_PIPE_HAS_MORE with a batch, BLOCKED or PIPE_YIELD");
          }

          if (out.IsPipeEven() || out.IsSourcePipeHasMore()) {
            if (out.IsSourcePipeHasMore()) {
              tl.pipe_stack.push_back(i);
            }
            input = std::move(out.GetBatch());
            continue;
          }

          return OpResult<Traits>(OpOutput<Traits>::PipeSinkNeedsMore());
        }

        return Sink(task_ctx, thread_id, std::move(input));
      }

      OpResult<Traits> Sink(const TaskContext<Traits>& task_ctx, ThreadId thread_id,
                            std::optional<typename Traits::Batch> input) {
        auto sink_r = sink_(task_ctx, thread_id, std::move(input));
        if (!sink_r.ok()) {
          cancelled_.store(true);
          return sink_r;
        }
        auto& out = sink_r.ValueOrDie();
        if (!out.IsPipeSinkNeedsMore() && !out.IsBlocked()) {
          return Violation("a sink must return PIPE_SINK_NEEDS_MORE or BLOCKED");
        }
        if (out.IsBlocked()) {
          thread_locals_[thread_id].sinking = true;
        }
        return sink_r;
      }

      OpResult<Traits> Violation(const char* message) {
        cancelled_.store(true);
        return detail::ProtocolViolation<Traits>(message);
      }

      std::size_t index_;
      PipelineSource<Traits> source_;
      std::vector<std::pair<PipelinePipe<Traits>, PipelineDrain<Traits>>> pipes_;
      PipelineSink<Traits> sink_;

      struct ThreadLocal {
        bool sinking = false;
        std::vector<std::size_t> pipe_stack;
        bool source_done = false;
        std::size_t draining = 0;  // the pipe being drained
        std::size_t arrived = 0;   // pipes [0, arrived) were arrived at
        bool yield = false;
      };
      std::vector<ThreadLocal> thread_locals_;

      detail::SharedPipes<Traits>& shared_pipes_;
      std::atomic_bool& cancelled_;
    };

    Exec(const std::vector<typename Pipeline<Traits>::Channel>& channels,
         const std::vector<std::vector<bool>>& drains,
         std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources,
         SinkOp<Traits>* sink_op, std::size_t dop)
        : implicit_sources_(std::move(implicit_sources)),
          shared_pipes_(channels, dop),
          cancelled_(false) {
      channels_.reserve(channels.size());
      for (std::size_t index = 0; index < channels.size(); ++index) {
        channels_.emplace_back(index, channels[index], drains[index], sink_op, dop,
                               shared_pipes_, cancelled_);
      }
      thread_locals_.reserve(dop);
      for (std::size_t i = 0; i < dop; ++i) {
        thread_locals_.emplace_back(channels_.size());
      }
    }

    Result<Traits, TaskStatus> operator()(const TaskContext<Traits>& task_ctx,
                                          TaskId task_id) {
      if (cancelled_.load()) {
        return Result<Traits, TaskStatus>(TaskStatus::Cancelled());
      }
      detail::CancelUnlessDismissed cancel_on_exception{cancelled_};
      auto result = Step(task_ctx, task_id);
      cancel_on_exception.dismissed = true;
      return result;
    }

   private:
    Result<Traits, TaskStatus> Step(const TaskContext<Traits>& task_ctx, TaskId task_id) {
      const ThreadId thread_id = static_cast<ThreadId>(task_id);

      bool all_finished = true;
      bool all_unfinished_blocked = true;
      std::vector<std::shared_ptr<Resumer>> blocked_resumers;

      OpResult<Traits> last_op_result(OpOutput<Traits>::PipeSinkNeedsMore());

      auto& tl = thread_locals_[thread_id];
      // Resume the channel whose operator yielded: its yield-back step must run on the
      // lane the scheduler picked for the yield, before any other channel.
      const std::size_t first_channel =
          std::exchange(tl.yielded_channel, std::nullopt).value_or(0);
      for (std::size_t channel_id = first_channel; channel_id < channels_.size();
           ++channel_id) {
        if (tl.finished[channel_id]) {
          continue;
        }

        if (auto& resumer = tl.resumers[channel_id]; resumer) {
          if (resumer->IsResumed()) {
            resumer.reset();
          } else {
            detail::AddResumer(blocked_resumers, resumer);
            all_finished = false;
            continue;
          }
        }

        // Another channel has output pending in a pipe this one shares: it goes first.
        if (!shared_pipes_.MayRun(channel_id, thread_id)) {
          all_finished = false;
          continue;
        }

        last_op_result = channels_[channel_id](task_ctx, thread_id);
        if (!last_op_result.ok()) {
          cancelled_.store(true);
          return Result<Traits, TaskStatus>(last_op_result.status());
        }

        auto& out = last_op_result.ValueOrDie();
        if (out.IsBlocked() && out.GetResumer() == nullptr) {
          auto violation = detail::ProtocolViolation<Traits>(
              "an operator returned BLOCKED without a resumer");
          cancelled_.store(true);
          return Result<Traits, TaskStatus>(violation.status());
        }
        if (out.IsFinished()) {
          assert(!out.GetBatch().has_value());
          tl.finished[channel_id] = true;
        } else {
          all_finished = false;
        }

        if (out.IsBlocked()) {
          tl.resumers[channel_id] = out.GetResumer();
          detail::AddResumer(blocked_resumers, tl.resumers[channel_id]);
        } else {
          all_unfinished_blocked = false;
        }

        if (out.IsPipeYield()) {
          tl.yielded_channel = channel_id;
        }

        if (!out.IsFinished() && !out.IsBlocked()) {
          break;
        }
      }

      if (all_finished) {
        return Result<Traits, TaskStatus>(TaskStatus::Finished());
      }

      if (all_unfinished_blocked && !blocked_resumers.empty()) {
        auto awaiter_r = task_ctx.awaiter_factory(std::move(blocked_resumers));
        if (!awaiter_r.ok()) {
          cancelled_.store(true);
          return Result<Traits, TaskStatus>(awaiter_r.status());
        }
        auto awaiter = std::move(awaiter_r).ValueOrDie();
        return Result<Traits, TaskStatus>(TaskStatus::Blocked(std::move(awaiter)));
      }

      const auto& out = last_op_result.ValueOrDie();
      if (out.IsPipeYield()) {
        return Result<Traits, TaskStatus>(TaskStatus::Yield());
      }
      if (out.IsCancelled()) {
        cancelled_.store(true);
        return Result<Traits, TaskStatus>(TaskStatus::Cancelled());
      }
      return Result<Traits, TaskStatus>(TaskStatus::Continue());
    }

   private:
    struct ThreadLocal {
      explicit ThreadLocal(std::size_t num_channels)
          : finished(num_channels, false), resumers(num_channels) {}

      std::vector<bool> finished;
      std::vector<std::shared_ptr<Resumer>> resumers;
      std::optional<std::size_t> yielded_channel;
    };

    // Keeps the implicit sources the channels start from alive as long as any task
    // group of this runtime.
    std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources_;
    detail::SharedPipes<Traits> shared_pipes_;
    std::vector<Channel> channels_;
    std::vector<ThreadLocal> thread_locals_;

    std::atomic_bool cancelled_;
  };

  std::string name_;
  std::size_t dop_;
  std::shared_ptr<Exec> exec_;
};

namespace detail {

/// @brief Minimal generator-like coroutine wrapper for stepwise execution.
///
/// The coroutine yields `T` values via `co_yield`. The host drives progress by calling
/// `Next()`, which resumes until the next `co_yield`.
template <class T>
class CoroStepper {
 public:
  struct promise_type {
    std::optional<T> current;

    CoroStepper get_return_object() {
      return CoroStepper(std::coroutine_handle<promise_type>::from_promise(*this));
    }
    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept { return {}; }
    std::exception_ptr exception;

    std::suspend_always yield_value(T value) noexcept {
      current = std::move(value);
      return {};
    }
    void return_void() noexcept {}
    // Operator exceptions propagate to the caller of Next(), as they do from PipeExec.
    void unhandled_exception() noexcept { exception = std::current_exception(); }
  };

  using handle_type = std::coroutine_handle<promise_type>;

  CoroStepper() = default;
  explicit CoroStepper(handle_type handle) : handle_(handle) {}

  CoroStepper(CoroStepper&& other) noexcept
      : handle_(std::exchange(other.handle_, handle_type{})) {}
  CoroStepper& operator=(CoroStepper&& other) noexcept {
    if (this == &other) {
      return *this;
    }
    if (handle_) {
      handle_.destroy();
    }
    handle_ = std::exchange(other.handle_, handle_type{});
    return *this;
  }

  CoroStepper(const CoroStepper&) = delete;
  CoroStepper& operator=(const CoroStepper&) = delete;

  ~CoroStepper() {
    if (handle_) {
      handle_.destroy();
    }
  }

  explicit operator bool() const noexcept { return static_cast<bool>(handle_); }

  T Next() {
    assert(handle_);
    if (handle_.done()) {
      std::terminate();
    }
    handle_.resume();
    if (auto exception = std::exchange(handle_.promise().exception, nullptr)) {
      std::rethrow_exception(exception);
    }
    if (!handle_.promise().current.has_value()) {
      std::terminate();
    }
    T out = std::move(*handle_.promise().current);
    handle_.promise().current.reset();
    return out;
  }

 private:
  handle_type handle_{};
};

/// @brief One lane's coroutine and the context of its current call. Every lane writes
/// its own on every step, concurrently, so each gets cache lines of its own (128 bytes
/// covers the line size, or adjacent-line prefetch pair, of common CPUs).
template <class T, class Traits>
struct alignas(128) CoroLane {
  CoroStepper<T> stepper;
  const TaskContext<Traits>* task_ctx = nullptr;
};

}  // namespace detail

/// @brief Coroutine-based variant of `PipeExec`, interchangeable with it.
///
/// It has the same external small-step API (`TaskGroup` -> `Task` -> `TaskStatus`) and
/// takes exactly the same steps, but holds re-entry state in per-(channel, thread) C++20
/// coroutines instead of an explicit state machine.
///
/// Note:
/// - This runtime does not introduce any threads; it is still driven by repeated
///   synchronous calls from a scheduler.
template <PipelineBreaker Traits>
class PipeExecCoro {
 public:
  /// @brief The stage as a task group named after the pipelinexe.
  bp::TaskGroup<Traits> TaskGroup() const {
    Task<Traits> task(name_,
                      [exec = exec_](const TaskContext<Traits>& ctx, TaskId task_id) {
                        return (*exec)(ctx, task_id);
                      });
    return bp::TaskGroup<Traits>(name_, std::move(task), dop_);
  }

 private:
  PipeExecCoro(std::string name,
               const std::vector<typename Pipeline<Traits>::Channel>& channels,
               const std::vector<std::vector<bool>>& drains,
               std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources,
               SinkOp<Traits>* sink_op, std::size_t dop)
      : name_(std::move(name)),
        dop_(dop),
        exec_(std::make_shared<Exec>(channels, drains, std::move(implicit_sources),
                                     sink_op, dop_)) {}

  friend class Pipelinexe<Traits>;

  class Exec {
   public:
    class Channel {
     public:
      Channel(std::size_t index, const typename Pipeline<Traits>::Channel& channel,
              const std::vector<bool>& drains, SinkOp<Traits>* sink_op, std::size_t dop,
              detail::SharedPipes<Traits>& shared_pipes, std::atomic_bool& cancelled)
          : index_(index),
            source_(channel.source_op->Source()),
            pipes_(channel.pipe_ops.size()),
            sink_(sink_op->Sink()),
            lanes_(dop),
            shared_pipes_(shared_pipes),
            cancelled_(cancelled) {
        for (std::size_t i = 0; i < channel.pipe_ops.size(); ++i) {
          // A pipe that also runs in a later stage is drained there (see
          // `Pipelinexe::Drains`).
          pipes_[i] = {
              shared_pipes.Track(index, i, channel.pipe_ops[i]->Pipe()),
              drains[i] ? channel.pipe_ops[i]->Drain() : PipelineDrain<Traits>{}};
        }
      }

      OpResult<Traits> operator()(const TaskContext<Traits>& task_ctx,
                                  ThreadId thread_id) {
        if (cancelled_.load()) {
          return OpResult<Traits>(OpOutput<Traits>::Cancelled());
        }

        // The coroutine reads the context of the *current* call: schedulers may pass a
        // different TaskContext object on every invocation.
        auto& lane = lanes_[thread_id];
        lane.task_ctx = &task_ctx;
        if (!lane.stepper) {
          lane.stepper = Run(thread_id);
        }
        return lane.stepper.Next();
      }

     private:
      using Stepper = detail::CoroStepper<OpResult<Traits>>;

      const TaskContext<Traits>& Ctx(ThreadId thread_id) const {
        return *lanes_[thread_id].task_ctx;
      }

      Stepper Run(ThreadId thread_id) {
        bool source_done = false;
        std::size_t draining = 0;  // the pipe being drained
        std::size_t arrived = 0;   // pipes [0, arrived) were arrived at
        std::vector<std::size_t> pipe_stack;

        struct PushRequest {
          std::size_t pipe_id;
          std::optional<typename Traits::Batch> input;
        };
        std::optional<PushRequest> push;

        while (true) {
          if (cancelled_.load()) {
            co_yield OpResult<Traits>(OpOutput<Traits>::Cancelled());
            co_return;
          }

          push.reset();

          if (!pipe_stack.empty()) {
            const std::size_t push_pipe_id = pipe_stack.back();
            pipe_stack.pop_back();
            push = PushRequest{push_pipe_id, std::nullopt};
          } else if (!source_done) {
            auto src_r = source_(Ctx(thread_id), thread_id);
            if (!src_r.ok()) {
              cancelled_.store(true);
              co_yield std::move(src_r);
              co_return;
            }
            auto& src_out = src_r.ValueOrDie();
            if (src_out.IsBlocked()) {
              co_yield std::move(src_r);
              continue;
            }
            if (src_out.IsFinished()) {
              source_done = true;
              if (src_out.GetBatch().has_value()) {
                push = PushRequest{0, std::move(src_out.GetBatch())};
              }
            } else {
              if (!src_out.IsSourcePipeHasMore() || !src_out.GetBatch().has_value()) {
                co_yield Violation(
                    "a source must return SOURCE_PIPE_HAS_MORE with a batch, FINISHED or "
                    "BLOCKED");
                co_return;
              }
              push = PushRequest{0, std::move(src_out.GetBatch())};
            }
          } else {
            // Drain the pipes in order. A shared pipe is drained by the last of its
            // inputs to get here (see SharedPipes); the channel stops at it otherwise.
            bool stopped = false;
            while (draining < pipes_.size()) {
              const auto drain_id = draining;
              if (arrived <= drain_id) {
                arrived = drain_id + 1;
                if (!shared_pipes_.Arrive(index_, drain_id, thread_id)) {
                  stopped = true;
                  break;
                }
              }
              auto& drain_fn = pipes_[drain_id].second;
              if (!drain_fn) {
                ++draining;
                continue;
              }

              auto drain_r = drain_fn(Ctx(thread_id), thread_id);
              if (!drain_r.ok()) {
                cancelled_.store(true);
                co_yield std::move(drain_r);
                co_return;
              }
              auto& drain_out = drain_r.ValueOrDie();

              if (drain_out.IsPipeYield()) {
                co_yield OpResult<Traits>(OpOutput<Traits>::PipeYield());

                auto back_r = drain_fn(Ctx(thread_id), thread_id);
                if (!back_r.ok()) {
                  cancelled_.store(true);
                  co_yield std::move(back_r);
                  co_return;
                }
                if (!back_r.ValueOrDie().IsPipeYieldBack()) {
                  co_yield Violation(
                      "a drain re-entered after PIPE_YIELD must return PIPE_YIELD_BACK");
                  co_return;
                }
                co_yield OpResult<Traits>(OpOutput<Traits>::PipeYieldBack());
                continue;
              }

              if (drain_out.IsBlocked()) {
                co_yield std::move(drain_r);
                continue;
              }

              if (!(drain_out.IsSourcePipeHasMore() &&
                    drain_out.GetBatch().has_value()) &&
                  !drain_out.IsFinished()) {
                co_yield Violation(
                    "a drain must return SOURCE_PIPE_HAS_MORE with a batch, FINISHED, "
                    "BLOCKED or PIPE_YIELD");
                co_return;
              }
              if (drain_out.GetBatch().has_value()) {
                if (drain_out.IsFinished()) {
                  ++draining;
                }
                push = PushRequest{drain_id + 1, std::move(drain_out.GetBatch())};
                break;
              }

              ++draining;
            }

            if (stopped || (!push.has_value() && draining >= pipes_.size())) {
              co_yield OpResult<Traits>(OpOutput<Traits>::Finished());
              co_return;
            }
          }

          if (!push.has_value()) {
            continue;
          }

          // Push a (possibly null) input through pipe chain into sink.
          const std::size_t push_pipe_id = push->pipe_id;
          std::optional<typename Traits::Batch> input = std::move(push->input);

          bool push_done = false;
          for (std::size_t i = push_pipe_id; i < pipes_.size() && !push_done; ++i) {
            auto& pipe_fn = pipes_[i].first;

            while (true) {
              auto pipe_r = pipe_fn(Ctx(thread_id), thread_id, std::move(input));
              if (!pipe_r.ok()) {
                cancelled_.store(true);
                co_yield std::move(pipe_r);
                co_return;
              }
              auto& out = pipe_r.ValueOrDie();

              if (out.IsPipeYield()) {
                co_yield OpResult<Traits>(OpOutput<Traits>::PipeYield());

                auto back_r = pipe_fn(Ctx(thread_id), thread_id, std::nullopt);
                if (!back_r.ok()) {
                  cancelled_.store(true);
                  co_yield std::move(back_r);
                  co_return;
                }
                if (!back_r.ValueOrDie().IsPipeYieldBack()) {
                  co_yield Violation(
                      "a pipe re-entered after PIPE_YIELD must return PIPE_YIELD_BACK");
                  co_return;
                }
                co_yield OpResult<Traits>(OpOutput<Traits>::PipeYieldBack());
                input = std::nullopt;
                continue;
              }

              if (out.IsBlocked()) {
                co_yield std::move(pipe_r);
                input = std::nullopt;
                continue;
              }

              if (!out.IsPipeSinkNeedsMore() &&
                  !((out.IsPipeEven() || out.IsSourcePipeHasMore()) &&
                    out.GetBatch().has_value())) {
                co_yield Violation(
                    "a pipe must return PIPE_SINK_NEEDS_MORE, PIPE_EVEN or "
                    "SOURCE_PIPE_HAS_MORE with a batch, BLOCKED or PIPE_YIELD");
                co_return;
              }

              if (out.IsPipeEven() || out.IsSourcePipeHasMore()) {
                if (out.IsSourcePipeHasMore()) {
                  pipe_stack.push_back(i);
                }
                input = std::move(out.GetBatch());
                break;
              }

              co_yield OpResult<Traits>(OpOutput<Traits>::PipeSinkNeedsMore());
              push_done = true;
              break;
            }
          }

          if (push_done) {
            continue;
          }

          // Sink.
          while (true) {
            auto sink_r = sink_(Ctx(thread_id), thread_id, std::move(input));
            if (!sink_r.ok()) {
              cancelled_.store(true);
              co_yield std::move(sink_r);
              co_return;
            }
            auto& out = sink_r.ValueOrDie();
            if (!out.IsPipeSinkNeedsMore() && !out.IsBlocked()) {
              co_yield Violation("a sink must return PIPE_SINK_NEEDS_MORE or BLOCKED");
              co_return;
            }
            if (out.IsBlocked()) {
              co_yield std::move(sink_r);
              input = std::nullopt;
              continue;
            }

            co_yield std::move(sink_r);
            break;
          }
        }
      }

      OpResult<Traits> Violation(const char* message) {
        cancelled_.store(true);
        return detail::ProtocolViolation<Traits>(message);
      }

      std::size_t index_;
      PipelineSource<Traits> source_;
      std::vector<std::pair<PipelinePipe<Traits>, PipelineDrain<Traits>>> pipes_;
      PipelineSink<Traits> sink_;

      std::vector<detail::CoroLane<OpResult<Traits>, Traits>> lanes_;

      detail::SharedPipes<Traits>& shared_pipes_;
      std::atomic_bool& cancelled_;
    };

    Exec(const std::vector<typename Pipeline<Traits>::Channel>& channels,
         const std::vector<std::vector<bool>>& drains,
         std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources,
         SinkOp<Traits>* sink_op, std::size_t dop)
        : implicit_sources_(std::move(implicit_sources)),
          shared_pipes_(channels, dop),
          lanes_(dop),
          cancelled_(false) {
      channels_.reserve(channels.size());
      for (std::size_t index = 0; index < channels.size(); ++index) {
        channels_.emplace_back(index, channels[index], drains[index], sink_op, dop,
                               shared_pipes_, cancelled_);
      }
    }

    Result<Traits, TaskStatus> operator()(const TaskContext<Traits>& task_ctx,
                                          TaskId task_id) {
      // Checked here as well as in the coroutine: after an operator exception the
      // lane's coroutine is finished and must not be resumed.
      if (cancelled_.load()) {
        return Result<Traits, TaskStatus>(TaskStatus::Cancelled());
      }
      detail::CancelUnlessDismissed cancel_on_exception{cancelled_};
      const ThreadId thread_id = static_cast<ThreadId>(task_id);
      auto& lane = lanes_[thread_id];
      lane.task_ctx = &task_ctx;
      if (!lane.stepper) {
        lane.stepper = Run(thread_id);
      }
      auto result = lane.stepper.Next();
      cancel_on_exception.dismissed = true;
      return result;
    }

   private:
    using Stepper = detail::CoroStepper<Result<Traits, TaskStatus>>;

    const TaskContext<Traits>& Ctx(ThreadId thread_id) const {
      return *lanes_[thread_id].task_ctx;
    }

    Stepper Run(ThreadId thread_id) {
      std::vector<bool> finished(channels_.size(), false);
      std::vector<std::shared_ptr<Resumer>> resumers(channels_.size());
      std::optional<std::size_t> yielded_channel;
      // Reused across turns, so a turn that does not block allocates nothing.
      std::vector<std::shared_ptr<Resumer>> blocked_resumers;

      while (true) {
        if (cancelled_.load()) {
          co_yield Result<Traits, TaskStatus>(TaskStatus::Cancelled());
          continue;
        }

        bool all_finished = true;
        bool all_unfinished_blocked = true;
        blocked_resumers.clear();
        std::optional<Result<Traits, TaskStatus>> turn_status;

        // Resume the channel whose operator yielded before any other channel.
        const std::size_t first_channel =
            std::exchange(yielded_channel, std::nullopt).value_or(0);
        for (std::size_t channel_id = first_channel; channel_id < channels_.size();
             ++channel_id) {
          if (finished[channel_id]) {
            continue;
          }

          if (auto& resumer = resumers[channel_id]; resumer) {
            if (resumer->IsResumed()) {
              resumer.reset();
            } else {
              detail::AddResumer(blocked_resumers, resumer);
              all_finished = false;
              continue;
            }
          }

          // Another channel has output pending in a pipe this one shares: it goes first.
          if (!shared_pipes_.MayRun(channel_id, thread_id)) {
            all_finished = false;
            continue;
          }

          auto op_r = channels_[channel_id](Ctx(thread_id), thread_id);
          if (!op_r.ok()) {
            cancelled_.store(true);
            turn_status = Result<Traits, TaskStatus>(op_r.status());
            break;
          }

          auto& out = op_r.ValueOrDie();
          if (out.IsBlocked() && out.GetResumer() == nullptr) {
            auto violation = detail::ProtocolViolation<Traits>(
                "an operator returned BLOCKED without a resumer");
            cancelled_.store(true);
            turn_status = Result<Traits, TaskStatus>(violation.status());
            break;
          }

          if (out.IsFinished()) {
            assert(!out.GetBatch().has_value());
            finished[channel_id] = true;
          } else {
            all_finished = false;
          }

          if (out.IsBlocked()) {
            resumers[channel_id] = out.GetResumer();
            detail::AddResumer(blocked_resumers, resumers[channel_id]);
          } else {
            all_unfinished_blocked = false;
          }

          if (out.IsPipeYield()) {
            yielded_channel = channel_id;
            turn_status = Result<Traits, TaskStatus>(TaskStatus::Yield());
            break;
          }
          if (out.IsCancelled()) {
            cancelled_.store(true);
            turn_status = Result<Traits, TaskStatus>(TaskStatus::Cancelled());
            break;
          }

          if (!out.IsFinished() && !out.IsBlocked()) {
            turn_status = Result<Traits, TaskStatus>(TaskStatus::Continue());
            break;
          }
        }

        if (turn_status.has_value()) {
          co_yield std::move(*turn_status);
          continue;
        }

        if (all_finished) {
          co_yield Result<Traits, TaskStatus>(TaskStatus::Finished());
          continue;
        }

        if (all_unfinished_blocked && !blocked_resumers.empty()) {
          auto awaiter_r = Ctx(thread_id).awaiter_factory(std::move(blocked_resumers));
          if (!awaiter_r.ok()) {
            cancelled_.store(true);
            co_yield Result<Traits, TaskStatus>(awaiter_r.status());
            continue;
          }
          auto awaiter = std::move(awaiter_r).ValueOrDie();
          co_yield Result<Traits, TaskStatus>(TaskStatus::Blocked(std::move(awaiter)));
          continue;
        }

        co_yield Result<Traits, TaskStatus>(TaskStatus::Continue());
      }
    }

    std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources_;
    detail::SharedPipes<Traits> shared_pipes_;
    std::vector<Channel> channels_;
    std::vector<detail::CoroLane<Result<Traits, TaskStatus>, Traits>> lanes_;

    std::atomic_bool cancelled_;
  };

  std::string name_;
  std::size_t dop_;
  std::shared_ptr<Exec> exec_;
};

namespace detail {
template <PipelineBreaker Traits>
class PipelineCompiler;
}  // namespace detail

/// @brief A compiled pipelinexe (one executable stage).
///
/// A `Pipelinexe` ("pipelinexe") is a small-step, multiplexed runtime over one or more
/// channels (sources feeding the shared sink).
///
/// Notes:
/// - A pipelinexe may contain multiple channels feeding the same sink. This is useful for
///   union-all-like fan-in operators.
/// - A pipelinexe shares ownership of the implicit sources returned from
///   `PipeOp::ImplicitSource()` with the runtimes (and task groups) made from it.
/// - The pipes after a pipe whose implicit source roots a later pipelinexe run in both.
///   Such a pipe is drained only in the last pipelinexe it runs in (see `Drains`).
///
/// Pipelinexes are executed in sequence order by the host.
template <PipelineBreaker Traits>
class Pipelinexe {
 public:
  const std::string& Name() const noexcept { return name_; }

  std::size_t Dop() const noexcept { return dop_; }

  // Introspection helpers (primarily for unit tests / tooling).
  const std::vector<typename Pipeline<Traits>::Channel>& Channels() const noexcept {
    return channels_;
  }

  std::size_t NumImplicitSources() const noexcept {
    return implicit_sources_keepalive_.size();
  }

  /// @brief Whether this pipelinexe drains the pipe at `position` of channel `channel`
  /// (if the pipe has a drain). A pipe that also runs in a later pipelinexe is drained
  /// there instead, once all of its input has arrived.
  bool Drains(std::size_t channel, std::size_t position) const {
    return drains_.at(channel).at(position);
  }

  /// @brief Returns source-provided frontend/backend task groups for each channel source.
  std::vector<SourceExec<Traits>> SourceExecs() const {
    std::vector<SourceExec<Traits>> source_execs;
    source_execs.reserve(channels_.size());
    for (const auto& ch : channels_) {
      auto* src = ch.source_op;
      SourceExec<Traits> tasks;
      tasks.frontend = src->Frontend();
      tasks.backend = src->Backend();
      source_execs.push_back(std::move(tasks));
    }
    return source_execs;
  }

  /// @brief Returns the reference runtime that runs this pipelinexe.
  bp::PipeExec<Traits> PipeExec() const {
    return bp::PipeExec<Traits>(name_, channels_, drains_, implicit_sources_keepalive_,
                                sink_op_, dop_);
  }

  /// @brief Returns the coroutine-based runtime that runs this pipelinexe.
  bp::PipeExecCoro<Traits> PipeExecCoro() const {
    return bp::PipeExecCoro<Traits>(name_, channels_, drains_,
                                    implicit_sources_keepalive_, sink_op_, dop_);
  }

 private:
  Pipelinexe(std::string name, std::vector<typename Pipeline<Traits>::Channel> channels,
             std::vector<std::vector<bool>> drains,
             std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources_keepalive,
             SinkOp<Traits>* sink_op, std::size_t dop)
      : name_(std::move(name)),
        channels_(std::move(channels)),
        drains_(std::move(drains)),
        implicit_sources_keepalive_(std::move(implicit_sources_keepalive)),
        sink_op_(sink_op),
        dop_(dop) {}

  friend class detail::PipelineCompiler<Traits>;

  std::string name_;
  std::vector<typename Pipeline<Traits>::Channel> channels_;
  /// Per channel and pipe position: whether this pipelinexe drains the pipe.
  std::vector<std::vector<bool>> drains_;
  std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources_keepalive_;
  SinkOp<Traits>* sink_op_;
  std::size_t dop_;
};

/// @brief A compiled pipeline execution plan.
///
/// A `PipelineExec` contains:
/// - one `SinkExec` (sink frontend/backend task groups)
/// - an ordered sequence of Pipelinexes (`Pipelinexe`)
///
/// The host is responsible for orchestrating ordering between pipelinexes and the
/// source/sink frontend/backend task groups.
template <PipelineBreaker Traits>
class PipelineExec {
 public:
  const std::string& Name() const noexcept { return name_; }
  std::size_t Dop() const noexcept { return dop_; }

  const SinkExec<Traits>& Sink() const noexcept { return sink_; }
  const std::vector<Pipelinexe<Traits>>& Pipelinexes() const noexcept {
    return pipelinexes_;
  }

 private:
  PipelineExec(std::string name, SinkExec<Traits> sink,
               std::vector<Pipelinexe<Traits>> pipelinexes, std::size_t dop)
      : name_(std::move(name)),
        sink_(std::move(sink)),
        pipelinexes_(std::move(pipelinexes)),
        dop_(dop) {}

  friend class detail::PipelineCompiler<Traits>;

  std::string name_;

  SinkExec<Traits> sink_;
  std::vector<Pipelinexe<Traits>> pipelinexes_;

  std::size_t dop_;
};

namespace detail {

/// @brief Internal compiler that splits a `Pipeline` into an ordered list of
/// Pipelinexes (`Pipelinexe`).
///
/// Splitting rule:
/// - Only pipe implicit sources (`PipeOp::ImplicitSource()`) create pipelinexe
///   boundaries. A pipe's implicit source roots a new channel that continues with the
///   pipes after that pipe (in the first channel that lists it).
/// - That channel runs in a later pipelinexe than every channel that runs the pipe, so
///   the implicit source starts only once the pipe has seen all of its input, also when
///   several channels share the pipe. Pipelinexe 0 holds the pipeline's own channels;
///   each further one is one past the latest pipelinexe feeding any of its channels.
///
/// Note:
/// - `SinkOp::ImplicitSource()` is intentionally not used by this compiler. It is a
///   host-orchestration hook for chaining a sink's output into a subsequent pipeline
///   stage (for example, an aggregation sink emitting group-by results).
template <PipelineBreaker Traits>
class PipelineCompiler {
 public:
  PipelineCompiler(const Pipeline<Traits>& pipeline, std::size_t dop)
      : pipeline_(pipeline), dop_(dop) {}

  PipelineExec<Traits> Compile() && {
    if (dop_ == 0) {
      Fail("dop must be at least 1");
    }
    if (pipeline_.Sink() == nullptr) {
      Fail("the pipeline has no sink");
    }
    CollectChannels();
    AssignStages();
    auto pipelinexes = BuildPipelinexes();

    SinkExec<Traits> sink;
    sink.frontend = pipeline_.Sink()->Frontend();
    sink.backend = pipeline_.Sink()->Backend();

    return PipelineExec<Traits>(pipeline_.Name(), std::move(sink), std::move(pipelinexes),
                                dop_);
  }

 private:
  struct CompiledChannel {
    typename Pipeline<Traits>::Channel channel;
    /// The implicit source a derived channel is rooted at (null for the pipeline's own).
    std::shared_ptr<SourceOp<Traits>> implicit_source;
    /// The channels that run the pipe whose implicit source roots this channel.
    std::vector<std::size_t> feeders;
    std::size_t stage = 0;
  };

  [[noreturn]] void Fail(const std::string& what) const {
    throw std::invalid_argument("pipeline '" + pipeline_.Name() + "': " + what);
  }

  /// Collects the pipeline's channels, then one channel per implicit source.
  ///
  /// Channels may share pipes (fan-in) but not sources. Channels that share a pipe
  /// must share every pipe after it: the pipe's output, its drain and its implicit
  /// source all continue down one chain (see `SharedPipes`).
  void CollectChannels() {
    std::unordered_set<SourceOp<Traits>*> sources;
    // Every pipe seen so far: the first channel it appears in, and what follows it.
    std::unordered_map<PipeOp<Traits>*,
                       std::pair<std::size_t, std::vector<PipeOp<Traits>*>>>
        tails;
    for (std::size_t index = 0; index < pipeline_.Channels().size(); ++index) {
      const auto& channel = pipeline_.Channels()[index];
      const auto where = "channel " + std::to_string(index);
      if (channel.source_op == nullptr) {
        Fail(where + " has no source");
      }
      if (!sources.insert(channel.source_op).second) {
        Fail("source '" + channel.source_op->Name() +
             "' feeds more than one channel; every channel needs its own source");
      }
      const auto& pipes = channel.pipe_ops;
      for (std::size_t position = 0; position < pipes.size(); ++position) {
        auto* pipe = pipes[position];
        if (pipe == nullptr) {
          Fail(where + " has a null pipe");
        }
        std::vector<PipeOp<Traits>*> tail(pipes.begin() + position + 1, pipes.end());
        auto [it, inserted] = tails.emplace(pipe, std::make_pair(index, tail));
        if (inserted) {
          continue;
        }
        if (it->second.first == index) {
          Fail("pipe '" + pipe->Name() + "' appears twice in " + where);
        }
        if (it->second.second != tail) {
          Fail("pipe '" + pipe->Name() + "' is followed by different pipes in channel " +
               std::to_string(it->second.first) + " and " + where +
               "; channels that share a pipe must share every pipe after it");
        }
      }
      channels_.push_back(CompiledChannel{channel, nullptr, {}});
    }

    // Derived channels are appended as they are found, and walked too. A pipe's
    // implicit source is asked for once.
    std::unordered_map<PipeOp<Traits>*, std::optional<std::size_t>> channel_of_pipe;
    for (std::size_t index = 0; index < channels_.size(); ++index) {
      const auto pipes = channels_[index].channel.pipe_ops;  // channels_ may grow
      for (std::size_t position = 0; position < pipes.size(); ++position) {
        auto it = channel_of_pipe.find(pipes[position]);
        if (it == channel_of_pipe.end()) {
          std::optional<std::size_t> target;
          if (auto owned = pipes[position]->ImplicitSource(); owned) {
            std::shared_ptr<SourceOp<Traits>> implicit_source(std::move(owned));
            if (!sources.insert(implicit_source.get()).second) {
              Fail("source '" + implicit_source->Name() +
                   "' feeds more than one channel; every channel needs its own source");
            }
            typename Pipeline<Traits>::Channel derived{
                implicit_source.get(),
                std::vector<PipeOp<Traits>*>(pipes.begin() + position + 1, pipes.end())};
            channels_.push_back(
                CompiledChannel{std::move(derived), std::move(implicit_source), {}});
            target = channels_.size() - 1;
          }
          it = channel_of_pipe.emplace(pipes[position], target).first;
        }
        if (it->second.has_value()) {
          channels_[*it->second].feeders.push_back(index);
        }
      }
    }
  }

  /// Longest path: a channel's stage is one past its latest feeder's. Relaxation
  /// settles within one round per channel unless the feeding relation has a cycle.
  void AssignStages() {
    for (std::size_t rounds = 0;; ++rounds) {
      bool changed = false;
      for (auto& target : channels_) {
        for (auto feeder : target.feeders) {
          if (target.stage <= channels_[feeder].stage) {
            target.stage = channels_[feeder].stage + 1;
            changed = true;
          }
        }
      }
      if (!changed) {
        return;
      }
      // Unreachable while every pipe appears once (derived channels are suffixes of
      // the pipeline's own), but a cycle must never spin forever.
      if (rounds >= channels_.size()) {
        Fail("the implicit sources form a cycle");
      }
    }
  }

  std::vector<Pipelinexe<Traits>> BuildPipelinexes() {
    // A pipe that runs in several stages is drained in the last of them: draining it
    // earlier would end its stream while more input is still to come.
    std::unordered_map<PipeOp<Traits>*, std::size_t> last_stage;
    for (const auto& compiled : channels_) {
      for (auto* pipe : compiled.channel.pipe_ops) {
        auto& last = last_stage[pipe];
        last = std::max(last, compiled.stage);
      }
    }

    struct Stage {
      std::vector<std::shared_ptr<SourceOp<Traits>>> implicit_sources;
      std::vector<typename Pipeline<Traits>::Channel> channels;
      std::vector<std::vector<bool>> drains;
    };
    std::map<std::size_t, Stage> stages;
    for (auto& compiled : channels_) {
      auto& stage = stages[compiled.stage];
      if (compiled.implicit_source != nullptr) {
        stage.implicit_sources.push_back(std::move(compiled.implicit_source));
      }
      auto& drains = stage.drains.emplace_back();
      for (auto* pipe : compiled.channel.pipe_ops) {
        drains.push_back(last_stage[pipe] == compiled.stage);
      }
      stage.channels.push_back(std::move(compiled.channel));
    }

    std::vector<Pipelinexe<Traits>> pipelinexes;
    pipelinexes.reserve(stages.size());
    for (auto& [id, stage] : stages) {
      auto name = "pipelinexe" + std::to_string(id) + "(" + pipeline_.Name() + ")";
      pipelinexes.push_back(Pipelinexe<Traits>(
          std::move(name), std::move(stage.channels), std::move(stage.drains),
          std::move(stage.implicit_sources), pipeline_.Sink(), dop_));
    }
    return pipelinexes;
  }

  const Pipeline<Traits>& pipeline_;
  std::size_t dop_;
  std::vector<CompiledChannel> channels_;
};

}  // namespace detail

/// @brief Compile a `Pipeline` into a `PipelineExec` plan.
///
/// The compiled plan:
/// - collects source and sink frontend/backend task groups (as opaque units for the host)
/// - splits the pipeline into an ordered list of pipelinexes on
///   `PipeOp::ImplicitSource()`; a pipelinexe reading an implicit source comes after
///   every pipelinexe with a channel that runs the pipe producing it
/// - owns implicit sources returned from `PipeOp::ImplicitSource()` to keep them alive
///
/// This function does not call `SinkOp::ImplicitSource()`.
///
/// Channels may share pipes (fan-in): the runtimes keep each lane's calls into a shared
/// pipe well-formed and drain it once, after all of its inputs (see
/// `detail::SharedPipes`). The pipes after a pipe with an implicit source run in more
/// than one pipelinexe; each is drained only in the last of them
/// (`Pipelinexe::Drains`).
///
/// @throws std::invalid_argument if `dop` is 0; if the sink, a source or a pipe is
/// null; if one source operator feeds more than one channel (implicit sources
/// included); if a pipe appears twice in one channel; or if channels sharing a pipe
/// continue with different pipes after it.
template <PipelineBreaker Traits>
PipelineExec<Traits> Compile(const Pipeline<Traits>& pipeline, std::size_t dop) {
  return detail::PipelineCompiler<Traits>(pipeline, dop).Compile();
}

}  // namespace bp
