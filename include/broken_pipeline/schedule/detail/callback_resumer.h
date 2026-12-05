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

/// @file callback_resumer.h
///
/// @brief Resumer implementation for schedulers.
///
/// `CallbackResumer` provides a thread-safe, callback-based implementation of
/// `bp::Resumer` suitable for both blocking and async schedulers.

#include <broken_pipeline/schedule/detail/resume_callbacks.h>
#include <broken_pipeline/task.h>

#include <cstddef>
#include <functional>
#include <memory>
#include <utility>

namespace bp::schedule::detail {

/// @brief Resumer that executes callbacks exactly once on first resume.
///
/// - `Resume()` is idempotent and triggers all registered callbacks once.
/// - `AddCallback()` registers a callback to fire on resume (or runs it
///   immediately if the resumer already fired).
/// - `IsResumed()` is a lock-free readiness check.
///
/// This class is the concrete resumer primitive used by schedulers.
class CallbackResumer : public bp::Resumer {
 public:
  using Callback = ResumeCallbacks::Callback;

  /// @brief Marks the resumer resumed and runs its callbacks, once: those of the
  /// awaiters first (which wake their tasks), then the others. Every callback is called
  /// even if one throws; then the first exception is rethrown.
  void Resume() override { callbacks_.Fire(); }

  bool IsResumed() const override { return callbacks_.Fired(); }

  /// @brief Registers `cb` to run when the resumer is resumed, or runs it at once on
  /// the caller's thread if it already was.
  ///
  /// `owner`, if set, is the awaiter `cb` notifies: `cb` runs before the callbacks
  /// registered without one, and is dropped once `owner` is gone, so a resumer that
  /// stays pending does not collect callbacks of awaiters that no longer exist.
  void AddCallback(Callback cb, std::weak_ptr<const void> owner = {}) {
    if (!callbacks_.Add(cb, std::move(owner)) && cb) {
      cb();
    }
  }

  /// @brief Callbacks registered and not yet run (for tests).
  std::size_t NumPendingCallbacks() const { return callbacks_.NumPending(); }

 private:
  ResumeCallbacks callbacks_;
};

}  // namespace bp::schedule::detail
