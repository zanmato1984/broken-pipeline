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

/// @file cancel_on_drop.h
///
/// @brief Cancels a task group when its scheduler handle goes away.

#include <memory>
#include <utility>

namespace bp::schedule::detail {

class GroupCancellation;

/// @brief Cancels a task group when destroyed or assigned over.
///
/// The schedulers' `TaskGroupHandle`s declare it as their last member, so that it runs
/// before the rest of the handle is destroyed: a group that nobody can wait for any more
/// is cancelled instead of running on, or blocking the handle's destructor, forever.
/// Handles whose `future` waits for the group when released (`NaiveParallelScheduler`'s
/// and `ParallelCoroScheduler`'s) also assign it first when assigned over. Cancelling a
/// group that already finished has no effect.
class CancelOnDrop {
 public:
  CancelOnDrop() = default;
  explicit CancelOnDrop(std::shared_ptr<GroupCancellation> cancellation)
      : cancellation_(std::move(cancellation)) {}

  CancelOnDrop(const CancelOnDrop&) = delete;
  CancelOnDrop& operator=(const CancelOnDrop&) = delete;
  CancelOnDrop(CancelOnDrop&& other) noexcept = default;
  CancelOnDrop& operator=(CancelOnDrop&& other) noexcept {
    if (this != &other) {
      Cancel();
      cancellation_ = std::move(other.cancellation_);
    }
    return *this;
  }

  ~CancelOnDrop() { Cancel(); }

 private:
  /// Defined in the schedule library, where `GroupCancellation` is complete.
  void Cancel() noexcept;

  std::shared_ptr<GroupCancellation> cancellation_;
};

}  // namespace bp::schedule::detail
