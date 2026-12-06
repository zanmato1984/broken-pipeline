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

/// @file resume_callbacks.h
///
/// @brief The callbacks a resumer runs once when it is resumed.

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace bp::schedule::detail {

/// @brief Callbacks run once, when their resumer is resumed.
///
/// A callback may be registered on behalf of an owner (the awaiter it notifies). Once
/// the owner is gone the callback can never matter, and it is dropped. This bounds the
/// callbacks of a resumer that stays pending while its task blocks again and again:
/// `PipeExec` hands every still-pending resumer of a lane to each new awaiter, so
/// without this a resumer would keep one callback per block until it fires.
///
/// The awaiters' callbacks (those with an owner) run first, then the others: the
/// awaiters wake parked tasks, which the schedulers rely on, so their wake-ups neither
/// wait for other code, which may be slow, nor depend on it not throwing. Every
/// callback is called even if an earlier one throws; then the first exception is
/// rethrown, on the thread that resumed.
class ResumeCallbacks {
 public:
  using Callback = std::function<void()>;

  /// @brief Registers `cb`, unless the callbacks already ran: then returns false and
  /// the caller runs `cb` itself.
  ///
  /// `owner`, if set, is what `cb` notifies; `cb` is dropped once `owner` expires.
  bool Add(Callback cb, std::weak_ptr<const void> owner = {}) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (Fired()) {
      return false;
    }
    // Pruning walks every entry, so it runs only once the list doubled since the last
    // one: amortized O(1) per registration.
    if (entries_.size() >= prune_at_) {
      entries_.erase(std::remove_if(entries_.begin(), entries_.end(),
                                    [](const Entry& entry) {
                                      return entry.owned && entry.owner.expired();
                                    }),
                     entries_.end());
      prune_at_ = std::max(kMinPruneAt, 2 * entries_.size());
    }
    const bool owned = !owner.expired();
    entries_.push_back(Entry{std::move(cb), std::move(owner), owned});
    return true;
  }

  /// @brief Marks the callbacks as run and runs those still wanted, once: the
  /// awaiters' first, then the others, each in the order registered. Every callback is
  /// called even if an earlier one throws; then the first exception is rethrown.
  void Fire() {
    std::vector<Entry> entries;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (Fired()) {
        return;
      }
      fired_.store(true, std::memory_order_release);
      entries.swap(entries_);
    }
    std::exception_ptr first_exception;
    for (const bool owned : {true, false}) {
      for (auto& entry : entries) {
        if (entry.owned != owned || !entry.cb || (owned && entry.owner.expired())) {
          continue;
        }
        try {
          entry.cb();
        } catch (...) {
          if (!first_exception) {
            first_exception = std::current_exception();
          }
        }
      }
    }
    if (first_exception) {
      std::rethrow_exception(first_exception);
    }
  }

  /// @brief Whether `Fire()` was called. Lock-free.
  bool Fired() const { return fired_.load(std::memory_order_acquire); }

  /// @brief How many callbacks are registered and not yet run (for tests).
  std::size_t NumPending() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return entries_.size();
  }

 private:
  static constexpr std::size_t kMinPruneAt = 16;

  struct Entry {
    Callback cb;
    std::weak_ptr<const void> owner;
    bool owned;
  };

  mutable std::mutex mutex_;
  std::atomic_bool fired_{false};
  std::vector<Entry> entries_;
  std::size_t prune_at_ = kMinPruneAt;
};

}  // namespace bp::schedule::detail
