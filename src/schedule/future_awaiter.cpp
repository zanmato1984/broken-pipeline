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

#include <broken_pipeline/schedule/detail/future_awaiter.h>

#include <cstddef>
#include <future>
#include <mutex>
#include <utility>

namespace bp::schedule::detail {

FutureAwaiter::FutureAwaiter(std::size_t num_readies,
                             std::vector<std::shared_ptr<Resumer>> resumers,
                             std::shared_ptr<folly::Promise<folly::Unit>> promise,
                             Future future)
    : num_readies_(num_readies),
      resumers_(std::move(resumers)),
      promise_(std::move(promise)),
      future_(std::move(future)) {}

Result<std::shared_ptr<FutureAwaiter>> FutureAwaiter::MakeFutureAwaiter(
    std::size_t num_readies, std::vector<std::shared_ptr<Resumer>> resumers) {
  if (resumers.empty()) {
    return Status::Invalid("FutureAwaiter: empty resumers");
  }
  if (num_readies == 0) {
    return Status::Invalid("FutureAwaiter: num_readies must be > 0");
  }

  auto [p, f] = folly::makePromiseContract<folly::Unit>();
  auto promise = std::make_shared<folly::Promise<folly::Unit>>(std::move(p));

  auto awaiter = std::shared_ptr<FutureAwaiter>(new FutureAwaiter(
      num_readies, std::move(resumers), std::move(promise), std::move(f)));

  for (auto& resumer : awaiter->resumers_) {
    auto casted = std::dynamic_pointer_cast<CallbackResumer>(resumer);
    if (casted == nullptr) {
      return Status::Invalid("FutureAwaiter: unexpected resumer type");
    }
    // Weak: resumers must not keep their awaiter alive (that would be a cycle, leaked
    // whenever a resumer never fires). Whoever waits on the awaiter owns it. The
    // awaiter is also the callback's owner, so the resumer drops the callback once the
    // awaiter is gone.
    casted->AddCallback(
        [weak = std::weak_ptr<FutureAwaiter>(awaiter)]() {
          if (auto awaiter = weak.lock()) {
            awaiter->OnResumed();
          }
        },
        awaiter);
  }

  return awaiter;
}

void FutureAwaiter::OnResumed() {
  std::unique_lock<std::mutex> lock(mutex_);
  readies_++;
  if (readies_ >= num_readies_) {
    Fulfill(lock);
  }
}

void FutureAwaiter::Interrupt() {
  std::unique_lock<std::mutex> lock(mutex_);
  Fulfill(lock);
}

void FutureAwaiter::Fulfill(std::unique_lock<std::mutex>& lock) {
  auto to_set = std::exchange(promise_, nullptr);
  lock.unlock();
  if (to_set != nullptr) {
    try {
      to_set->setValue();
    } catch (const std::exception&) {
    }
  }
}

}  // namespace bp::schedule::detail
