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

#include <broken_pipeline/schedule/detail/cancel_on_drop.h>

#include <broken_pipeline/schedule/detail/task_group_runtime.h>

namespace bp::schedule::detail {

void CancelOnDrop::Cancel() noexcept {
  if (auto cancellation = std::move(cancellation_)) {
    cancellation->Cancel();
  }
}

}  // namespace bp::schedule::detail
