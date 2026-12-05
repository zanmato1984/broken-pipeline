# Copyright 2026 Rossi Sun
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Benchmarks. The core one needs no Apache Arrow, Folly or GoogleTest.
find_package(Threads REQUIRED)

add_executable(broken-pipeline-step-overhead step_overhead.cpp)
target_link_libraries(broken-pipeline-step-overhead
  PRIVATE broken_pipeline::broken_pipeline Threads::Threads)

# The schedulers' own cost needs the schedule library (Apache Arrow, Folly).
if(BROKEN_PIPELINE_BUILD_SCHEDULE)
  add_executable(broken-pipeline-scheduler-overhead scheduler_overhead.cpp)
  target_link_libraries(broken-pipeline-scheduler-overhead
    PRIVATE broken_pipeline::schedule)
endif()
