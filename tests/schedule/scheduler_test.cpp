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

#include <broken_pipeline/schedule/traits.h>

#include <broken_pipeline/schedule/async_dual_pool_scheduler.h>
#include <broken_pipeline/schedule/detail/callback_resumer.h>
#include <broken_pipeline/schedule/detail/coro_resumer.h>
#include <broken_pipeline/schedule/detail/single_thread_resumer.h>
#include <broken_pipeline/schedule/naive_parallel_scheduler.h>
#include <broken_pipeline/schedule/parallel_coro_scheduler.h>
#include <broken_pipeline/schedule/run_pipeline.h>
#include <broken_pipeline/schedule/sequential_coro_scheduler.h>

#include <arrow/record_batch.h>
#include <arrow/testing/gtest_util.h>
#include <arrow/type.h>

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

namespace bp::schedule::test {

namespace {

constexpr std::size_t kCpuThreadPoolSize = 4;
constexpr std::size_t kIoThreadPoolSize = 2;
constexpr auto kTinySleep = std::chrono::milliseconds(10);
constexpr auto kShortSleep = std::chrono::milliseconds(50);

struct AsyncDualPoolSchedulerHolder {
  folly::CPUThreadPoolExecutor cpu_executor{kCpuThreadPoolSize};
  folly::IOThreadPoolExecutor io_executor{kIoThreadPoolSize};
  AsyncDualPoolScheduler scheduler{&cpu_executor, &io_executor};
};

struct NaiveParallelSchedulerHolder {
  NaiveParallelScheduler scheduler;
};

struct ParallelCoroSchedulerHolder {
  ParallelCoroScheduler scheduler;
};

struct SequentialCoroSchedulerHolder {
  SequentialCoroScheduler scheduler;
};

template <typename SchedulerHolder>
class ScheduleTest : public ::testing::Test {
 protected:
  Result<TaskStatus> ScheduleTask(Task task, std::size_t num_tasks,
                                  std::optional<Continuation> cont = std::nullopt) {
    TaskGroup task_group("ScheduleTest", std::move(task), num_tasks, std::move(cont));
    SchedulerHolder holder;
    auto task_ctx = holder.scheduler.MakeTaskContext();
    auto handle = holder.scheduler.ScheduleTaskGroup(task_group, std::move(task_ctx));
    return holder.scheduler.WaitTaskGroup(handle);
  }
};

using SchedulerTypes =
    ::testing::Types<AsyncDualPoolSchedulerHolder, NaiveParallelSchedulerHolder,
                     ParallelCoroSchedulerHolder, SequentialCoroSchedulerHolder>;

/// Names each typed test after its scheduler, as in `ScheduleTest/AsyncDualPool.X`, so
/// that a filter can select the schedulers to run (the sanitizer CI does).
struct SchedulerNames {
  template <typename SchedulerHolder>
  static std::string GetName(int) {
    if constexpr (std::is_same_v<SchedulerHolder, AsyncDualPoolSchedulerHolder>) {
      return "AsyncDualPool";
    } else if constexpr (std::is_same_v<SchedulerHolder, NaiveParallelSchedulerHolder>) {
      return "NaiveParallel";
    } else if constexpr (std::is_same_v<SchedulerHolder, ParallelCoroSchedulerHolder>) {
      return "ParallelCoro";
    } else {
      static_assert(std::is_same_v<SchedulerHolder, SequentialCoroSchedulerHolder>);
      return "SequentialCoro";
    }
  }
};
TYPED_TEST_SUITE(ScheduleTest, SchedulerTypes, SchedulerNames);

}  // namespace

TYPED_TEST(ScheduleTest, EmptyTask) {
  Task task("Task", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });

  auto result = this->ScheduleTask(std::move(task), 4);
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
}

TYPED_TEST(ScheduleTest, EmptyTaskWithEmptyCont) {
  Task task("Task", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });
  Continuation cont("Cont", [](const TaskContext&) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });

  auto result = this->ScheduleTask(std::move(task), 4, std::move(cont));
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
}

TYPED_TEST(ScheduleTest, ContAfterTask) {
  std::atomic<std::size_t> counter = 0, cont_saw = 0;
  constexpr std::size_t num_tasks = 32;

  Task task("Task", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    std::this_thread::sleep_for(kTinySleep);
    counter++;
    return TaskStatus::Finished();
  });

  Continuation cont("Cont", [&](const TaskContext&) -> Result<TaskStatus> {
    cont_saw = counter.load();
    return TaskStatus::Finished();
  });

  auto result = this->ScheduleTask(std::move(task), num_tasks, std::move(cont));
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
  ASSERT_EQ(cont_saw, num_tasks);
}

TYPED_TEST(ScheduleTest, EndlessTaskExternalFinish) {
  std::atomic_bool finished = false;

  Task task("Task", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    if (!finished.load()) {
      std::this_thread::sleep_for(kTinySleep);
      return TaskStatus::Continue();
    }
    return TaskStatus::Finished();
  });

  auto finish_future = std::async(std::launch::async, [&]() {
    std::this_thread::sleep_for(kShortSleep);
    finished = true;
  });

  auto result = this->ScheduleTask(std::move(task), 4);
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
  finish_future.get();
}

TYPED_TEST(ScheduleTest, YieldTask) {
  constexpr std::size_t num_tasks = kCpuThreadPoolSize * 4;
  std::mutex cpu_thread_ids_mutex, io_thread_ids_mutex;
  std::unordered_set<std::thread::id> cpu_thread_ids, io_thread_ids;
  // Not vector<bool>: task instances write their own elements concurrently.
  std::vector<char> task_yielded(num_tasks, 0);

  Task task("YieldTask", [&](const TaskContext&, TaskId task_id) -> Result<TaskStatus> {
    std::this_thread::sleep_for(kTinySleep);
    if (!task_yielded[task_id]) {
      task_yielded[task_id] = 1;
      {
        std::lock_guard<std::mutex> lock(cpu_thread_ids_mutex);
        cpu_thread_ids.insert(std::this_thread::get_id());
      }
      return TaskStatus::Yield();
    }
    {
      std::lock_guard<std::mutex> lock(io_thread_ids_mutex);
      io_thread_ids.insert(std::this_thread::get_id());
    }
    return TaskStatus::Finished();
  });

  auto result = this->ScheduleTask(std::move(task), num_tasks);
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
  EXPECT_EQ(std::count(task_yielded.begin(), task_yielded.end(), 1),
            static_cast<std::ptrdiff_t>(num_tasks));
  if constexpr (std::is_same_v<TypeParam, AsyncDualPoolSchedulerHolder>) {
    // The step after a yield runs on the IO pool, the others on the CPU pool.
    for (const auto& id : io_thread_ids) {
      EXPECT_EQ(cpu_thread_ids.count(id), 0u);
    }
  }
}

TYPED_TEST(ScheduleTest, BlockedTask) {
  constexpr std::size_t num_tasks = 32;
  std::atomic<std::size_t> counter = 0;
  std::vector<std::shared_ptr<Resumer>> resumers(num_tasks);
  std::atomic<std::size_t> num_resumers_set = 0;

  Task blocked_task(
      "BlockedTask",
      [&](const TaskContext& task_ctx, TaskId task_id) -> Result<TaskStatus> {
        if (resumers[task_id] == nullptr) {
          ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
          std::vector<std::shared_ptr<Resumer>> one{resumer};
          ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory(std::move(one)));
          resumers[task_id] = std::move(resumer);
          num_resumers_set++;
          return TaskStatus::Blocked(std::move(awaiter));
        }
        counter++;
        return TaskStatus::Finished();
      });

  Task resumer_task("ResumerTask",
                    [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
                      if (num_resumers_set != num_tasks) {
                        std::this_thread::sleep_for(kTinySleep);
                        return TaskStatus::Continue();
                      }
                      std::this_thread::sleep_for(kShortSleep);
                      for (auto& resumer : resumers) {
                        if (resumer == nullptr) {
                          return Status::UnknownError("BlockedTask: missing resumer");
                        }
                        resumer->Resume();
                      }
                      return TaskStatus::Finished();
                    },
                    {TaskHint::Type::IO});

  auto blocked_task_future = std::async(std::launch::async, [&]() -> Result<TaskStatus> {
    return this->ScheduleTask(std::move(blocked_task), num_tasks);
  });

  auto resumer_task_future = std::async(std::launch::async, [&]() -> Result<TaskStatus> {
    return this->ScheduleTask(std::move(resumer_task), 1);
  });

  {
    auto result = blocked_task_future.get();
    ASSERT_OK(result);
    ASSERT_TRUE(result->IsFinished()) << result->ToString();
    ASSERT_EQ(counter, num_tasks);
  }
  {
    auto result = resumer_task_future.get();
    ASSERT_OK(result);
    ASSERT_TRUE(result->IsFinished()) << result->ToString();
    ASSERT_EQ(counter, num_tasks);
  }
}

TYPED_TEST(ScheduleTest, BlockedTaskResumerErrorNotify) {
  constexpr std::size_t num_tasks = 32;
  std::atomic<std::size_t> counter = 0;

  std::mutex resumers_mutex;
  std::vector<std::shared_ptr<Resumer>> resumers(num_tasks);
  std::atomic<std::size_t> num_resumers_set = 0;
  std::atomic_bool resumer_task_errored = false;
  std::atomic_bool unblock_requested = false;

  Task blocked_task(
      "BlockedTask",
      [&](const TaskContext& task_ctx, TaskId task_id) -> Result<TaskStatus> {
        {
          std::lock_guard<std::mutex> lock(resumers_mutex);
          if (resumers[task_id] == nullptr) {
            ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
            std::vector<std::shared_ptr<Resumer>> one{resumer};
            ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory(std::move(one)));
            resumers[task_id] = resumer;
            num_resumers_set++;
            if (unblock_requested.load() && !resumer->IsResumed()) {
              resumer->Resume();
            }
            return TaskStatus::Blocked(std::move(awaiter));
          }
        }
        if (!resumer_task_errored.load()) {
          return Status::UnknownError("Blocked task resumed before resumer task errored");
        }
        counter++;
        return TaskStatus::Finished();
      });

  Task resumer_task("ResumerTask",
                    [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
                      if (num_resumers_set != num_tasks) {
                        std::this_thread::sleep_for(kTinySleep);
                        return TaskStatus::Continue();
                      }
                      resumer_task_errored = true;
                      return Status::UnknownError("ResumerTaskError");
                    },
                    {TaskHint::Type::IO});

  auto blocked_task_future = std::async(std::launch::async, [&]() -> Result<TaskStatus> {
    return this->ScheduleTask(std::move(blocked_task), num_tasks);
  });

  auto resumer_task_future = std::async(std::launch::async, [&]() -> Result<TaskStatus> {
    return this->ScheduleTask(std::move(resumer_task), 1);
  });

  // Unblock after the resumer task errors (emulates notify-finish behavior).
  auto unblock_future = std::async(std::launch::async, [&]() -> Status {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!resumer_task_errored.load()) {
      if (std::chrono::steady_clock::now() > deadline) {
        unblock_requested = true;
        std::vector<std::shared_ptr<Resumer>> snapshot;
        {
          std::lock_guard<std::mutex> lock(resumers_mutex);
          snapshot = resumers;
        }
        for (auto& resumer : snapshot) {
          if (resumer != nullptr && !resumer->IsResumed()) {
            resumer->Resume();
          }
        }
        return Status::UnknownError("Timed out waiting for resumer task error");
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    unblock_requested = true;
    std::vector<std::shared_ptr<Resumer>> snapshot;
    {
      std::lock_guard<std::mutex> lock(resumers_mutex);
      snapshot = resumers;
    }
    for (auto& resumer : snapshot) {
      if (resumer == nullptr) {
        return Status::UnknownError("Unexpected null resumer");
      }
      if (!resumer->IsResumed()) {
        resumer->Resume();
      }
    }
    return Status::OK();
  });

  ASSERT_OK(unblock_future.get());

  {
    auto result = blocked_task_future.get();
    ASSERT_OK(result);
    ASSERT_TRUE(result->IsFinished()) << result->ToString();
    ASSERT_EQ(counter, num_tasks);
  }
  {
    auto result = resumer_task_future.get();
    ASSERT_FALSE(result.ok());
    ASSERT_EQ(result.status().message(), "ResumerTaskError");
  }
}

TYPED_TEST(ScheduleTest, ErrorAndCancel) {
  constexpr std::size_t num_errors = 4;
  constexpr std::size_t num_tasks = 32;
  std::atomic<int> error_counts = -1;

  Task task("Task", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    if (error_counts < 0) {
      std::this_thread::sleep_for(kTinySleep);
      return TaskStatus::Continue();
    }
    if (error_counts++ < static_cast<int>(num_errors)) {
      return Status::UnknownError("42");
    }
    return TaskStatus::Cancelled();
  });

  auto kickoff = std::async(std::launch::async, [&]() {
    std::this_thread::sleep_for(kShortSleep);
    error_counts = 0;
  });

  auto result = this->ScheduleTask(std::move(task), num_tasks);
  ASSERT_FALSE(result.ok());
  ASSERT_EQ(result.status().message(), "42");
  kickoff.get();
}

namespace {

/// Resumes resumers from its own thread, so that resumption races with suspension.
class BackgroundResumer {
 public:
  BackgroundResumer() : thread_([this] { Run(); }) {}
  ~BackgroundResumer() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      stop_ = true;
    }
    cv_.notify_one();
    thread_.join();
  }

  void Resume(std::shared_ptr<Resumer> resumer) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      queue_.push_back(std::move(resumer));
    }
    cv_.notify_one();
  }

 private:
  void Run() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
      cv_.wait(lock, [&] { return stop_ || !queue_.empty(); });
      if (queue_.empty()) {
        return;
      }
      auto resumer = std::move(queue_.front());
      queue_.pop_front();
      lock.unlock();
      resumer->Resume();
      lock.lock();
    }
  }

  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<std::shared_ptr<Resumer>> queue_;
  bool stop_ = false;
  std::thread thread_;
};

Result<std::pair<std::shared_ptr<Resumer>, TaskStatus>> BlockOnNewResumer(
    const TaskContext& task_ctx) {
  ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
  ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory({resumer}));
  return std::make_pair(std::move(resumer), TaskStatus::Blocked(std::move(awaiter)));
}

}  // namespace

// Regression: a scheduler must count a task instance as done exactly once, even when a
// resumer fires while the instance is still suspending. Every instance blocks many
// times; the continuation must still run after all of them, exactly once.
TYPED_TEST(ScheduleTest, BlockedTasksResumedConcurrently) {
  constexpr std::size_t num_tasks = 16;
  constexpr int num_blocks = 50;
  BackgroundResumer background;
  std::vector<int> blocks(num_tasks, 0);
  std::atomic<std::size_t> finished = 0, cont_saw = 0, cont_runs = 0;

  Task task("Task",
            [&](const TaskContext& task_ctx, TaskId task_id) -> Result<TaskStatus> {
              if (blocks[task_id]++ < num_blocks) {
                ARROW_ASSIGN_OR_RAISE(auto blocked, BlockOnNewResumer(task_ctx));
                background.Resume(std::move(blocked.first));
                return std::move(blocked.second);
              }
              finished++;
              return TaskStatus::Finished();
            });
  Continuation cont("Cont", [&](const TaskContext&) -> Result<TaskStatus> {
    cont_saw = finished.load();
    cont_runs++;
    return TaskStatus::Finished();
  });

  auto result = this->ScheduleTask(std::move(task), num_tasks, std::move(cont));
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
  EXPECT_EQ(cont_saw, num_tasks);
  EXPECT_EQ(cont_runs, 1u);
}

// An error cancels the group: siblings blocked on resumers that nobody will resume are
// woken, and none of them runs again.
TYPED_TEST(ScheduleTest, ErrorWakesBlockedSiblings) {
  constexpr std::size_t num_tasks = 8;
  std::mutex mutex;
  std::vector<std::shared_ptr<Resumer>> resumers;
  std::vector<int> calls(num_tasks, 0);
  bool hung = false;

  Task task("Task",
            [&](const TaskContext& task_ctx, TaskId task_id) -> Result<TaskStatus> {
              std::lock_guard<std::mutex> lock(mutex);
              ++calls[task_id];
              if (hung) {
                return TaskStatus::Finished();
              }
              if (task_id == 0) {
                if (resumers.size() < num_tasks - 1) {
                  return TaskStatus::Yield();  // let the siblings block first
                }
                return Status::UnknownError("boom");
              }
              ARROW_ASSIGN_OR_RAISE(auto blocked, BlockOnNewResumer(task_ctx));
              resumers.push_back(std::move(blocked.first));
              return std::move(blocked.second);
            });

  auto future = std::async(std::launch::async, [&]() {
    return this->ScheduleTask(std::move(task), num_tasks);
  });
  if (future.wait_for(std::chrono::seconds(20)) != std::future_status::ready) {
    std::lock_guard<std::mutex> lock(mutex);
    hung = true;  // unhang the test before failing it
    for (auto& resumer : resumers) {
      resumer->Resume();
    }
    ADD_FAILURE() << "the group hung after an error";
  }
  auto result = future.get();
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "boom");
  for (TaskId task_id = 1; task_id < num_tasks; ++task_id) {
    EXPECT_EQ(calls[task_id], 1) << "task " << task_id;
  }
}

TYPED_TEST(ScheduleTest, TaskExceptionIsAnError) {
  constexpr std::size_t num_tasks = 4;
  std::vector<int> steps(num_tasks, 0);
  Task task("Thrower", [&](const TaskContext&, TaskId task_id) -> Result<TaskStatus> {
    if (task_id == 2) {
      throw std::runtime_error("kaboom");
    }
    // The siblings keep going until cancelled (bounded, so a regression fails, not
    // hangs).
    std::this_thread::sleep_for(kTinySleep);
    return ++steps[task_id] < 200 ? TaskStatus::Continue() : TaskStatus::Finished();
  });

  auto result = this->ScheduleTask(std::move(task), num_tasks);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "task 'Thrower' threw: kaboom");
}

TYPED_TEST(ScheduleTest, ContinuationExceptionIsAnError) {
  Task task("Task", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });
  Continuation cont("Cont", [](const TaskContext&) -> Result<TaskStatus> {
    throw std::runtime_error("kaboom");
  });

  auto result = this->ScheduleTask(std::move(task), 2, std::move(cont));
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "continuation 'Cont' threw: kaboom");
}

// Task groups keep the executors, not the scheduler: moving the scheduler (and freeing
// the moved-from one) while a group runs is fine.
TEST(AsyncDualPoolSchedulerTest, MoveWhileRunning) {
  auto source =
      std::make_unique<AsyncDualPoolScheduler>(/*cpu_threads=*/2, /*io_threads=*/1);
  std::atomic<int> steps = 0;
  Task task("Task", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    std::this_thread::sleep_for(kTinySleep);
    return ++steps < 20 ? TaskStatus::Continue() : TaskStatus::Finished();
  });
  TaskGroup group("Group", std::move(task), 1);
  auto handle = source->ScheduleTaskGroup(group, source->MakeTaskContext());

  AsyncDualPoolScheduler target(std::move(*source));
  source.reset();

  auto result = target.WaitTaskGroup(handle);
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsFinished());
}

TYPED_TEST(ScheduleTest, StatusesAreRecordedOnlyOnRequest) {
  constexpr std::size_t num_tasks = 2;
  constexpr int steps_per_task = 5;
  std::vector<int> steps(num_tasks, 0);
  Task task("Task", [&](const TaskContext&, TaskId task_id) -> Result<TaskStatus> {
    return ++steps[task_id] < steps_per_task ? TaskStatus::Continue()
                                             : TaskStatus::Finished();
  });
  TaskGroup group("Group", std::move(task), num_tasks);
  TypeParam holder;

  auto unrecorded =
      holder.scheduler.ScheduleTaskGroup(group, holder.scheduler.MakeTaskContext());
  ASSERT_OK(holder.scheduler.WaitTaskGroup(unrecorded));
  EXPECT_TRUE(unrecorded.statuses->empty());

  std::fill(steps.begin(), steps.end(), 0);
  std::vector<TaskStatus> statuses;
  auto recorded = holder.scheduler.ScheduleTaskGroup(
      group, holder.scheduler.MakeTaskContext(), &statuses);
  ASSERT_OK(holder.scheduler.WaitTaskGroup(recorded));
  EXPECT_EQ(statuses.size(), num_tasks * steps_per_task);
}

// Two threads wait on two groups at once; the group being driven can only finish
// after a resumer fired from a third thread, and the other group waits on it. A
// wake-up delivered to the wrong waiting thread used to hang both.
TEST(SequentialCoroSchedulerTest, ConcurrentWaitersDoNotLoseWakeUps) {
  for (int round = 0; round < 50; ++round) {
    SequentialCoroScheduler scheduler;
    std::shared_ptr<Resumer> resumer_a, resumer_b;
    std::mutex mutex;
    std::condition_variable cv;

    Task task_a("A", [&](const TaskContext& task_ctx, TaskId) -> Result<TaskStatus> {
      std::lock_guard<std::mutex> lock(mutex);
      if (resumer_a == nullptr) {
        ARROW_ASSIGN_OR_RAISE(auto blocked, BlockOnNewResumer(task_ctx));
        resumer_a = std::move(blocked.first);
        cv.notify_all();
        return std::move(blocked.second);
      }
      if (resumer_b != nullptr) {
        resumer_b->Resume();  // B can finish only after A resumed
      }
      return resumer_b != nullptr ? TaskStatus::Finished() : TaskStatus::Continue();
    });
    Task task_b("B", [&](const TaskContext& task_ctx, TaskId) -> Result<TaskStatus> {
      std::lock_guard<std::mutex> lock(mutex);
      if (resumer_b == nullptr) {
        ARROW_ASSIGN_OR_RAISE(auto blocked, BlockOnNewResumer(task_ctx));
        resumer_b = std::move(blocked.first);
        cv.notify_all();
        return std::move(blocked.second);
      }
      return TaskStatus::Finished();
    });

    auto handle_a = scheduler.ScheduleTaskGroup(TaskGroup("A", std::move(task_a), 1),
                                                scheduler.MakeTaskContext());
    auto handle_b = scheduler.ScheduleTaskGroup(TaskGroup("B", std::move(task_b), 1),
                                                scheduler.MakeTaskContext());
    auto wait_a =
        std::async(std::launch::async, [&] { return scheduler.WaitTaskGroup(handle_a); });
    auto wait_b =
        std::async(std::launch::async, [&] { return scheduler.WaitTaskGroup(handle_b); });
    {
      std::unique_lock<std::mutex> lock(mutex);
      ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10), [&] {
        return resumer_a != nullptr && resumer_b != nullptr;
      }));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    resumer_a->Resume();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    const bool done = wait_a.wait_until(deadline) == std::future_status::ready &&
                      wait_b.wait_until(deadline) == std::future_status::ready;
    if (!done) {
      resumer_b->Resume();  // unhang before failing
      FAIL() << "round " << round << ": waiters hung";
    }
    ASSERT_OK(wait_a.get());
    ASSERT_OK(wait_b.get());
  }
}

// Dropping a group's handle without waiting, while another thread drives the shared
// engine (and so may be running that group's coroutines), cancels the group and sees
// it through instead of destroying coroutines that are running.
TEST(SequentialCoroSchedulerTest, DroppingAHandleWhileTheEngineRunsIsSafe) {
  SequentialCoroScheduler scheduler;
  std::atomic_bool stop_driver = false;
  Task driver("Driver", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    std::this_thread::sleep_for(std::chrono::microseconds(100));
    return stop_driver ? TaskStatus::Finished() : TaskStatus::Continue();
  });
  auto driver_handle = scheduler.ScheduleTaskGroup(
      TaskGroup("Driver", std::move(driver), 1), scheduler.MakeTaskContext());
  auto driving = std::async(std::launch::async,
                            [&] { return scheduler.WaitTaskGroup(driver_handle); });

  std::atomic<int> dropped_steps = 0;
  for (int round = 0; round < 20; ++round) {
    Task task("Dropped", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
      ++dropped_steps;
      std::this_thread::sleep_for(std::chrono::microseconds(50));
      return TaskStatus::Continue();  // never finishes on its own
    });
    auto handle = scheduler.ScheduleTaskGroup(TaskGroup("Dropped", std::move(task), 4),
                                              scheduler.MakeTaskContext());
    std::this_thread::sleep_for(std::chrono::microseconds(200 * (round % 4)));
  }  // each handle is dropped here, mid-run

  stop_driver = true;
  ASSERT_EQ(driving.wait_for(std::chrono::seconds(20)), std::future_status::ready);
  ASSERT_OK(driving.get());
}

// Task 1 fails; task 0, already mid-step, fails afterwards because of it. The group
// reports the root cause, not the error with the lowest task id.
TYPED_TEST(ScheduleTest, TheFirstErrorToOccurIsReported) {
  if constexpr (std::is_same_v<TypeParam, SequentialCoroSchedulerHolder>) {
    GTEST_SKIP() << "steps never overlap: task 0 cannot be mid-step";
  }
  std::atomic_bool root_failed = false;
  Task task("Cascade", [&](const TaskContext&, TaskId task_id) -> Result<TaskStatus> {
    if (task_id == 1) {
      root_failed = true;
      return Status::UnknownError("root cause");
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!root_failed && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(kShortSleep);  // task 1's failure is recorded first
    return Status::UnknownError("secondary");
  });
  auto result = this->ScheduleTask(std::move(task), 2);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "root cause");
}

// --- A compiled pipeline on every scheduler ----------------------------------------

/// A batch whose only content is its row count.
Batch Rows(int64_t num_rows) {
  return arrow::RecordBatch::Make(arrow::schema({}), num_rows, arrow::ArrayVector{});
}

/// Emits batches of 1..n rows on every lane.
class CountingSource final : public SourceOp {
 public:
  CountingSource(std::size_t dop, int64_t n) : next_(dop, 0), n_(n) {}
  PipelineSource Source() override {
    return [this](const TaskContext&, ThreadId lane) -> OpResult {
      if (next_[lane] < n_) {
        return OpOutput::SourcePipeHasMore(Rows(++next_[lane]));
      }
      return OpOutput::Finished();
    };
  }

 private:
  std::vector<int64_t> next_;
  int64_t n_;
};

/// Shared by both channels: emits every input twice (the second time when re-entered);
/// its drain emits one row per input. Fails on any call that breaks its contract.
class TwiceAndCountPipe final : public PipeOp {
 public:
  explicit TwiceAndCountPipe(std::size_t dop) : lanes_(dop) {}
  PipelinePipe Pipe() override {
    return [this](const TaskContext&, ThreadId lane_id,
                  std::optional<Batch> input) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (input.has_value()) {
        if (lane.pending != nullptr || lane.drained) {
          return Status::Invalid("pipe input while output pending or after drain");
        }
        ++lane.inputs;
        lane.pending = *input;
        return OpOutput::SourcePipeHasMore(std::move(*input));
      }
      if (lane.pending != nullptr) {
        return OpOutput::PipeEven(std::exchange(lane.pending, nullptr));
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  PipelineDrain Drain() override {
    return [this](const TaskContext&, ThreadId lane_id) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (std::exchange(lane.drained, true)) {
        return Status::Invalid("pipe drained twice");
      }
      return OpOutput::Finished(Rows(lane.inputs));
    };
  }

 private:
  struct Lane {
    Batch pending;
    int64_t inputs = 0;
    bool drained = false;
  };
  std::vector<Lane> lanes_;
};

/// Sums rows; applies backpressure on every 7th batch of a lane, released shortly after
/// by another thread.
class BackpressureSumSink final : public SinkOp {
 public:
  explicit BackpressureSumSink(std::size_t dop) : counts_(dop, 0) {}
  ~BackpressureSumSink() override {
    for (auto& releaser : releasers_) {
      releaser.join();
    }
  }
  PipelineSink Sink() override {
    return [this](const TaskContext& task_ctx, ThreadId lane,
                  std::optional<Batch> input) -> OpResult {
      if (!input.has_value()) {
        return OpOutput::PipeSinkNeedsMore();
      }
      rows += (*input)->num_rows();
      if (++counts_[lane] % 7 == 0) {
        ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
        {
          std::lock_guard<std::mutex> lock(releasers_mutex_);
          releasers_.emplace_back([resumer] {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            resumer->Resume();
          });
        }
        return OpOutput::Blocked(std::move(resumer));
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }

  std::atomic<int64_t> rows = 0;

 private:
  std::vector<int64_t> counts_;
  std::mutex releasers_mutex_;
  std::vector<std::thread> releasers_;
};

// Several lanes, two channels fanning into one pipe, backpressure, and a drain.
TYPED_TEST(ScheduleTest, CompiledPipelineWithASharedPipeRunsOnEveryLane) {
  constexpr std::size_t kDop = 4;
  constexpr int64_t kN = 50;
  CountingSource left(kDop, kN), right(kDop, kN);
  TwiceAndCountPipe pipe(kDop);
  BackpressureSumSink sink(kDop);
  Pipeline pipeline("E2E", {{&left, {&pipe}}, {&right, {&pipe}}}, &sink);
  auto exec = Compile(pipeline, kDop);
  ASSERT_EQ(exec.Pipelinexes().size(), 1u);

  auto result =
      this->ScheduleTask(exec.Pipelinexes()[0].PipeExec().TaskGroup().Task(), kDop);
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();
  // Per lane: every row twice from each channel, plus one drained row per input.
  constexpr int64_t kPerLane = 2 * 2 * (kN * (kN + 1) / 2) + 2 * kN;
  EXPECT_EQ(sink.rows.load(), static_cast<int64_t>(kDop) * kPerLane);
}

// --- Cancelling a group, and running a whole pipeline -------------------------------

TYPED_TEST(ScheduleTest, CancelStopsARunningGroup) {
  constexpr std::size_t kNumTasks = 4;
  std::atomic<std::size_t> blocked = 0;
  std::atomic<std::size_t> steps = 0;
  // Even task instances block on a resumer that is never resumed; odd ones never end.
  Task task("Endless",
            [&](const TaskContext& task_ctx, TaskId task_id) -> Result<TaskStatus> {
              if (task_id % 2 == 0) {
                ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
                ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory({resumer}));
                ++blocked;
                return TaskStatus::Blocked(std::move(awaiter));
              }
              ++steps;
              std::this_thread::yield();
              return TaskStatus::Continue();
            });
  TaskGroup group("Endless", std::move(task), kNumTasks);

  TypeParam holder;
  auto handle =
      holder.scheduler.ScheduleTaskGroup(group, holder.scheduler.MakeTaskContext());
  // Cancels from another thread: a SequentialCoroScheduler group runs only while this
  // thread waits.
  std::thread canceller([&] {
    while (blocked < kNumTasks / 2 || steps < 100) {
      std::this_thread::yield();
    }
    holder.scheduler.CancelTaskGroup(handle);
  });
  auto result = holder.scheduler.WaitTaskGroup(handle);
  canceller.join();
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsCancelled()) << result->ToString();
}

TYPED_TEST(ScheduleTest, CancellingAFinishedGroupChangesNothing) {
  Task task("Done", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });
  TaskGroup group("Done", std::move(task), 2);
  TypeParam holder;
  auto handle =
      holder.scheduler.ScheduleTaskGroup(group, holder.scheduler.MakeTaskContext());
  auto result = holder.scheduler.WaitTaskGroup(handle);
  holder.scheduler.CancelTaskGroup(handle);
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsFinished()) << result->ToString();
}

/// Entries added from any thread.
class SharedLog {
 public:
  void Add(std::string entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    entries_.push_back(std::move(entry));
  }
  std::vector<std::string> Entries() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return entries_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> entries_;
};

/// A one-task group that adds `entry` to `log`; with `block`, it then blocks on a
/// resumer nothing resumes, so it ends only when cancelled.
TaskGroup LoggingGroup(const std::string& entry, SharedLog& log, bool block = false) {
  Task task(
      entry,
      [entry, &log, block](const TaskContext& task_ctx, TaskId) -> Result<TaskStatus> {
        log.Add(entry);
        if (!block) {
          return TaskStatus::Finished();
        }
        ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
        ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory({resumer}));
        return TaskStatus::Blocked(std::move(awaiter));
      });
  return TaskGroup("Log", std::move(task), 1);
}

/// Emits batches of `rows` rows once across all lanes, after logging its name on its
/// first call; fails if `rows` starts with -1. Its frontend and backend log themselves.
class LoggedSource final : public SourceOp {
 public:
  LoggedSource(std::string name, std::vector<int64_t> rows, SharedLog& log)
      : name_(std::move(name)), rows_(std::move(rows)), log_(log) {}
  PipelineSource Source() override {
    return [this](const TaskContext&, ThreadId) -> OpResult {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!std::exchange(started_, true)) {
        log_.Add(name_);
      }
      if (!rows_.empty() && rows_.front() == -1) {
        return Status::UnknownError(name_, " failed");
      }
      if (rows_.empty()) {
        return OpOutput::Finished();
      }
      const auto num_rows = rows_.back();
      rows_.pop_back();
      return OpOutput::SourcePipeHasMore(Rows(num_rows));
    };
  }
  std::vector<TaskGroup> Frontend() override {
    return {LoggingGroup(name_ + " frontend", log_)};
  }
  std::optional<TaskGroup> Backend() override {
    return LoggingGroup(name_ + " backend", log_);
  }

 private:
  std::string name_;
  std::mutex mutex_;
  std::vector<int64_t> rows_;
  bool started_ = false;
  SharedLog& log_;
};

/// Passes batches through; its implicit source roots a second pipelinexe.
class LoggedJoin final : public PipeOp {
 public:
  explicit LoggedJoin(SharedLog& log) : log_(log) {}
  PipelinePipe Pipe() override {
    return [](const TaskContext&, ThreadId, std::optional<Batch> input) -> OpResult {
      if (input.has_value()) {
        return OpOutput::PipeEven(std::move(*input));
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::unique_ptr<SourceOp> ImplicitSource() override {
    return std::make_unique<LoggedSource>("implicit", std::vector<int64_t>{100}, log_);
  }

 private:
  SharedLog& log_;
};

/// Sums rows; its frontend logs the sum it sees, its backend logs itself (and, with
/// `blocking_backend`, then runs until cancelled).
class LoggedSum final : public SinkOp {
 public:
  LoggedSum(SharedLog& log, bool blocking_backend)
      : log_(log), blocking_backend_(blocking_backend) {}
  PipelineSink Sink() override {
    return [this](const TaskContext&, ThreadId, std::optional<Batch> input) -> OpResult {
      if (input.has_value()) {
        rows_ += (*input)->num_rows();
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::vector<TaskGroup> Frontend() override {
    Task task("SinkFrontend", [this](const TaskContext&, TaskId) -> Result<TaskStatus> {
      log_.Add("sink frontend rows=" + std::to_string(rows_.load()));
      return TaskStatus::Finished();
    });
    return {TaskGroup("SinkFrontend", std::move(task), 1)};
  }
  std::optional<TaskGroup> Backend() override {
    return LoggingGroup("sink backend", log_, blocking_backend_);
  }

 private:
  SharedLog& log_;
  bool blocking_backend_;
  std::atomic<int64_t> rows_ = 0;
};

TYPED_TEST(ScheduleTest, RunPipelineRunsEveryGroupInOrder) {
  SharedLog log;
  LoggedSource source("source", {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, log);
  LoggedJoin join(log);
  LoggedSum sink(log, /*blocking_backend=*/false);
  Pipeline pipeline("Logged", {{&source, {&join}}}, &sink);
  auto exec = Compile(pipeline, 2);
  ASSERT_EQ(exec.Pipelinexes().size(), 2u);

  TypeParam holder;
  auto result = RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_OK(result);
  ASSERT_TRUE(result->IsFinished()) << result->ToString();

  // Backends run alongside; everything else is strictly ordered.
  const auto entries = log.Entries();
  std::vector<std::string> ordered;
  for (const auto& entry : entries) {
    if (!entry.ends_with("backend")) {
      ordered.push_back(entry);
    }
  }
  EXPECT_EQ(ordered,
            (std::vector<std::string>{"source frontend", "source", "implicit frontend",
                                      "implicit", "sink frontend rows=155"}));
  for (const auto* backend : {"source backend", "implicit backend", "sink backend"}) {
    EXPECT_EQ(std::count(entries.begin(), entries.end(), backend), 1) << backend;
  }
}

// The sink's backend runs until cancelled: RunPipeline must cancel it once the source
// fails, or it never returns.
TYPED_TEST(ScheduleTest, RunPipelineStopsAtTheFirstFailureAndCancelsBackends) {
  SharedLog log;
  LoggedSource source("source", {-1}, log);
  LoggedJoin join(log);
  LoggedSum sink(log, /*blocking_backend=*/true);
  Pipeline pipeline("Logged", {{&source, {&join}}}, &sink);
  auto exec = Compile(pipeline, 2);

  TypeParam holder;
  auto result = RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "source failed");
  for (const auto& entry : log.Entries()) {
    EXPECT_FALSE(entry.starts_with("implicit")) << entry;
    EXPECT_FALSE(entry.starts_with("sink frontend")) << entry;
  }
}

/// Blocks until the data its backend fetches has arrived; the backend fails instead of
/// fetching it.
class StarvedSource final : public SourceOp {
 public:
  PipelineSource Source() override {
    return [this](const TaskContext& task_ctx, ThreadId) -> OpResult {
      std::lock_guard<std::mutex> lock(mutex_);
      if (resumer_ == nullptr) {
        ARROW_ASSIGN_OR_RAISE(resumer_, task_ctx.resumer_factory());
      }
      if (resumer_->IsResumed()) {
        return OpOutput::Finished();
      }
      return OpOutput::Blocked(resumer_);
    };
  }
  std::optional<TaskGroup> Backend() override {
    Task task("Fetch",
              [](const TaskContext&, TaskId) -> Result<TaskStatus> {
                std::this_thread::sleep_for(kShortSleep);  // the stage blocks first
                return Status::IOError("fetch failed");
              },
              {TaskHint::Type::IO});
    return TaskGroup("Fetch", std::move(task), 1);
  }

 private:
  std::mutex mutex_;
  std::shared_ptr<Resumer> resumer_;
};

// Without the backend's failure cancelling the stage, the stage waits forever for the
// data; without cancelling the sink's backend, RunPipeline never returns either.
TYPED_TEST(ScheduleTest, RunPipelineReportsABackendThatFailsWhileTheStageWaitsForIt) {
  SharedLog log;
  StarvedSource source;
  LoggedSum sink(log, /*blocking_backend=*/true);
  Pipeline pipeline("Starved", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 2);

  TypeParam holder;
  auto result = RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "fetch failed");
}

/// Blocks forever on a resumer nothing resumes; counts its calls.
class StuckSource final : public SourceOp {
 public:
  PipelineSource Source() override {
    return [this](const TaskContext& task_ctx, ThreadId) -> OpResult {
      ++calls;
      ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
      return OpOutput::Blocked(std::move(resumer));
    };
  }
  std::atomic<int> calls = 0;
};

TYPED_TEST(ScheduleTest, ACancelledTokenStopsARunningPipeline) {
  SharedLog log;
  StuckSource source;
  LoggedSum sink(log, /*blocking_backend=*/true);
  Pipeline pipeline("Stuck", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 2);

  CancellationToken cancel;
  std::thread canceller([&] {
    while (source.calls < 2) {  // both lanes are blocked
      std::this_thread::yield();
    }
    cancel.Cancel();
  });
  TypeParam holder;
  auto result =
      RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext(), cancel);
  canceller.join();
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsCancelled()) << result->ToString();
}

TYPED_TEST(ScheduleTest, ATokenCancelledBeforeTheRunStartsNothing) {
  SharedLog log;
  StuckSource source;
  LoggedSum sink(log, /*blocking_backend=*/true);
  Pipeline pipeline("Stuck", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 2);

  CancellationToken cancel;
  cancel.Cancel();
  TypeParam holder;
  auto result =
      RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext(), cancel);
  ASSERT_OK(result);
  EXPECT_TRUE(result->IsCancelled()) << result->ToString();
  EXPECT_EQ(source.calls, 0);
  EXPECT_TRUE(log.Entries().empty());
}

/// A source whose `Frontend()` throws.
class ThrowingFrontendSource final : public SourceOp {
 public:
  PipelineSource Source() override {
    return [](const TaskContext&, ThreadId) -> OpResult { return OpOutput::Finished(); };
  }
  std::vector<TaskGroup> Frontend() override { throw std::runtime_error("no frontend"); }
};

TYPED_TEST(ScheduleTest, RunPipelineReportsAnOperatorHookThatThrows) {
  SharedLog log;
  ThrowingFrontendSource source;
  LoggedSum sink(log, /*blocking_backend=*/true);
  Pipeline pipeline("Throwing", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 1);

  TypeParam holder;
  auto result = RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().message(), "RunPipeline: operator hook threw: no frontend");
}

/// A source with no rows whose backend is `backend`.
class SourceWithBackend final : public SourceOp {
 public:
  explicit SourceWithBackend(TaskGroup backend) : backend_(std::move(backend)) {}
  PipelineSource Source() override {
    return [](const TaskContext&, ThreadId) -> OpResult { return OpOutput::Finished(); };
  }
  std::optional<TaskGroup> Backend() override { return backend_; }

 private:
  TaskGroup backend_;
};

// The stage finishes at once, and RunPipeline waits for the first backend, which runs
// until cancelled, when the second one fails. The run reports the second one's error,
// not the `Cancelled` of the first one, which that failure caused.
TYPED_TEST(ScheduleTest, RunPipelineReportsTheBackendThatFailedNotOneItCancelled) {
  SharedLog log;
  SourceWithBackend waiting(LoggingGroup("waiting backend", log, /*block=*/true));
  Task fail("Fail",
            [](const TaskContext&, TaskId) -> Result<TaskStatus> {
              std::this_thread::sleep_for(kShortSleep);  // after the stage finished
              return Status::IOError("second backend failed");
            },
            {TaskHint::Type::IO});
  SourceWithBackend failing(TaskGroup("Fail", std::move(fail), 1));
  LoggedSum sink(log, /*blocking_backend=*/false);
  Pipeline pipeline("TwoBackends", {{&waiting, {}}, {&failing, {}}}, &sink);
  auto exec = Compile(pipeline, 1);

  TypeParam holder;
  auto result = RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(result.ok()) << result->ToString();
  EXPECT_EQ(result.status().message(), "second backend failed");
}

// Two pipelines run at once on two threads (say, both sides of a join) with one token.
// Cancelling it stops both; with one slot per token, only the run registered last
// would stop.
TYPED_TEST(ScheduleTest, OneTokenStopsEveryRunUsingIt) {
  SharedLog log;
  StuckSource left_source;
  StuckSource right_source;
  LoggedSum left_sink(log, /*blocking_backend=*/false);
  LoggedSum right_sink(log, /*blocking_backend=*/false);
  Pipeline left("Left", {{&left_source, {}}}, &left_sink);
  Pipeline right("Right", {{&right_source, {}}}, &right_sink);
  auto left_exec = Compile(left, 1);
  auto right_exec = Compile(right, 1);

  TypeParam holder;
  const auto task_ctx = holder.scheduler.MakeTaskContext();
  CancellationToken cancel;
  Result<TaskStatus> left_result = Status::UnknownError("did not run");
  Result<TaskStatus> right_result = Status::UnknownError("did not run");
  std::thread left_run(
      [&] { left_result = RunPipeline(holder.scheduler, left_exec, task_ctx, cancel); });
  std::thread right_run([&] {
    right_result = RunPipeline(holder.scheduler, right_exec, task_ctx, cancel);
  });
  while (left_source.calls < 1 || right_source.calls < 1) {  // both runs are blocked
    std::this_thread::yield();
  }
  cancel.Cancel();
  left_run.join();
  right_run.join();
  ASSERT_OK(left_result);
  EXPECT_TRUE(left_result->IsCancelled()) << left_result->ToString();
  ASSERT_OK(right_result);
  EXPECT_TRUE(right_result->IsCancelled()) << right_result->ToString();
}

// Destroying a handle that was not waited for cancels its group, on every scheduler:
// the destructor returns although the group is blocked on a resumer nothing resumes,
// and the group ends and is freed. (NaiveParallel's and ParallelCoro's handles used to
// block forever; AsyncDualPool's left the group behind.)
TYPED_TEST(ScheduleTest, DroppingAHandleCancelsItsGroup) {
  auto alive = std::make_shared<int>(0);
  const std::weak_ptr<int> freed = alive;
  std::atomic<bool> blocked = false;
  Task task("Stuck",
            [alive = std::move(alive), &blocked](const TaskContext& task_ctx,
                                                 TaskId) -> Result<TaskStatus> {
              ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
              ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory({resumer}));
              blocked = true;
              return TaskStatus::Blocked(std::move(awaiter));
            });

  TypeParam holder;
  {
    auto handle = holder.scheduler.ScheduleTaskGroup(
        TaskGroup("Stuck", std::move(task), 1), holder.scheduler.MakeTaskContext());
    // A SequentialCoroScheduler group runs only while a thread waits for it.
    if constexpr (!std::is_same_v<TypeParam, SequentialCoroSchedulerHolder>) {
      while (!blocked) {
        std::this_thread::yield();
      }
    }
  }
  for (int i = 0; i < 500 && !freed.expired(); ++i) {
    std::this_thread::sleep_for(kTinySleep);
  }
  EXPECT_TRUE(freed.expired());
}

// --- Failures are reported in the order they happen ---------------------------------

/// What `FailsWhileALaneIsBusy` and `FailsWhenTheStageDid` share.
struct RootCause {
  /// SequentialCoro runs one task instance at a time, so lane 1 cannot stay in a step
  /// while the others run: it blocks instead, which the stage's cancellation ends after
  /// the backend's next step.
  bool sequential;
  std::atomic<bool> lane1_busy = false;
  std::atomic<bool> stage_failed = false;
  std::atomic<bool> backend_failed = false;
};

/// Lane 0 fails while lane 1 is still busy, and stays busy until the backend failed.
class FailsWhileALaneIsBusy final : public SourceOp {
 public:
  explicit FailsWhileALaneIsBusy(RootCause& state) : state_(state) {}
  PipelineSource Source() override {
    return [this](const TaskContext& task_ctx, ThreadId lane) -> OpResult {
      if (lane == 0) {
        if (!state_.lane1_busy) {
          return OpOutput::SourcePipeHasMore(Rows(0));
        }
        state_.stage_failed = true;
        return Status::Invalid("the root cause");
      }
      state_.lane1_busy = true;
      if (state_.sequential) {
        ARROW_ASSIGN_OR_RAISE(auto resumer, task_ctx.resumer_factory());
        return OpOutput::Blocked(std::move(resumer));
      }
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (!state_.backend_failed && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      std::this_thread::sleep_for(kShortSleep);
      return OpOutput::Finished();
    };
  }

 private:
  RootCause& state_;
};

/// Its backend fails because the stage did (it stopped receiving data, say).
class FailsWhenTheStageDid final : public SinkOp {
 public:
  explicit FailsWhenTheStageDid(RootCause& state) : state_(state) {}
  PipelineSink Sink() override {
    return [](const TaskContext&, ThreadId, std::optional<Batch>) -> OpResult {
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::optional<TaskGroup> Backend() override {
    Task task("Writer",
              [this](const TaskContext&, TaskId) -> Result<TaskStatus> {
                if (!state_.stage_failed) {
                  std::this_thread::sleep_for(std::chrono::milliseconds(1));
                  return TaskStatus::Continue();
                }
                if (!state_.sequential) {
                  // Well after the stage's failure was recorded.
                  std::this_thread::sleep_for(kShortSleep);
                }
                state_.backend_failed = true;
                return Status::IOError("a consequence");
              },
              {TaskHint::Type::IO});
    return TaskGroup("Writer", std::move(task), 1);
  }

 private:
  RootCause& state_;
};

// The stage fails first, and the backend fails because of it; but the stage ends
// last, once its busy lane is done. The run reports the stage's error: the failure
// that happened first, not the group that ended first.
TYPED_TEST(ScheduleTest, RunPipelineReportsTheFailureThatHappenedFirst) {
  RootCause state{std::is_same_v<TypeParam, SequentialCoroSchedulerHolder>};
  FailsWhileALaneIsBusy source(state);
  FailsWhenTheStageDid sink(state);
  Pipeline pipeline("RootCause", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 2);

  TypeParam holder;
  auto result = RunPipeline(holder.scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(result.ok()) << result->ToString();
  EXPECT_EQ(result.status().message(), "the root cause");
  EXPECT_TRUE(state.backend_failed);
}

// A scheduler calls `OnFirstFailure` hooks once, when the first task instance fails,
// and at once for a hook registered after that; never for a group that finishes. Each
// gets the number the failure took when it happened, and a later failure (of any group)
// takes a larger one.
TYPED_TEST(ScheduleTest, OnFirstFailureRunsOnceWhenATaskFails) {
  TypeParam holder;
  std::atomic<bool> fail = false;
  Task task("FailOnRequest", [&fail](const TaskContext&, TaskId) -> Result<TaskStatus> {
    if (!fail) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      return TaskStatus::Continue();
    }
    return Status::Invalid("failed");
  });
  auto handle = holder.scheduler.ScheduleTaskGroup(TaskGroup("FailOnRequest", task, 3),
                                                   holder.scheduler.MakeTaskContext());
  std::atomic<int> before = 0;
  std::atomic<std::uint64_t> before_sequence = 0;
  holder.scheduler.OnFirstFailure(handle, [&](std::uint64_t sequence) {
    before_sequence = sequence;
    ++before;
  });
  fail = true;
  ASSERT_FALSE(holder.scheduler.WaitTaskGroup(handle).ok());
  EXPECT_EQ(before, 1);
  int after = 0;
  std::uint64_t after_sequence = 0;
  holder.scheduler.OnFirstFailure(handle, [&](std::uint64_t sequence) {
    after_sequence = sequence;
    ++after;
  });
  EXPECT_EQ(after, 1);
  EXPECT_EQ(after_sequence, before_sequence);

  auto later = holder.scheduler.ScheduleTaskGroup(TaskGroup("FailOnRequest", task, 1),
                                                  holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(holder.scheduler.WaitTaskGroup(later).ok());
  std::uint64_t later_sequence = 0;
  holder.scheduler.OnFirstFailure(
      later, [&](std::uint64_t sequence) { later_sequence = sequence; });
  EXPECT_GT(later_sequence, before_sequence);

  Task finish("Finish", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });
  auto finished = holder.scheduler.ScheduleTaskGroup(
      TaskGroup("Finish", std::move(finish), 3), holder.scheduler.MakeTaskContext());
  int never = 0;
  holder.scheduler.OnFirstFailure(finished, [&never](std::uint64_t) { ++never; });
  ASSERT_OK(holder.scheduler.WaitTaskGroup(finished));
  EXPECT_EQ(never, 0);
}

// Waiting for a group twice is an error (std::future::get would be undefined), except
// on SequentialCoro, where any number of waits return the group's result.
TYPED_TEST(ScheduleTest, WaitingTwiceIsAnErrorNotUndefined) {
  TypeParam holder;
  Task task("Finish", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });
  auto handle = holder.scheduler.ScheduleTaskGroup(
      TaskGroup("Finish", std::move(task), 2), holder.scheduler.MakeTaskContext());
  ASSERT_OK_AND_ASSIGN(auto first, holder.scheduler.WaitTaskGroup(handle));
  EXPECT_TRUE(first.IsFinished());
  auto second = holder.scheduler.WaitTaskGroup(handle);
  if constexpr (std::is_same_v<TypeParam, SequentialCoroSchedulerHolder>) {
    ASSERT_OK(second);
    EXPECT_TRUE(second->IsFinished());
  } else {
    ASSERT_FALSE(second.ok());
    EXPECT_TRUE(second.status().IsInvalid()) << second.status().ToString();
  }
}

// A SequentialCoro group without task instances completes on the engine: its
// continuation runs once, not while a task instance of another group runs, and every
// thread waiting for it gets its result. (Each waiter used to finalize it itself; the
// second read an empty result while the first ran the continuation.)
TEST(SequentialCoroTest, AGroupWithoutTasksCompletesOnTheEngine) {
  SequentialCoroScheduler scheduler;
  std::atomic<bool> in_task = false;
  Task busy("Busy", [&in_task](const TaskContext&, TaskId) -> Result<TaskStatus> {
    in_task = true;
    std::this_thread::sleep_for(kShortSleep);
    in_task = false;
    return TaskStatus::Finished();
  });
  auto busy_handle = scheduler.ScheduleTaskGroup(TaskGroup("Busy", std::move(busy), 1),
                                                 scheduler.MakeTaskContext());
  std::thread driver([&] { ASSERT_OK(scheduler.WaitTaskGroup(busy_handle)); });
  while (!in_task) {
    std::this_thread::yield();
  }

  std::atomic<int> runs = 0;
  std::atomic<bool> overlapped = false;
  Continuation cont("Cont", [&](const TaskContext&) -> Result<TaskStatus> {
    overlapped = overlapped || in_task;
    ++runs;
    std::this_thread::sleep_for(kShortSleep);  // the other waiter arrives meanwhile
    return Status::Invalid("from the continuation");
  });
  Task none("None", [](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return TaskStatus::Finished();
  });
  auto handle = scheduler.ScheduleTaskGroup(
      TaskGroup("NoTasks", std::move(none), 0, std::move(cont)),
      scheduler.MakeTaskContext());
  std::vector<Result<TaskStatus>> results(3, Status::UnknownError("did not wait"));
  std::vector<std::thread> waiters;
  for (auto& result : results) {
    waiters.emplace_back([&, &out = result] { out = scheduler.WaitTaskGroup(handle); });
  }
  for (auto& waiter : waiters) {
    waiter.join();
  }
  driver.join();
  EXPECT_EQ(runs, 1);
  EXPECT_FALSE(overlapped);
  for (const auto& result : results) {
    ASSERT_FALSE(result.ok());
    EXPECT_EQ(result.status().message(), "from the continuation");
  }
}

// --- Issue #6: bugs in the bundled schedulers and RunPipeline -----------------------

/// What `WatchesTheFrontendLate` and the operators of its test share.
struct LateWatch {
  /// The frontend's failure was recorded (its number taken).
  std::atomic<bool> frontend_failed = false;
  /// A hook `RunPipeline` registered ran: the sink backend's.
  std::atomic<bool> hook_ran = false;
};

/// Forwards to `Scheduler`, but returns from scheduling the group named "Frontend" only
/// once a hook `RunPipeline` registered before has run: that of the sink's backend,
/// which fails because the frontend did. So `RunPipeline` registers the frontend's hook
/// only after the backend's failure was reported, although the frontend failed first.
/// (With a big frontend, starting it takes long enough for this to happen by itself.)
template <typename Scheduler>
class WatchesTheFrontendLate {
 public:
  using TaskGroupHandle = typename Scheduler::TaskGroupHandle;

  WatchesTheFrontendLate(Scheduler& scheduler, LateWatch& watch)
      : scheduler_(scheduler), watch_(watch) {}

  TaskGroupHandle ScheduleTaskGroup(const TaskGroup& group, TaskContext task_ctx) const {
    auto handle = scheduler_.ScheduleTaskGroup(group, std::move(task_ctx));
    if (group.Name() == "Frontend") {
      scheduler_.OnFirstFailure(handle,
                                [this](std::uint64_t) { watch_.frontend_failed = true; });
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (!watch_.hook_ran && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }
    return handle;
  }
  Result<TaskStatus> WaitTaskGroup(TaskGroupHandle& handle) const {
    return scheduler_.WaitTaskGroup(handle);
  }
  void CancelTaskGroup(const TaskGroupHandle& handle) const {
    scheduler_.CancelTaskGroup(handle);
  }
  void OnFirstFailure(const TaskGroupHandle& handle,
                      std::function<void(std::uint64_t)> hook) const {
    scheduler_.OnFirstFailure(handle,
                              [this, hook = std::move(hook)](std::uint64_t sequence) {
                                hook(sequence);
                                watch_.hook_ran = true;
                              });
  }

 private:
  Scheduler& scheduler_;
  LateWatch& watch_;
};

/// A source whose frontend's task 0 fails at once: the root cause.
class FrontendFailsAtOnce final : public SourceOp {
 public:
  PipelineSource Source() override {
    return [](const TaskContext&, ThreadId) -> OpResult { return OpOutput::Finished(); };
  }
  std::vector<TaskGroup> Frontend() override {
    Task task("Frontend", [](const TaskContext&, TaskId task_id) -> Result<TaskStatus> {
      if (task_id == 0) {
        return Status::Invalid("frontend: the root cause");
      }
      return TaskStatus::Finished();
    });
    return {TaskGroup("Frontend", std::move(task), 4)};
  }
};

/// A sink whose backend fails once the frontend's failure was recorded: a consequence.
class BackendFailsAfterTheFrontend final : public SinkOp {
 public:
  explicit BackendFailsAfterTheFrontend(const LateWatch& watch) : watch_(watch) {}
  PipelineSink Sink() override {
    return [](const TaskContext&, ThreadId, std::optional<Batch>) -> OpResult {
      return OpOutput::PipeSinkNeedsMore();
    };
  }
  std::optional<TaskGroup> Backend() override {
    Task task("Backend",
              [this](const TaskContext&, TaskId) -> Result<TaskStatus> {
                if (!watch_.frontend_failed) {
                  std::this_thread::sleep_for(std::chrono::milliseconds(1));
                  return TaskStatus::Continue();
                }
                return Status::IOError("backend: a consequence");
              },
              {TaskHint::Type::IO});
    return TaskGroup("Backend", std::move(task), 1);
  }

 private:
  const LateWatch& watch_;
};

// Issue #6, bug 1: the frontend's task fails before `RunPipeline` registers the
// frontend's failure hook, and the sink's backend fails because of it, before that
// registration too. The run reports the frontend's error: the failure that happened
// first, not the one whose hook was registered first.
TYPED_TEST(ScheduleTest, RunPipelineOrdersAFailureByWhenItHappenedNotWhenItWasWatched) {
  TypeParam holder;
  LateWatch watch;
  WatchesTheFrontendLate scheduler(holder.scheduler, watch);
  FrontendFailsAtOnce source;
  BackendFailsAfterTheFrontend sink(watch);
  Pipeline pipeline("LateWatch", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 1);

  auto result = RunPipeline(scheduler, exec, holder.scheduler.MakeTaskContext());
  EXPECT_TRUE(watch.hook_ran) << "the backend's failure was not reported first";
  ASSERT_FALSE(result.ok()) << result->ToString();
  EXPECT_EQ(result.status().message(), "frontend: the root cause");
}

/// Forwards to `Scheduler` without its `OnFirstFailure`, as a host's scheduler might.
template <typename Scheduler>
class WithoutFailureHooks {
 public:
  using TaskGroupHandle = typename Scheduler::TaskGroupHandle;

  explicit WithoutFailureHooks(Scheduler& scheduler) : scheduler_(scheduler) {}

  TaskGroupHandle ScheduleTaskGroup(const TaskGroup& group, TaskContext task_ctx) const {
    return scheduler_.ScheduleTaskGroup(group, std::move(task_ctx));
  }
  Result<TaskStatus> WaitTaskGroup(TaskGroupHandle& handle) const {
    return scheduler_.WaitTaskGroup(handle);
  }
  void CancelTaskGroup(const TaskGroupHandle& handle) const {
    scheduler_.CancelTaskGroup(handle);
  }

 private:
  Scheduler& scheduler_;
};

// `RunPipeline` uses what each scheduler has: a mismatch would quietly lose a feature.
static_assert(detail::ReportsFirstFailure<AsyncDualPoolScheduler>);
static_assert(detail::ReportsFirstFailure<NaiveParallelScheduler>);
static_assert(detail::ReportsFirstFailure<ParallelCoroScheduler>);
static_assert(detail::ReportsFirstFailure<SequentialCoroScheduler>);
static_assert(!detail::ReportsFirstFailure<WithoutFailureHooks<NaiveParallelScheduler>>);
static_assert(detail::KnowsItsWorkerThreads<AsyncDualPoolScheduler>);
static_assert(!detail::KnowsItsWorkerThreads<NaiveParallelScheduler>);

// Without `OnFirstFailure`, failures are ordered by when the run sees their groups end:
// the backend that fails is reported, not the `Cancelled()` of the stage that its
// failure cancelled, although the run waits for the stage.
TYPED_TEST(ScheduleTest, RunPipelineWithoutFailureHooksOrdersFailuresByWhenGroupsEnd) {
  SharedLog log;
  StarvedSource source;
  LoggedSum sink(log, /*blocking_backend=*/true);
  Pipeline pipeline("Starved", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 2);

  TypeParam holder;
  WithoutFailureHooks scheduler(holder.scheduler);
  auto result = RunPipeline(scheduler, exec, holder.scheduler.MakeTaskContext());
  ASSERT_FALSE(result.ok()) << result->ToString();
  EXPECT_EQ(result.status().message(), "fetch failed");
}

/// A source without rows that counts the calls of its `Frontend()`, which `RunPipeline`
/// makes once it has started the sink's backend.
class CountsFrontendCalls final : public SourceOp {
 public:
  PipelineSource Source() override {
    return [](const TaskContext&, ThreadId) -> OpResult { return OpOutput::Finished(); };
  }
  std::vector<TaskGroup> Frontend() override {
    ++frontend_calls;
    return {};
  }
  std::atomic<int> frontend_calls = 0;
};

// Issue #6, bug 2: a task of an `AsyncDualPoolScheduler` that waits for a group of the
// same scheduler holds a worker the group may need. Each way to wait is refused there,
// whether or not it would deadlock, and `RunPipeline` starts nothing; a group waited
// for in vain can still be waited for elsewhere. The other schedulers give each group
// threads of its own (or, `SequentialCoro`, drive the engine from the waiting thread),
// so a task may wait there.
TYPED_TEST(ScheduleTest, WaitingInATaskForAGroupOfTheSameScheduler) {
  constexpr bool kRefused = std::is_same_v<TypeParam, AsyncDualPoolSchedulerHolder>;
  TypeParam holder;
  auto& scheduler = holder.scheduler;
  std::atomic<int> inner_runs = 0;
  TaskGroup inner("Inner",
                  Task("Inner",
                       [&inner_runs](const TaskContext&, TaskId) -> Result<TaskStatus> {
                         ++inner_runs;
                         return TaskStatus::Finished();
                       }),
                  1);
  SharedLog log;
  CountsFrontendCalls source;
  LoggedSum sink(log, /*blocking_backend=*/false);
  Pipeline pipeline("Nested", {{&source, {}}}, &sink);
  auto exec = Compile(pipeline, 1);

  using Handle = typename decltype(holder.scheduler)::TaskGroupHandle;
  std::optional<Handle> handle;
  Result<TaskStatus> scheduled_and_waited = Status::UnknownError("did not run");
  Result<TaskStatus> waited = Status::UnknownError("did not run");
  Result<TaskStatus> ran = Status::UnknownError("did not run");
  Task outer("Outer", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    scheduled_and_waited = scheduler.ScheduleAndWait(inner);
    waited = scheduler.WaitTaskGroup(*handle);
    ran = RunPipeline(scheduler, exec, scheduler.MakeTaskContext());
    return TaskStatus::Finished();
  });
  handle.emplace(scheduler.ScheduleTaskGroup(inner, scheduler.MakeTaskContext()));
  auto outer_result = std::async(std::launch::async, [&] {
    return scheduler.ScheduleAndWait(TaskGroup("Outer", std::move(outer), 1));
  });
  ASSERT_EQ(outer_result.wait_for(std::chrono::seconds(20)), std::future_status::ready)
      << "a task waiting for a group of its scheduler hung";
  ASSERT_OK_AND_ASSIGN(auto outer_status, outer_result.get());
  EXPECT_TRUE(outer_status.IsFinished()) << outer_status.ToString();

  if constexpr (kRefused) {
    for (const auto* result : {&scheduled_and_waited, &waited, &ran}) {
      ASSERT_FALSE(result->ok()) << (*result)->ToString();
      EXPECT_TRUE(result->status().IsInvalid()) << result->status().ToString();
    }
    EXPECT_EQ(source.frontend_calls, 0) << "RunPipeline started the pipeline";
    ASSERT_OK_AND_ASSIGN(auto status, scheduler.WaitTaskGroup(*handle));
    EXPECT_TRUE(status.IsFinished()) << status.ToString();
    EXPECT_EQ(inner_runs, 1);  // `ScheduleAndWait` started nothing
    EXPECT_FALSE(scheduler.IsWorkerThread());
  } else {
    for (const auto* result : {&scheduled_and_waited, &waited, &ran}) {
      ASSERT_OK(*result);
      EXPECT_TRUE((*result)->IsFinished()) << (*result)->ToString();
    }
    EXPECT_EQ(inner_runs, 2);
    EXPECT_EQ(source.frontend_calls, 1);
    EXPECT_EQ(log.Entries().size(), 2u);  // the sink's backend and frontend
  }
}

// Issue #6, bug 2, as reported: with a single CPU worker, the waiting task holds the
// only worker the other group could run on, so the wait deadlocked. It is refused. (If
// it deadlocks, a second worker lets the test end.)
TEST(AsyncDualPoolSchedulerTest, AWaitOnTheOnlyWorkerIsRefusedNotADeadlock) {
  folly::CPUThreadPoolExecutor cpu_executor(1);
  folly::IOThreadPoolExecutor io_executor(1);
  AsyncDualPoolScheduler scheduler(&cpu_executor, &io_executor);
  TaskGroup inner("Inner",
                  Task("Inner",
                       [](const TaskContext&, TaskId) -> Result<TaskStatus> {
                         return TaskStatus::Finished();
                       }),
                  1);
  Task outer("Outer", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
    return scheduler.ScheduleAndWait(inner);
  });

  auto outer_result = std::async(std::launch::async, [&] {
    return scheduler.ScheduleAndWait(TaskGroup("Outer", std::move(outer), 1));
  });
  if (outer_result.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
    cpu_executor.setNumThreads(2);
    ADD_FAILURE() << "a task waiting for a group of its scheduler deadlocked";
  }
  auto result = outer_result.get();
  ASSERT_FALSE(result.ok()) << result->ToString();
  EXPECT_TRUE(result.status().IsInvalid()) << result.status().ToString();

  ASSERT_OK_AND_ASSIGN(auto status, scheduler.ScheduleAndWait(inner));
  EXPECT_TRUE(status.IsFinished()) << status.ToString();
}

// Issue #6, bug 3: assigning over a handle that was not waited for, or erasing it from a
// vector (which assigns the handles after it over it), cancels its group, although the
// group is blocked on a resumer nothing resumes; moving a handle does not cancel the
// group it takes along. NaiveParallel's and ParallelCoro's handles used to release
// `future` first, which waits for the group's threads: forever.
TYPED_TEST(ScheduleTest, AssigningOverOrErasingAHandleCancelsItsGroup) {
  constexpr bool kSequential = std::is_same_v<TypeParam, SequentialCoroSchedulerHolder>;
  TypeParam holder;
  auto& scheduler = holder.scheduler;
  std::mutex mutex;
  std::vector<std::shared_ptr<Resumer>> resumers;
  bool unstick = false;
  std::atomic<std::size_t> blocked = 0;
  std::vector<std::weak_ptr<int>> groups;
  // A group of one task instance that blocks on a resumer, until `unstick`.
  auto stuck = [&] {
    auto alive = std::make_shared<int>(0);
    groups.push_back(alive);
    Task task("Stuck",
              [&, alive](const TaskContext& task_ctx, TaskId) -> Result<TaskStatus> {
                std::lock_guard<std::mutex> lock(mutex);
                if (unstick) {
                  return TaskStatus::Finished();
                }
                ARROW_ASSIGN_OR_RAISE(auto blocking, BlockOnNewResumer(task_ctx));
                resumers.push_back(std::move(blocking.first));
                ++blocked;
                return std::move(blocking.second);
              });
    return scheduler.ScheduleTaskGroup(TaskGroup("Stuck", std::move(task), 1),
                                       scheduler.MakeTaskContext());
  };
  auto await_blocked = [&](std::size_t n) {
    // A SequentialCoroScheduler group runs only while a thread waits for it.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!kSequential && blocked < n) {
      ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "the groups did not block";
      std::this_thread::yield();
    }
  };
  // Runs `fn` on another thread; if it hangs, unsticks the groups and fails.
  auto within_deadline = [&](const char* what, auto fn) {
    auto done = std::async(std::launch::async, fn);
    if (done.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
      {
        std::lock_guard<std::mutex> lock(mutex);
        unstick = true;
        for (auto& resumer : resumers) {
          resumer->Resume();
        }
      }
      ADD_FAILURE() << what << " hung";
      done.get();
      std::lock_guard<std::mutex> lock(mutex);
      unstick = false;  // so that the next groups block again
      return;
    }
    done.get();
  };
  auto freed = [&](std::size_t group) {
    // An AsyncDualPoolScheduler group ends on the executors after it is cancelled.
    for (int i = 0; i < 500 && !groups[group].expired(); ++i) {
      std::this_thread::sleep_for(kTinySleep);
    }
    return groups[group].expired();
  };

  auto handle = stuck();
  await_blocked(1);
  within_deadline("assigning over a handle", [&] {
    handle = scheduler.ScheduleTaskGroup(
        TaskGroup("Quick",
                  Task("Quick",
                       [](const TaskContext&, TaskId) -> Result<TaskStatus> {
                         return TaskStatus::Finished();
                       }),
                  1),
        scheduler.MakeTaskContext());
  });
  EXPECT_TRUE(freed(0));
  ASSERT_OK_AND_ASSIGN(auto status, scheduler.WaitTaskGroup(handle));
  EXPECT_TRUE(status.IsFinished()) << status.ToString();

  using Handle = typename decltype(holder.scheduler)::TaskGroupHandle;
  std::vector<Handle> handles;
  for (int i = 0; i < 3; ++i) {
    handles.push_back(stuck());
  }
  await_blocked(4);
  within_deadline("erasing a handle", [&] { handles.erase(handles.begin()); });
  EXPECT_TRUE(freed(1));
  // The groups the remaining handles took along were not cancelled: resumed, they
  // finish.
  {
    std::lock_guard<std::mutex> lock(mutex);
    unstick = true;
    for (auto& resumer : resumers) {
      resumer->Resume();
    }
  }
  for (auto& moved : handles) {
    ASSERT_OK_AND_ASSIGN(auto moved_status, scheduler.WaitTaskGroup(moved));
    EXPECT_TRUE(moved_status.IsFinished()) << moved_status.ToString();
  }
}

// Issue #6, suspected bug 4: a failure hook that throws on the failing task's thread
// is dropped. It must not keep the group from being cancelled (the sibling blocked on
// a resumer nothing resumes would hang), nor the next hook from running, nor replace
// the task's error. Registered after the failure, a hook runs at once and its
// exception reaches the caller.
TYPED_TEST(ScheduleTest, AFailureHookThatThrowsDoesNotKeepTheGroupFromBeingCancelled) {
  TypeParam holder;
  std::atomic<bool> armed = false;
  std::mutex mutex;
  std::vector<std::shared_ptr<Resumer>> resumers;
  bool unstick = false;
  Task task("Task",
            [&](const TaskContext& task_ctx, TaskId task_id) -> Result<TaskStatus> {
              if (task_id == 0) {
                if (!armed) {
                  std::this_thread::sleep_for(std::chrono::milliseconds(1));
                  return TaskStatus::Continue();
                }
                return Status::Invalid("the task's error");
              }
              std::lock_guard<std::mutex> lock(mutex);
              if (unstick) {
                return TaskStatus::Finished();
              }
              ARROW_ASSIGN_OR_RAISE(auto blocking, BlockOnNewResumer(task_ctx));
              resumers.push_back(std::move(blocking.first));
              return std::move(blocking.second);
            });
  auto handle = holder.scheduler.ScheduleTaskGroup(TaskGroup("Group", std::move(task), 2),
                                                   holder.scheduler.MakeTaskContext());
  holder.scheduler.OnFirstFailure(
      handle, [](std::uint64_t) { throw std::runtime_error("the hook's exception"); });
  std::atomic<int> next_hook_runs = 0;
  holder.scheduler.OnFirstFailure(handle, [&](std::uint64_t) { ++next_hook_runs; });
  armed = true;

  auto waiting = std::async(std::launch::async,
                            [&] { return holder.scheduler.WaitTaskGroup(handle); });
  if (waiting.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
    {
      std::lock_guard<std::mutex> lock(mutex);
      unstick = true;
      for (auto& resumer : resumers) {
        resumer->Resume();
      }
    }
    ADD_FAILURE() << "the group was not cancelled";
  }
  auto result = waiting.get();
  ASSERT_FALSE(result.ok()) << result->ToString();
  EXPECT_EQ(result.status().message(), "the task's error");
  EXPECT_EQ(next_hook_runs, 1);

  EXPECT_THROW(holder.scheduler.OnFirstFailure(
                   handle, [](std::uint64_t) { throw std::runtime_error("late"); }),
               std::runtime_error);
}

/// The callable of a task, or of a continuation, whose copy throws once a number of
/// copies were made and enough task instances are blocked. Each task instance blocks on
/// a resumer until `Unstick()`.
class CopiesMayThrow {
 public:
  struct State {
    /// Copies of the task's callable, and of the continuation's, that may still be
    /// made before one throws; -1: any number.
    std::atomic<int> task_copies = -1;
    std::atomic<int> continuation_copies = -1;
    /// The copy that throws waits until this many task instances are blocked.
    std::size_t throw_once_blocked = 0;
    std::atomic<std::size_t> blocked = 0;
    std::mutex mutex;
    std::vector<std::shared_ptr<Resumer>> resumers;
    bool unstick = false;

    void Unstick() {
      std::lock_guard<std::mutex> lock(mutex);
      unstick = true;
      for (auto& resumer : resumers) {
        resumer->Resume();
      }
    }
  };

  CopiesMayThrow(std::shared_ptr<State> state, bool continuation)
      : state_(std::move(state)), continuation_(continuation) {}
  CopiesMayThrow(const CopiesMayThrow& other)
      : state_(other.state_), continuation_(other.continuation_) {
    auto& copies = continuation_ ? state_->continuation_copies : state_->task_copies;
    if (copies.load() >= 0 && copies-- == 0) {
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (state_->blocked < state_->throw_once_blocked &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      throw std::runtime_error("copy failed");
    }
  }
  CopiesMayThrow(CopiesMayThrow&&) noexcept = default;
  CopiesMayThrow& operator=(const CopiesMayThrow&) = delete;
  CopiesMayThrow& operator=(CopiesMayThrow&&) = delete;

  Result<TaskStatus> operator()(const TaskContext& task_ctx, TaskId) const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->unstick) {
      return TaskStatus::Finished();
    }
    ARROW_ASSIGN_OR_RAISE(auto blocking, BlockOnNewResumer(task_ctx));
    state_->resumers.push_back(std::move(blocking.first));
    ++state_->blocked;
    return std::move(blocking.second);
  }
  Result<TaskStatus> operator()(const TaskContext&) const {
    return TaskStatus::Finished();
  }

 private:
  std::shared_ptr<State> state_;
  bool continuation_;
};

// Issue #6, suspected bug 5: `NaiveParallelScheduler::ScheduleTaskGroup` throws partway
// when a thread cannot start, or here when copying the task (or the continuation) for
// it throws. The task instances started by then are blocked: it cancels them before
// releasing their futures, which wait for them, and the exception reaches the caller.
TEST(NaiveParallelSchedulerTest, SchedulingThatThrowsPartwayCancelsWhatItStarted) {
  constexpr std::size_t kNumTasks = 4;
  for (const bool in_continuation : {false, true}) {
    SCOPED_TRACE(in_continuation ? "the continuation's copy throws"
                                 : "a task's copy throws");
    NaiveParallelScheduler scheduler;
    auto state = std::make_shared<CopiesMayThrow::State>();
    TaskGroup group("Group", Task("Task", CopiesMayThrow(state, false)), kNumTasks,
                    Continuation("Cont", CopiesMayThrow(state, true)));
    // Scheduling copies the task as it starts each task instance, then the
    // continuation.
    if (in_continuation) {
      state->continuation_copies = 0;
      state->throw_once_blocked = kNumTasks;
    } else {
      state->task_copies = 1;  // that of the second task instance throws
      state->throw_once_blocked = 1;
    }

    auto scheduling = std::async(std::launch::async, [&]() -> std::string {
      try {
        auto handle = scheduler.ScheduleTaskGroup(group, scheduler.MakeTaskContext());
        return "did not throw";
      } catch (const std::runtime_error& e) {
        return e.what();
      }
    });
    if (scheduling.wait_for(std::chrono::seconds(20)) != std::future_status::ready) {
      state->Unstick();
      ADD_FAILURE() << "the task instances started were not cancelled";
    }
    EXPECT_EQ(scheduling.get(), "copy failed");
    EXPECT_GE(state->blocked, in_continuation ? kNumTasks : 1);
  }
}

// --- Follow-ups to issue #6 ------------------------------------------------------------

namespace {

template <typename ResumerType>
class ResumerTest : public ::testing::Test {};

using ResumerTypes = ::testing::Types<detail::CallbackResumer, detail::CoroResumer,
                                      detail::SingleThreadResumer>;

struct ResumerNames {
  template <typename ResumerType>
  static std::string GetName(int) {
    if constexpr (std::is_same_v<ResumerType, detail::CallbackResumer>) {
      return "Callback";
    } else if constexpr (std::is_same_v<ResumerType, detail::CoroResumer>) {
      return "Coro";
    } else {
      static_assert(std::is_same_v<ResumerType, detail::SingleThreadResumer>);
      return "SingleThread";
    }
  }
};
TYPED_TEST_SUITE(ResumerTest, ResumerTypes, ResumerNames);

/// Registers `cb` on `resumer`, a resumer of a bundled scheduler, as a host would: with
/// no owner.
void AddHostCallback(const std::shared_ptr<Resumer>& resumer, std::function<void()> cb) {
  if (auto r = std::dynamic_pointer_cast<detail::CallbackResumer>(resumer)) {
    r->AddCallback(std::move(cb));
  } else if (auto r = std::dynamic_pointer_cast<detail::CoroResumer>(resumer)) {
    r->AddCallback(std::move(cb));
  } else if (auto r = std::dynamic_pointer_cast<detail::SingleThreadResumer>(resumer)) {
    r->AddCallback(std::move(cb));
  } else {
    ADD_FAILURE() << "unexpected resumer type";
  }
}

}  // namespace

// Resuming wakes the awaiters (the callbacks registered with an owner) before it runs
// the other callbacks, and makes every call even if some throw; then the first
// exception reaches the thread that resumed. It used to make the calls in the order
// registered and stop at the first that threw.
TYPED_TEST(ResumerTest, WakesTheAwaitersFirstAndMakesEveryCallEvenIfOneThrows) {
  auto resumer = std::make_shared<TypeParam>();
  auto owner = std::make_shared<int>(0);
  std::vector<std::string> calls;
  resumer->AddCallback([&] {
    calls.push_back("host 1");
    throw std::runtime_error("host 1 threw");
  });
  resumer->AddCallback(
      [&] {
        calls.push_back("awaiter 1");
        throw std::runtime_error("awaiter 1 threw");
      },
      owner);
  resumer->AddCallback([&] {
    calls.push_back("host 2");
    throw std::logic_error("host 2 threw");
  });
  resumer->AddCallback([&] { calls.push_back("awaiter 2"); }, owner);

  try {
    resumer->Resume();
    ADD_FAILURE() << "Resume() did not throw";
  } catch (const std::runtime_error& e) {
    EXPECT_STREQ(e.what(), "awaiter 1 threw");
  }
  EXPECT_EQ(calls,
            (std::vector<std::string>{"awaiter 1", "awaiter 2", "host 1", "host 2"}));
  EXPECT_TRUE(resumer->IsResumed());
  // Resumed once: resuming again calls nothing.
  resumer->Resume();
  EXPECT_EQ(calls.size(), 4u);
}

// A callback a host registered on a resumer, before the awaiter of the task blocked on
// it, throws when the resumer is resumed. The task is still woken and runs again, and
// the exception reaches the thread that resumed. The awaiter's wake-up used to be
// skipped: the task stayed parked for good.
TYPED_TEST(ScheduleTest, AResumeCallbackThatThrowsDoesNotLoseTheWakeUp) {
  TypeParam holder;
  auto& scheduler = holder.scheduler;
  std::mutex mutex;
  std::shared_ptr<Resumer> resumer;  // set once the task blocks
  std::atomic<int> steps = 0;
  Task task("Task", [&](const TaskContext& task_ctx, TaskId) -> Result<TaskStatus> {
    if (steps++ > 0) {
      return TaskStatus::Finished();
    }
    ARROW_ASSIGN_OR_RAISE(auto blocking, task_ctx.resumer_factory());
    AddHostCallback(blocking, [] { throw std::runtime_error("host callback threw"); });
    ARROW_ASSIGN_OR_RAISE(auto awaiter, task_ctx.awaiter_factory({blocking}));
    std::lock_guard<std::mutex> lock(mutex);
    resumer = std::move(blocking);
    return TaskStatus::Blocked(std::move(awaiter));
  });
  auto handle = scheduler.ScheduleTaskGroup(TaskGroup("Group", std::move(task), 1),
                                            scheduler.MakeTaskContext());

  // Resumes on another thread, once the task blocked: a SequentialCoroScheduler group
  // runs only while a thread waits for it.
  auto resuming = std::async(std::launch::async, [&]() -> std::string {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    std::shared_ptr<Resumer> blocked_on;
    while (blocked_on == nullptr) {
      if (std::chrono::steady_clock::now() > deadline) {
        return "the task did not block";
      }
      std::this_thread::yield();
      std::lock_guard<std::mutex> lock(mutex);
      blocked_on = resumer;
    }
    try {
      blocked_on->Resume();
    } catch (const std::runtime_error& e) {
      return e.what();
    }
    return "Resume() did not throw";
  });
  auto waiting =
      std::async(std::launch::async, [&] { return scheduler.WaitTaskGroup(handle); });
  if (waiting.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
    scheduler.CancelTaskGroup(handle);  // wakes the task
    ADD_FAILURE() << "the task blocked on the resumer was not woken";
  }
  ASSERT_OK_AND_ASSIGN(auto status, waiting.get());
  EXPECT_TRUE(status.IsFinished()) << status.ToString();
  EXPECT_EQ(resuming.get(), "host callback threw");
  EXPECT_EQ(steps, 2);
}

// A cancel stops what comes next, not the steps already running. A group whose task
// instances all finish in the steps they were in when it was cancelled finishes, unless
// it has a continuation: that does not run once the group is cancelled, and the group
// ends `Cancelled`, as with the Rust schedulers. The continuation used to run, and its
// result was the group's.
TYPED_TEST(ScheduleTest, ACancelledGroupDoesNotRunItsContinuation) {
  // Steps of a SequentialCoroScheduler group never overlap: one task instance.
  constexpr std::size_t kNumTasks =
      std::is_same_v<TypeParam, SequentialCoroSchedulerHolder> ? 1 : 2;
  for (const bool with_continuation : {false, true}) {
    SCOPED_TRACE(with_continuation ? "with a continuation" : "without a continuation");
    TypeParam holder;
    auto& scheduler = holder.scheduler;
    std::atomic<std::size_t> inside = 0;
    std::atomic<bool> go = false, continued = false;
    Task task("Finishing", [&](const TaskContext&, TaskId) -> Result<TaskStatus> {
      ++inside;
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (!go && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      return TaskStatus::Finished();
    });
    std::optional<Continuation> cont;
    if (with_continuation) {
      cont.emplace("Cont", [&](const TaskContext&) -> Result<TaskStatus> {
        continued = true;
        return TaskStatus::Finished();
      });
    }
    auto handle = scheduler.ScheduleTaskGroup(
        TaskGroup("Group", std::move(task), kNumTasks, std::move(cont)),
        scheduler.MakeTaskContext());
    // Waits on another thread: a SequentialCoroScheduler group runs only while a thread
    // waits for it.
    auto waiting =
        std::async(std::launch::async, [&] { return scheduler.WaitTaskGroup(handle); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (inside < kNumTasks && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    ASSERT_EQ(inside, kNumTasks) << "the steps did not start";
    scheduler.CancelTaskGroup(handle);
    go = true;
    ASSERT_EQ(waiting.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    ASSERT_OK_AND_ASSIGN(auto status, waiting.get());
    if (with_continuation) {
      EXPECT_TRUE(status.IsCancelled()) << status.ToString();
      EXPECT_FALSE(continued) << "the continuation ran";
    } else {
      EXPECT_TRUE(status.IsFinished()) << status.ToString();
    }
  }
}

}  // namespace bp::schedule::test
