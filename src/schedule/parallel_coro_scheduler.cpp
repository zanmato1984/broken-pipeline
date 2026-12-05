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

#include <broken_pipeline/schedule/parallel_coro_scheduler.h>

#include <broken_pipeline/schedule/detail/task_group_runtime.h>

#include <algorithm>
#include <condition_variable>
#include <coroutine>
#include <deque>
#include <exception>
#include <future>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

namespace bp::schedule {

namespace {

/// Ready coroutines of one task group, plus how many of them have completed.
class CoroReadyQueue {
 public:
  explicit CoroReadyQueue(std::size_t num_coros) : num_coros_(num_coros) {}

  void Enqueue(std::coroutine_handle<> h) {
    std::lock_guard<std::mutex> lock(mutex_);
    ready_.push_back(h);
    cv_.notify_one();
  }

  /// Returns the next ready coroutine, or a null handle once every coroutine is done.
  std::coroutine_handle<> DequeueOrWait() {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait(lock, [&]() { return !ready_.empty() || done_ == num_coros_; });
    if (ready_.empty()) {
      return {};
    }
    auto h = ready_.front();
    ready_.pop_front();
    return h;
  }

  /// Called by each coroutine as it reaches its final suspend point. Counting here,
  /// rather than by checking `done()` after `resume()`, is what makes it exact: once a
  /// coroutine suspends, another worker may resume (and finish) it at any time.
  void MarkDone() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (++done_ == num_coros_) {
      cv_.notify_all();
    }
  }

  struct YieldAwaiter {
    CoroReadyQueue* queue;

    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) noexcept { queue->Enqueue(h); }
    void await_resume() const noexcept {}
  };

  YieldAwaiter Yield() { return YieldAwaiter{this}; }

 private:
  const std::size_t num_coros_;
  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<std::coroutine_handle<>> ready_;
  std::size_t done_ = 0;
};

/// State shared by the coroutines of one task group.
struct GroupRun {
  GroupRun(Task task, TaskContext task_ctx, std::size_t num_tasks, bool record_statuses,
           std::shared_ptr<detail::GroupCancellation> cancellation)
      : task(std::move(task)),
        task_ctx(std::move(task_ctx)),
        queue(num_tasks),
        cancellation(std::move(cancellation)),
        results(num_tasks, TaskStatus::Continue()) {
    task_statuses.reserve(num_tasks);
    for (std::size_t i = 0; i < num_tasks; ++i) {
      task_statuses.push_back(
          record_statuses ? std::make_shared<std::vector<TaskStatus>>() : nullptr);
    }
  }

  Task task;
  TaskContext task_ctx;
  CoroReadyQueue queue;
  std::shared_ptr<detail::GroupCancellation> cancellation;
  std::vector<Result<TaskStatus>> results;
  std::vector<std::shared_ptr<std::vector<TaskStatus>>> task_statuses;
};

struct TaskCoro {
  struct promise_type {
    // The coroutine's own arguments, so the promise can report completion and errors.
    promise_type(GroupRun& run, TaskId task_id) : run(run), task_id(task_id) {}

    TaskCoro get_return_object() {
      return TaskCoro{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() noexcept { return {}; }

    struct FinalAwaiter {
      bool await_ready() const noexcept { return false; }
      void await_suspend(std::coroutine_handle<promise_type> h) noexcept {
        h.promise().run.queue.MarkDone();
      }
      void await_resume() const noexcept {}
    };
    FinalAwaiter final_suspend() noexcept { return {}; }

    void return_void() noexcept {}

    void unhandled_exception() noexcept {
      try {
        std::rethrow_exception(std::current_exception());
      } catch (const std::exception& e) {
        run.results[task_id] = Status::UnknownError("ParallelCoroScheduler: ", e.what());
      } catch (...) {
        run.results[task_id] =
            Status::UnknownError("ParallelCoroScheduler: unknown exception");
      }
      run.cancellation->Fail(task_id);
    }

    GroupRun& run;
    TaskId task_id;
  };

  explicit TaskCoro(std::coroutine_handle<promise_type> handle) : handle(handle) {}

  TaskCoro(TaskCoro&& other) noexcept : handle(std::exchange(other.handle, {})) {}
  TaskCoro& operator=(TaskCoro&&) = delete;
  TaskCoro(const TaskCoro&) = delete;
  TaskCoro& operator=(const TaskCoro&) = delete;

  ~TaskCoro() {
    if (handle) {
      handle.destroy();
    }
  }

  std::coroutine_handle<promise_type> handle;
};

std::size_t DefaultWorkerCount(std::size_t num_tasks) {
  std::size_t hw = static_cast<std::size_t>(std::thread::hardware_concurrency());
  if (hw == 0) {
    hw = 4;
  }
  return std::max<std::size_t>(1, std::min(num_tasks, hw));
}

TaskCoro RunTask(GroupRun& run, TaskId task_id) {
  auto& result = run.results[task_id];
  auto schedule = [&run](std::coroutine_handle<> h) { run.queue.Enqueue(h); };

  while (true) {
    if (result->IsYield()) {
      co_await run.queue.Yield();
    } else if (result->IsBlocked()) {
      auto awaiter = std::dynamic_pointer_cast<detail::CoroAwaiter>(result->GetAwaiter());
      if (awaiter == nullptr) {
        run.cancellation->Fail(task_id);
        result = Status::Invalid(
            "ParallelCoroScheduler expects awaiter type detail::CoroAwaiter");
        co_return;
      }
      if (run.cancellation->Park(task_id, [awaiter]() { awaiter->Interrupt(); })) {
        co_await awaiter->Await(schedule);
        run.cancellation->Unpark(task_id);
      }
    }
    if (run.cancellation->IsCancelled()) {
      result = TaskStatus::Cancelled();
      co_return;
    }

    result = detail::InvokeTask(run.task, run.task_ctx, task_id);
    if (!result.ok()) {
      run.cancellation->Fail(task_id);
      co_return;
    }
    if (auto& status_log = run.task_statuses[task_id]; status_log != nullptr) {
      status_log->push_back(*result);
    }
    if (result->IsFinished() || result->IsCancelled()) {
      co_return;
    }
  }
}

Result<TaskStatus> RunGroup(GroupRun& run, const std::optional<Continuation>& cont,
                            std::vector<TaskStatus>* statuses) {
  const auto num_tasks = run.results.size();
  std::vector<TaskCoro> coros;
  coros.reserve(num_tasks);
  for (TaskId task_id = 0; task_id < num_tasks; ++task_id) {
    coros.push_back(RunTask(run, task_id));
    run.queue.Enqueue(coros.back().handle);
  }

  {
    std::vector<std::jthread> workers;
    const auto num_workers = DefaultWorkerCount(num_tasks);
    workers.reserve(num_workers);
    for (std::size_t i = 0; i < num_workers; ++i) {
      workers.emplace_back([&run]() {
        while (auto h = run.queue.DequeueOrWait()) {
          h.resume();
        }
      });
    }
  }  // joins the workers

  return detail::FinishTaskGroup(run.results, cont, run.task_ctx, run.task_statuses,
                                 statuses, run.cancellation->FirstFailure());
}

}  // namespace

TaskContext ParallelCoroScheduler::MakeTaskContext(const void* context) const {
  TaskContext task_ctx;
  task_ctx.context = context;
  task_ctx.resumer_factory = []() -> Result<std::shared_ptr<Resumer>> {
    return std::make_shared<detail::CoroResumer>();
  };
  task_ctx.awaiter_factory = [](std::vector<std::shared_ptr<Resumer>> resumers)
      -> Result<std::shared_ptr<Awaiter>> {
    ARROW_ASSIGN_OR_RAISE(auto awaiter, detail::CoroAwaiter::MakeCoroAwaiter(
                                            /*num_readies=*/1, std::move(resumers)));
    return std::static_pointer_cast<Awaiter>(std::move(awaiter));
  };
  return task_ctx;
}

ParallelCoroScheduler::TaskGroupHandle ParallelCoroScheduler::ScheduleTaskGroup(
    const TaskGroup& group, TaskContext task_ctx,
    std::vector<TaskStatus>* statuses) const {
  auto statuses_shared =
      statuses != nullptr
          ? std::shared_ptr<std::vector<TaskStatus>>(statuses, [](auto*) {})
          : std::make_shared<std::vector<TaskStatus>>();

  const auto num_tasks = group.NumTasks();
  auto cancellation = std::make_shared<detail::GroupCancellation>(num_tasks);
  auto fut = std::async(
      std::launch::async,
      [task = group.Task(), cont = group.Continuation(), num_tasks,
       task_ctx = std::move(task_ctx), statuses = statuses_shared,
       record = statuses != nullptr, cancellation]() mutable -> Result<TaskStatus> {
        // Statuses are recorded only on request: a long-running group
        // would otherwise keep every step's status until it finishes.
        GroupRun run(std::move(task), std::move(task_ctx), num_tasks, record,
                     std::move(cancellation));
        return RunGroup(run, cont, statuses.get());
      });

  return TaskGroupHandle{std::move(fut), std::move(statuses_shared), cancellation,
                         detail::CancelOnDrop(cancellation)};
}

Result<TaskStatus> ParallelCoroScheduler::WaitTaskGroup(TaskGroupHandle& handle) const {
  if (!handle.future.valid()) {
    return Status::Invalid(
        "ParallelCoroScheduler: the task group was waited for already");
  }
  return handle.future.get();
}

void ParallelCoroScheduler::CancelTaskGroup(const TaskGroupHandle& handle) const {
  if (handle.cancellation != nullptr) {
    handle.cancellation->Cancel();
  }
}

void ParallelCoroScheduler::OnFirstFailure(const TaskGroupHandle& handle,
                                           std::function<void()> hook) const {
  if (handle.cancellation != nullptr) {
    handle.cancellation->OnFirstFailure(std::move(hook));
  }
}

Result<TaskStatus> ParallelCoroScheduler::ScheduleAndWait(
    const TaskGroup& group, const void* context,
    std::vector<TaskStatus>* statuses) const {
  auto task_ctx = MakeTaskContext(context);
  auto handle = ScheduleTaskGroup(group, std::move(task_ctx), statuses);
  return WaitTaskGroup(handle);
}

}  // namespace bp::schedule
