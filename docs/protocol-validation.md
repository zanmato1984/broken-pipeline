# Protocol validation: the bundled schedulers

`broken_pipeline::schedule` is an optional compiled library with four schedulers and
`RunPipeline`. **It exists to validate the protocol, not as a component for others to
adopt.** Broken Pipeline's promise is that it works whatever the host looks like; these
schedulers check that promise by running the same operators and the same runtimes under
host models that have little in common:

| Scheduler | Host model it stands for |
|---|---|
| `AsyncDualPoolScheduler` | shared, long-lived CPU and IO pools (Folly executors); `TaskHint` picks the pool, and the step after `Yield` runs on IO |
| `NaiveParallelScheduler` | one thread per lane (`std::async`), parked on a condition variable while blocked |
| `ParallelCoroScheduler` | each task as a C++20 coroutine, on a pool of its own per task group |
| `SequentialCoroScheduler` | no threads of its own: one process-wide engine, driven by whichever thread is waiting, interleaving task instances round-robin |

Each one is also a worked mapping of the protocol onto that model (see
[adoption-guide.md](adoption-guide.md#worked-mappings)): Traits, resumer and awaiter
factories, the driving loop, and the orchestration in `RunPipeline`. A host should
write its own mapping to its own scheduler rather than adopt one of these.

The library binds the protocol to Apache Arrow (`bp::schedule::Traits`, re-exporting
`bp::traits::arrow`) and needs Arrow, Folly and glog.

## What it contains

- The Arrow binding: `bp::schedule::Traits`, `Batch`, `Status`, `Result<T>`.
- Resumer and awaiter pairs under `include/broken_pipeline/schedule/detail/`:
  `CallbackResumer` with `ConditionalAwaiter` or `FutureAwaiter`, `CoroResumer` with
  `CoroAwaiter`, and `SingleThreadResumer` with `SingleThreadAwaiter`. Resumers hold
  their awaiters weakly, so a resumer that never fires leaks nothing, and they drop the
  callbacks of awaiters that are gone. Resuming wakes the awaiters first, then makes
  every callback even if one throws, and rethrows the first exception.
- The four schedulers above.
- `RunPipeline` (`run_pipeline.h`), which runs a whole compiled pipeline on any of them.

## Scheduler semantics

All four give a task group the same semantics, so the tests can hold them to one
standard:

- The result is the error of the first task to fail (steps already running when the
  group is cancelled may fail too, often because of it); else `Cancelled()` if any task
  instance was cancelled, or if the group was cancelled and has a continuation (which
  then does not run); else the continuation's result (`Finished()` without one).
- An exception thrown by a task or continuation becomes an error
  (`task '<name>' threw: <what>`).
- The first task instance to fail cancels the group: siblings waiting on an awaiter are
  woken, and no task instance runs again. A sibling blocked on a resumer that only the
  failed task would have resumed therefore does not hang the group.
- Per-step task statuses are recorded only when the caller passes a `statuses` vector.
- `CancelTaskGroup(handle)` cancels a scheduled group from any thread the same way:
  steps already running finish, no task instance runs another step, and the
  continuation does not run. The group then ends with the error of a task that failed;
  else `Cancelled()` if a task instance was cancelled or the group has a continuation;
  else `Finished()`, every task instance having finished in the step it was running.
  Wait for it afterwards.
- `OnFirstFailure(handle, hook)` calls `hook(sequence)` as soon as a task instance of
  the group fails, before the group ends. `sequence` orders the failure in time among
  the task failures of every group in the process; a hook registered after the failure
  gets the failure's number, not one of its own. A hook should not throw: an exception
  it throws is dropped, and the group still reports the task's error.
- A group is waited for once: waiting again returns an error. `SequentialCoroScheduler`
  lets any number of threads wait and returns the result to each.
- Destroying a handle without waiting for it, or assigning over it (erasing it from a
  vector, say), cancels its group. With `NaiveParallelScheduler`,
  `ParallelCoroScheduler` and `SequentialCoroScheduler` the destructor then waits until
  no thread runs the group's tasks; with `AsyncDualPoolScheduler` it returns at once and
  the group ends on the executors.
- A task of `AsyncDualPoolScheduler` must not wait for a group of the same scheduler: it
  would hold a worker that the group may need. Such a wait (`WaitTaskGroup`,
  `ScheduleAndWait`) returns `Status::Invalid` instead of deadlocking, and
  `IsWorkerThread()` tells whether the calling thread is one of its workers.

## RunPipeline

`bp::schedule::RunPipeline(scheduler, exec, task_ctx)` runs a compiled pipeline in the
order of [adoption-guide.md](adoption-guide.md#6-running-a-pipeline):

- it starts the sink's backend;
- it runs each pipelinexe in turn: its sources' backends are started, their frontends
  run, the stage runs, and the backends are waited for;
- it runs the sink's frontends and waits for the sink's backend.

It stops once a group fails or ends otherwise, and returns the first failure to happen,
in time: each failure takes a process-wide sequence number as it happens, even when a
task fails before its group has finished starting. Say a stage fails while one of its
lanes is still in a long step, and meanwhile a backend fails because the stage stopped
feeding it: the backend's group ends first, but the stage's error is returned. A
backend that fails while another group runs (for example a stage blocked on the data
that backend was to fetch) cancels that group, and the backend's error is returned, not
the `Cancelled()` of the group the run cancelled because of it.

A `CancellationToken` passed as the last argument stops the run from another thread (a
query abort): the run returns `Cancelled()`. Several runs may share a token, such as the
pipelines on both sides of a join; cancelling it stops all of them. For stopping early
because the result is complete, use the convention in
[design.md](design.md#early-termination) instead, which ends the run `Finished()`.

In every case the backends still running are cancelled and waited for before
`RunPipeline` returns, and an exception thrown by an operator hook it calls becomes an
error. Every backend must end on its own once its work is done: `RunPipeline` waits for
each one. Called on a worker thread of an `AsyncDualPoolScheduler` (by a task of the
scheduler it would run on), it starts nothing and returns `Status::Invalid`.

```cpp
#include <broken_pipeline/schedule/async_dual_pool_scheduler.h>
#include <broken_pipeline/schedule/run_pipeline.h>

struct QueryContext {
  const char* query_name = "demo";
};

QueryContext ctx{};
bp::schedule::AsyncDualPoolScheduler scheduler(8, 2);

auto exec = bp::schedule::Compile(pipeline, /*dop=*/8);
auto result = bp::schedule::RunPipeline(scheduler, exec, scheduler.MakeTaskContext(&ctx));

// Or one task group at a time:
bp::schedule::TaskGroup group = exec.Pipelinexes()[0].PipeExec().TaskGroup();
auto status = scheduler.ScheduleAndWait(group, &ctx);
```

## How the tests use it

The schedule tests run every scheduler-level case on all four schedulers (typed tests
named after the scheduler, such as `ScheduleTest/ParallelCoro.X`), with both runtimes,
under AddressSanitizer, UndefinedBehaviorSanitizer and ThreadSanitizer. A behavior that
holds on all four is a behavior of the protocol, not of one host model.

## Overhead

`benchmarks/scheduler_overhead.cpp` (configure with both
`-DBROKEN_PIPELINE_BUILD_SCHEDULE=ON` and `-DBROKEN_PIPELINE_BUILD_BENCHMARKS=ON`) runs
pipelines at dop 4 with `RunPipeline` on each scheduler and reports three costs:

- per batch flowing from a source through one pipe into a sink, per lane, including
  the runtime's own ~21 ns;
- per batch whose sink blocks once, on a resumer that has already fired (a round trip
  through an awaiter);
- per run of a pipeline with one batch per lane and a source backend (the fixed cost of
  a `RunPipeline`).

On an Apple M4 Max (Release, Apple Clang):

| scheduler | ns per batch | ns per blocked batch | µs per run |
|---|---|---|---|
| `AsyncDualPoolScheduler` | 133 | 3900 | 52 |
| `NaiveParallelScheduler` | 47 | 1300 | 52 |
| `ParallelCoroScheduler` | 64 | 1400 | 70 |
| `SequentialCoroScheduler` | 188 | 1100 | 19 |

A step costs tens of nanoseconds, but a block costs microseconds, and so does a run.
How much of that a real host pays depends on its own scheduler, not on these.

## Build and link

- Configure with `-DBROKEN_PIPELINE_BUILD_SCHEDULE=ON`.
- Link against `broken_pipeline::schedule`, which pulls in Arrow, Folly and glog.
- When building as a subproject, the host must define `Arrow::arrow` before enabling the
  library. When building standalone, CMake runs `find_package(Arrow CONFIG REQUIRED)` and
  aliases `Arrow::arrow` if only the shared or static targets exist.
