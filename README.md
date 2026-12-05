# Broken Pipeline

Broken Pipeline is a header-only C++20 library that defines protocols for building
batch-at-a-time execution pipelines that can be driven without blocking threads. It is
traits-based: you provide the batch type and your status/result transport.

This repository contains:
- Core headers under `include/broken_pipeline/`
- An optional Arrow/Folly-based scheduler library under `include/broken_pipeline/schedule/`
  and `src/schedule/`
- Unit tests under `tests/`: `tests/core/` needs only GoogleTest; the rest also need
  Apache Arrow, Folly and glog

See [CHANGELOG.md](CHANGELOG.md) for what changed.

## Goals

- Provide minimal interfaces between operators, a pipeline runtime, and a scheduler.
- Make operator execution small-step and resumable.
- Avoid coupling to any particular data structure library or async runtime.

## Non-goals

- Concrete operators.
- A scheduler, thread pool, async runtime or engine loop in the core, which stays
  scheduler-agnostic. (The optional `broken_pipeline::schedule` library, documented
  below, provides Arrow-based schedulers and `RunPipeline` for hosts that want them.)
- Early termination: a pipe or sink cannot end the stream for its upstream (as a
  `LIMIT` would); `FINISHED` from a pipe or sink is a protocol violation. A host can
  stop a whole run instead (`CancellationToken`).

## Public API and layout

Core public symbols are in namespace bp. Optional adapters live under `bp::traits::*`
(for example, `bp::traits::arrow`).

Headers:
- `include/broken_pipeline/broken_pipeline.h` (umbrella header)
- `include/broken_pipeline/concepts.h`
- `include/broken_pipeline/task.h`
- `include/broken_pipeline/operator.h`
- `include/broken_pipeline/pipeline.h`
- `include/broken_pipeline/pipeline_exec.h`
- `include/broken_pipeline/traits/arrow.h` (optional Apache Arrow Traits adapter)

Optional schedule runtime (Apache Arrow + Folly, re-exporting Arrow traits):
- `include/broken_pipeline/schedule/traits.h`
- `include/broken_pipeline/schedule/naive_parallel_scheduler.h`
- `include/broken_pipeline/schedule/async_dual_pool_scheduler.h`
- `include/broken_pipeline/schedule/parallel_coro_scheduler.h`
- `include/broken_pipeline/schedule/sequential_coro_scheduler.h`
- `include/broken_pipeline/schedule/run_pipeline.h` (`RunPipeline`, for any of the four)
- `include/broken_pipeline/schedule/detail/*`: the resumer/awaiter pairs the schedulers
  use (`CallbackResumer` with `ConditionalAwaiter` or `FutureAwaiter`, `CoroResumer` with
  `CoroAwaiter`, `SingleThreadResumer` with `SingleThreadAwaiter`)

CMake targets:
- `broken_pipeline::broken_pipeline` (header-only INTERFACE target)
- `broken_pipeline::schedule` (optional compiled library; see Schedule runtime)

Both are available from a subproject (`add_subdirectory`) and from an installed package
(`cmake --install`, then `find_package(broken_pipeline CONFIG REQUIRED)`);
`tests/install-consumer` is a minimal consumer of the installed package.

Include everything:

```cpp
#include <broken_pipeline/broken_pipeline.h>
```

## Terminology

- Batch: `Traits::Batch`
- DOP: degree of parallelism, used as the number of task instances in a stage
- TaskId: 0..dop-1 index within a `TaskGroup` (`std::size_t`)
- ThreadId: execution lane id passed to operators (`std::size_t`); the reference runtime uses `ThreadId = TaskId`
- Channel: one source plus a linear chain of pipes feeding a shared sink
- Pipelinexe: one compiled executable stage (a set of channels sharing a sink)
- Implicit source: a SourceOp created by a pipe or sink to start a downstream stage
- Drain: a tail-output callback invoked after the upstream source is exhausted

## Traits

Broken Pipeline is parameterized by a Traits type that satisfies `bp::PipelineBreaker`
(`include/broken_pipeline/concepts.h`).

If you use Apache Arrow, the optional adapter lives in
`include/broken_pipeline/traits/arrow.h` under `bp::traits::arrow`. The schedule
runtime re-exports it via `bp::schedule::Traits` in
`include/broken_pipeline/schedule/traits.h`. Hosts that include the Arrow adapter are
responsible for providing Arrow include paths and link libraries.

Your Traits must provide:
- `using Batch = ...;` (movable)
- `using Status = ...;` with `Status::OK()` and `status.ok()`
- `template<class T> using Result = ...;` with an Arrow-like surface:
  - `result.ok()`, `result.status()`, `result.ValueOrDie()`
  - constructible from `T` (success) and `Status` (error)

Optionally, `static Status ProtocolError(std::string_view message);`. With it, an operator
that breaks the `OpOutput` protocol (for example a sink returning `PIPE_EVEN`) fails the
plan with that status, like any operator error. Without it, the runtime prints `message`
and aborts: carrying on would silently drop or misroute batches. The Arrow adapter
defines it (as `arrow::Status::Invalid`).

Minimal example (no dependencies):

```cpp
#include <string>
#include <utility>
#include <variant>

struct Status {
  static Status OK() { return Status(); }
  Status() = default;
  explicit Status(std::string msg) : msg_(std::move(msg)) {}

  bool ok() const { return msg_.empty(); }
  const std::string& message() const { return msg_; }

 private:
  std::string msg_;
};

template<class T>
class Result {
 public:
  Result(T value) : data_(std::move(value)) {}
  Result(Status status) : data_(std::move(status)) {}

  bool ok() const { return std::holds_alternative<T>(data_); }
  Status status() const { return ok() ? Status::OK() : std::get<Status>(data_); }

  T& ValueOrDie() & { return std::get<T>(data_); }
  const T& ValueOrDie() const & { return std::get<T>(data_); }
  T ValueOrDie() && { return std::move(std::get<T>(data_)); }

 private:
  std::variant<T, Status> data_;
};

struct Traits {
  using Batch = MyBatch;
  using Status = ::Status;

  template<class T>
  using Result = ::Result<T>;
};
```

## Task protocol

The core task types are defined in `include/broken_pipeline/task.h`:
- `bp::TaskStatus`
- `bp::Task<Traits>`
- `bp::TaskGroup<Traits>`
- `bp::Continuation<Traits>`
- `bp::Resumer`, `bp::Awaiter`
- `bp::TaskContext<Traits>`

`TaskContext` carries an optional, type-erased query context pointer:
- `const void* context` (may be null)
- `ContextAs<T>()` / `ContextRef<T>()` helpers to recover the concrete type

Task and continuation entrypoints return `bp::TaskResult<Traits>`, which is an alias of
`Traits::Result<bp::TaskStatus>`.

TaskStatus codes:
- Continue: the task is runnable and should be invoked again.
- Blocked(awaiter): the task cannot make progress; the scheduler must wait/suspend on awaiter.
- Yield: the task requests a yield point before continuing.
- Finished: the task completed successfully.
- Cancelled: the task was cancelled (typically due to a sibling error).

Blocked is built out of scheduler-owned primitives:
- Operators return `OpOutput::Blocked(resumer)`.
- The task groups one or more resumers into a `TaskStatus::Blocked(awaiter)` using
  `TaskContext::awaiter_factory`.
- Some non-scheduler event source calls `Resumer::Resume()` when the awaited condition is
  satisfied. This is often driven by an operator (for example, a backend task completing IO
  or emitting a batch that unblocks downstream).
- The scheduler is responsible for observing resumed resumers and rescheduling the blocked
  task instance.

Compatibility note:
- `Resumer` and `Awaiter` are intentionally opaque to Broken Pipeline and can be implemented
  with synchronous primitives (for example, condition variables), asynchronous primitives
  (for example, promise/future style), or coroutines.

## Operator protocol

The operator interfaces and OpOutput are defined in `include/broken_pipeline/operator.h`:
- `bp::SourceOp<Traits>`
- `bp::PipeOp<Traits>`
- `bp::SinkOp<Traits>`
- `bp::OpOutput<Traits>`

Operator callbacks return `bp::OpResult<Traits>`, which is an alias of
`Traits::Result<bp::OpOutput<Traits>>`.

Notation:
- `TaskContext` means `bp::TaskContext<Traits>`
- `ThreadId` means `bp::ThreadId`
- `Batch` means `typename Traits::Batch`
- `OpResult` means `bp::OpResult<Traits>`

Callback signatures:
- Source: `OpResult(const TaskContext&, ThreadId)`
- Pipe: `OpResult(const TaskContext&, ThreadId, std::optional<Batch>)`
- Drain: `OpResult(const TaskContext&, ThreadId)`
- Sink: `OpResult(const TaskContext&, ThreadId, std::optional<Batch>)`

Input conventions for Pipe and Sink:
- input has a value: a new upstream batch
- input is nullopt: re-enter the operator callback to continue (after has-more, after a
  blocked wake-up, or as part of a yield handshake)

Terminology note:
- Re-entering an operator means the pipeline runtime invokes the operator callback again
  (often with input=nullopt). This is distinct from `Resumer::Resume()`, which is the
  wake-up mechanism used for `OpOutput::Blocked(resumer)`.

OpOutput codes:
- `PIPE_SINK_NEEDS_MORE`: the operator needs more upstream input and did not produce an output batch.
- `PIPE_EVEN(batch)`: the operator produced one output batch and can accept another upstream input batch immediately.
- `SOURCE_PIPE_HAS_MORE(batch)`: the operator produced one output batch and requires a follow-up re-entry with input=nullopt to emit more pending output before it can accept another upstream input batch.
- `BLOCKED(resumer)`: the operator cannot make progress until `Resumer::Resume()` is called on the resumer.
- `PIPE_YIELD`: yield request from the operator.
- `PIPE_YIELD_BACK`: yield-back signal from a previously yielding operator, indicating the
  yield-required long synchronous step has completed and it should be scheduled back to a
  CPU-oriented pool.
- `FINISHED(optional batch)`: end-of-stream; may carry a final output batch.
- `CANCELLED`: reported by the runtimes once a plan is cancelled. Operators never
  return it: that is a protocol violation.

Typical uses for `PIPE_YIELD`:
- Operators can use `PIPE_YIELD` as a cooperative scheduling point before a long synchronous
  action, such as spilling to disk on the fly. A scheduler can move the task to an IO pool
  for that work.
- On the first re-entry after yielding, the operator returns `PIPE_YIELD_BACK` to indicate
  the long synchronous step has completed and execution can migrate back to a CPU pool.
- This yield/yield-back handshake provides a natural two-phase scheduling point: run the
  yielded step in an IO pool, then schedule subsequent work back on a CPU pool.

Contracts for the reference runtime in `include/broken_pipeline/pipeline_exec.h`:
- `SourceOp::Source()` must return one of:
  - `OpOutput::SourcePipeHasMore(batch)`
  - `OpOutput::Finished(optional batch)`
  - `OpOutput::Blocked(resumer)`
  - an error Result
- `PipeOp::Pipe()` must return one of:
  - `OpOutput::PipeSinkNeedsMore()`
  - `OpOutput::PipeEven(batch)`
  - `OpOutput::SourcePipeHasMore(batch)`
  - `OpOutput::Blocked(resumer)`
  - `OpOutput::PipeYield()`, then later `OpOutput::PipeYieldBack()` on the next re-entry
    (input=nullopt)
  - an error Result
- `PipeOp::Drain()` is called only after the upstream source returned `Finished()`. It must return one of:
  - `OpOutput::SourcePipeHasMore(batch)`
  - `OpOutput::Finished(optional batch)`
  - `OpOutput::Blocked(resumer)`
  - `OpOutput::PipeYield()`, then later `OpOutput::PipeYieldBack()` on the next re-entry
    (input=nullopt)
  - an error Result
- `SinkOp::Sink()` must return one of:
  - `OpOutput::PipeSinkNeedsMore()`
  - `OpOutput::Blocked(resumer)`
  - an error Result
  The sink must not return output batches.

### Frontend/Backend task groups and TaskHint

- `SourceOp::Frontend()` returns a list of task groups the host schedules before running the
  pipelinexe(s) that invoke its `Source()` callback.
- `SinkOp::Frontend()` returns a list of task groups the host schedules strictly after the
  pipelinexe(s) feeding the sink have finished.
- `SourceOp::Backend()` and `SinkOp::Backend()` return an optional task group the host
  typically schedules before running the main stage work, often to initiate or wait on IO
  readiness (for example, synchronous IO reading/dequeueing from a queue, or asynchronous
  IO waiting on callbacks/signals).
- `TaskHint` is the scheduler hint that marks tasks as CPU vs IO.
- A typical orchestration pattern is to use frontend/backend to split work into distinct
  computation stages and use `TaskHint` so a scheduler can route CPU-bound work and IO-bound
  work to different pools.
- A common convention is to treat frontend work as primarily CPU-bound and backend work as
  primarily IO-bound, but Broken Pipeline does not enforce this split; it is defined by the
  host scheduler and operator implementations.
- Examples:
  - A hash join build can be modeled as a `SinkOp` whose `Sink()` ingests the build side and
    whose frontend builds the hash table (often in parallel at the pipeline DOP). Its backend
    can be used to start or wait on IO-heavy work (for example, preparing spill files or
    awaiting IO completion).
  - In a right outer join, a hash join probe operator may need a post-probe scan of the build
    side to output unmatched rows. That scan phase can be represented as a pipe-provided
    `ImplicitSource()`, which becomes a new downstream pipelinexe. The implicit source can
    also expose a frontend for preparatory work such as partitioning the hash table, distinct
    from its per-lane scanning work implemented in `Source()`.
  - File reads/writes and network RPCs are typically IO-bound and are good candidates for
    tasks with `TaskHint::Type::IO`.

## Pipelines and compilation

Pipeline graph type:
- `bp::Pipeline<Traits>` in `include/broken_pipeline/pipeline.h`

A Pipeline contains:
- name
- channels: each channel has a SourceOp pointer and a vector of PipeOp pointers
- a single shared SinkOp pointer

Multiple channels in one pipelinexe:
- A single pipeline stage can have multiple channels feeding the same sink. This is useful
  for union-all-like fan-in operators where either child can produce output into the same
  downstream sink.
- Operators keep their state per lane (`ThreadId`), not per channel, so a lane's channels
  interleave their calls into the shared sink: while the sink has one channel blocked,
  another may bring it a batch on the same lane. A sink applying per-lane backpressure
  blocks that channel too (returning the same resumer is fine: a blocked task waits on
  each resumer once).
- Channels may also share pipes (fan-in into one operator, for example a probe fed by
  both inputs of a union); channels that share a pipe must share every pipe after it.
  The runtimes keep each lane's calls into a shared pipe well-formed: a channel does not
  feed the pipe while another has output pending in it (after `SOURCE_PIPE_HAS_MORE`,
  `BLOCKED`, `PIPE_YIELD` or `PIPE_YIELD_BACK`), and the pipe is drained once per lane,
  after all of its inputs are exhausted.
- A pipe after a pipe with an implicit source runs in several pipelinexes (the
  implicit source's channel continues with it). It is drained only in the last of them,
  once every channel feeding it has finished; `Pipelinexe::Drains(channel, position)`
  says where.

Compilation:
- `bp::Compile(pipeline, dop)` in `include/broken_pipeline/pipeline_exec.h` produces
  `bp::PipelineExec<Traits>`.
- Compilation splits a pipeline into an ordered list of Pipelinexes when a pipe returns a
  non-null `PipeOp::ImplicitSource()`.
- Only `PipeOp::ImplicitSource()` creates stage boundaries today. `SinkOp::ImplicitSource()`
  exists for host-level orchestration but is not used by `bp::Compile`. One example is an
  aggregation implemented as a sink that uses `SinkOp::ImplicitSource()` to provide a source
  for emitting group-by results into a subsequent pipeline stage.
- Pipelinexes are ordered by data dependency: the pipelinexe that reads an implicit source
  comes after every pipelinexe with a channel that runs the pipe producing it. When several
  channels share that pipe, the implicit source is read only after all of them are done.
- `bp::Compile` rejects pipelines it cannot run, throwing `std::invalid_argument` with the
  pipeline's name: a dop of 0; a null sink, source or pipe; a source that feeds more than
  one channel (each channel needs its own source, implicit sources included); a pipe that
  appears twice in one channel; and channels that share a pipe but continue differently
  after it.

Lifetime:
- Pipeline stores raw pointers. Operator instances must outlive the compiled plan and any
  tasks created from it.
- Implicit sources returned from `PipeOp::ImplicitSource()` are owned by the compiled plan.
  Each Pipelinexe, and each task group made from one, shares that ownership, so a task
  group stays valid after the `PipelineExec` it came from is destroyed.
- Implicit sources returned from `SinkOp::ImplicitSource()` are owned by the host orchestration
  that calls it.

## PipeExec: reference small-step runtime

Each Pipelinexe exposes two interchangeable runtimes that run the stage as a `TaskGroup`
with dop task instances:
- `Pipelinexe::PipeExec().TaskGroup()`: an explicit state machine.
- `Pipelinexe::PipeExecCoro().TaskGroup()`: the same protocol written with C++20
  coroutines (one coroutine frame per task instance).

Both runtimes are covered by the same typed test suite and must behave identically: a
test drives both through the same multi-channel pipeline (blocking, yielding, multi-output
pipes, drains) and requires the exact same sequence of task statuses and batches.

Semantics:
- Each task instance uses TaskId as ThreadId (0..dop-1).
- Within a task call, the runtime performs bounded work and keeps state internally to
  continue on a later invocation.
- If all unfinished channels are blocked, the task returns `TaskStatus::Blocked(awaiter)`
  built from the channels' resumers.
- Channels are polled in index order and the runtime prefers the lowest-index channel
  that can make progress, so a stage with several channels drains channel 0 first.
- If an operator returns `PIPE_YIELD`, the task returns `TaskStatus::Yield()`. On the next
  invocation, the runtime resumes that same channel first, re-enters the yielding operator
  (input=nullopt) and expects `PIPE_YIELD_BACK`, even if a lower-index channel became
  ready in the meantime.
- Every task call passes the `TaskContext` it was given to the operators it runs; the
  runtimes never cache a context from an earlier call, so a scheduler may build a fresh
  context per call.
- If any operator returns an error Result, the plan is cancelled. The call that observes
  the error returns that error; subsequent calls return `TaskStatus::Cancelled()`.
- An operator output that breaks the protocol is reported through
  `Traits::ProtocolError` (see Traits) and then cancels the plan the same way.
- An exception thrown by an operator cancels the plan, then propagates out of the task
  call unchanged; other task instances then return `TaskStatus::Cancelled()`. The
  schedulers below turn the exception into an error.

Overhead: `benchmarks/step_overhead.cpp` (no dependencies; configure with
`-DBROKEN_PIPELINE_BUILD_BENCHMARKS=ON`) moves batches from a source through one pipe
into a sink, each lane on a thread of its own, and reports wall time per batch of a
lane. On an Apple M4 Max (Release, Apple Clang):

| runtime | dop 1 | dop 4 |
|---|---|---|
| `PipeExec` | 19 ns | 21 ns |
| `PipeExecCoro` | 56 ns | 62 ns |

`PipeExecCoro` resumes two coroutines per step (the stage's and the channel's), which
costs about three times the state machine's step. Either is small next to an operator
that does real work on a batch.

Concurrency requirements:
- A scheduler must not execute the same Task instance concurrently.
- Different TaskIds within the same TaskGroup may run concurrently. Operator implementations
  must be safe under that assumption, especially for shared objects such as the sink.

## Orchestration

PipelineExec only provides building blocks. A host scheduler/executor is responsible for:
- Creating a `TaskContext` with an optional `context` pointer plus `resumer_factory` and
  `awaiter_factory`.
- Scheduling frontend/backend task groups (source frontend before pipelinexes, sink frontend
  after pipelinexes, and backends as IO-readiness tasks typically scheduled ahead).
- Executing each Pipelinexe PipeExec task group with the desired scheduling policy.

The schedule runtime below does all of this with `bp::schedule::RunPipeline`, which also
shows the order a host of its own should follow.

## Schedule runtime (optional)

`broken_pipeline::schedule` is an optional compiled library that specializes Broken
Pipeline with Apache Arrow and provides schedulers that host projects can use directly.
It is for applications that want ready-made schedulers without building their own
Traits binding or resumer/awaiter primitives. `AsyncDualPoolScheduler` runs on shared,
long-lived pools. `NaiveParallelScheduler` and `ParallelCoroScheduler` start threads per
task group, and `SequentialCoroScheduler` runs everything on waiting threads; those three
suit tests, debugging and small workloads.

What it provides:
- Arrow binding (`bp::schedule::Traits`, `bp::schedule::Batch`, `bp::schedule::Status`,
  `bp::schedule::Result<T>`).
- Scheduler primitives: the resumer/awaiter pairs under `detail/` (see Public API and
  layout). Resumers hold their awaiters weakly, so a resumer that never fires leaks
  nothing, and drop the callbacks of awaiters that are gone, so one that stays pending
  while its lane blocks again and again keeps only a handful.
- Scheduler implementations:
  - `AsyncDualPoolScheduler`: Folly-based dual CPU/IO pools; routes work using
    `TaskHint::Type::IO` and honors `TaskStatus::Yield` as an IO handoff point. Up to
    16 `Continue` steps run in place before a task goes back through the queue.
  - `NaiveParallelScheduler`: a minimal `std::async` scheduler intended for tests and
    reference usage.
  - `ParallelCoroScheduler`: runs each task as a coroutine, cooperatively, on a worker pool
    of its own per task group.
  - `SequentialCoroScheduler`: runs one task instance at a time, as coroutines, on no
    thread of its own. All its task groups share one process-wide engine, driven by
    whichever thread is waiting in `WaitTaskGroup()`; task instances interleave
    round-robin. Useful for tests and debugging.

All four schedulers give a task group the same error semantics:
- The result is the error of the first task to fail (steps already running when the
  group is cancelled may fail too, often because of it); else `TaskStatus::Cancelled()` if any
  task instance was cancelled; else the continuation's result (`Finished()` without one).
- An exception thrown by a task or continuation becomes an error
  (`task '<name>' threw: <what>`).
- The first task instance to fail cancels the group: siblings waiting on an awaiter are
  woken, and no task instance runs again. A sibling blocked on a resumer that only the
  failed task would have resumed therefore does not hang the group.
- Per-step task statuses are recorded only when the caller passes a `statuses` vector;
  otherwise a long-running group keeps no per-step history.
- `CancelTaskGroup(handle)` cancels a scheduled group from any thread the same way
  (the group then ends `Cancelled()` unless a task failed); wait for it afterwards.
- `OnFirstFailure(handle, hook)` calls `hook` as soon as a task instance of the group
  fails, before the group ends (`RunPipeline` uses it, see below).
- A group is waited for once: waiting for it again returns an error.
  `SequentialCoroScheduler` lets any number of threads wait and returns the result to
  each.
- Destroying a handle without waiting for it cancels its group. With
  `NaiveParallelScheduler`, `ParallelCoroScheduler` and `SequentialCoroScheduler` the
  destructor then waits until no thread runs the group's tasks; with
  `AsyncDualPoolScheduler` it returns at once and the group ends on the executors.

Running a whole pipeline: `bp::schedule::RunPipeline(scheduler, exec, task_ctx)` (in
`run_pipeline.h`) works with any of the four schedulers. It starts the sink's backend,
runs each pipelinexe in turn (its sources' backends started, their frontends run, the
stage run, the backends waited for), runs the sink's frontends, and waits for the sink's
backend. It stops once a group fails or ends otherwise, and returns the result of the
first failure to happen, in time: say a stage fails while one of its lanes is still in
a long step, and meanwhile a backend fails because the stage stopped feeding it; the
backend's group ends first, but the stage's error is returned. A
backend that fails while another group runs (for example a stage blocked on the data
that backend was to fetch) cancels that group, and the backend's error is returned,
not the `Cancelled()` of a group the run cancelled because of it; each backend is
waited for by a thread of its own so that this happens at once. A `CancellationToken`
passed as the last argument stops the run from another thread (a query abort, a
satisfied `LIMIT`): the run returns `Cancelled()`. Several runs may share a token (the
pipelines on both sides of a join, each run on its own thread); cancelling it stops
all of them. In every case the backends still running are cancelled and waited for
before `RunPipeline` returns, and an exception thrown by an operator hook it calls
becomes an error.

Every backend must end on its own (finish or fail) once its work is done:
`RunPipeline` waits for each one, so a backend that runs until it is cancelled (an IO
service, say) keeps a successful run from returning.

Overhead: `benchmarks/scheduler_overhead.cpp` (configure with both
`-DBROKEN_PIPELINE_BUILD_SCHEDULE=ON` and `-DBROKEN_PIPELINE_BUILD_BENCHMARKS=ON`) runs
pipelines at dop 4 with `RunPipeline` on each scheduler and reports three costs: per
batch flowing from a source through one pipe into a sink (per lane, including the
runtime's own ~21 ns, see `PipeExec` above); per batch whose sink blocks once, on a
resumer that has fired already (a round trip through an awaiter); and per run of a
pipeline with one batch per lane and a source backend (the fixed cost of a
`RunPipeline`). On an Apple M4 Max (Release, Apple Clang):

| scheduler | ns per batch | ns per blocked batch | µs per run |
|---|---|---|---|
| `AsyncDualPoolScheduler` | 133 | 3900 | 52 |
| `NaiveParallelScheduler` | 47 | 1300 | 52 |
| `ParallelCoroScheduler` | 64 | 1400 | 70 |
| `SequentialCoroScheduler` | 188 | 1100 | 19 |

So a step costs tens of nanoseconds, but a block costs microseconds, and so does a
run: an operator that blocks per batch, or a host that runs many tiny pipelines, pays
for it. Batches of thousands of rows make both negligible.

`NaiveParallelScheduler` gives each lane a thread that steps it in a loop.
`AsyncDualPoolScheduler` shares its pools between groups and pays for a trip through
a Folly executor's queue every 16 steps and on every block; `SequentialCoroScheduler`
runs the four lanes one at a time.

Minimal usage:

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

Build and link:
- Configure with `-DBROKEN_PIPELINE_BUILD_SCHEDULE=ON`.
- Link against `broken_pipeline::schedule` (which pulls in Arrow, Folly, and glog).
- Provide the Arrow CMake target: when building as a subproject, the host must
  define `Arrow::arrow` before enabling schedule. When building broken_pipeline
  standalone, CMake will `find_package(Arrow CONFIG REQUIRED)` and alias
  `Arrow::arrow` if only shared/static targets are available.

## Build

The core library is header-only. The optional `broken_pipeline::schedule` runtime is a compiled
library.

Build the interface target:

```bash
cmake -S . -B build
cmake --build build
```

Build the schedule runtime:

```bash
cmake -S . -B build -DBROKEN_PIPELINE_BUILD_SCHEDULE=ON
cmake --build build
```

Build and run the core tests (requires only GoogleTest):

```bash
cmake -S . -B build -DBROKEN_PIPELINE_BUILD_TESTS=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

Build and run the core benchmark (no dependencies):

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBROKEN_PIPELINE_BUILD_BENCHMARKS=ON
cmake --build build
./build/benchmarks/broken-pipeline-step-overhead
```

Build and run every test, including the schedule runtime (requires Arrow C++ CMake package,
Folly, glog, and GoogleTest; `conda/broken-pipeline-dev.yml` provides all of them):

```bash
conda env create -f conda/broken-pipeline-dev.yml
conda activate broken-pipeline-dev
cmake --preset tests -DCMAKE_PREFIX_PATH="$CONDA_PREFIX"
cmake --build --preset tests
ctest --preset tests
```

CI (`.github/workflows/ci.yml`) checks formatting with clang-format 17; runs the core
tests with GCC, with Clang under AddressSanitizer and UndefinedBehaviorSanitizer, and
with Clang under ThreadSanitizer, and with Apple Clang on macOS in Release, which also
runs the benchmark (the Clang builds with `-Werror`); builds `tests/install-consumer`
against the installed package; and runs the full suite in the conda environment three
times: plain (with the system-Arrow example), under AddressSanitizer and
UndefinedBehaviorSanitizer, and under ThreadSanitizer. Folly is not built with TSan, so
the TSan run leaves out the tests on Folly executors (`AsyncDualPool`, `FutureAwaiter`);
the other three schedulers and `RunPipeline` on them run in full. Typed tests are named
after their runtime and scheduler (`ScheduleTest/ParallelCoro.X`), so a `--gtest_filter`
picks them.

The core tests include a randomized contract test (`tests/core/contract_fuzz_test.cpp`):
thousands of random pipelines (shared pipes, implicit sources, several stages, dop 1-4)
whose operators check on every call the per-lane contract the runtimes promise them,
driven by a simulated scheduler that steps lanes and fires resumers in random order.

## License

Licensed under the Apache License, Version 2.0. See `LICENSE`.
