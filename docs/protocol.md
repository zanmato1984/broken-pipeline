# Protocol reference

This is the reference for the Broken Pipeline protocol as the C++ headers define it.
[adoption-guide.md](adoption-guide.md) explains how a host plugs into it, and
[design.md](design.md) explains why it is shaped this way. Public symbols are in
namespace `bp`; optional adapters live under `bp::traits::*`.

- [Terminology](#terminology)
- [Traits](#traits)
- [Task protocol](#task-protocol)
- [Operator protocol](#operator-protocol)
- [Pipelines and compilation](#pipelines-and-compilation)
- [Reference runtimes](#reference-runtimes)
- [Contracts](#contracts)
- [Headers](#headers)

## Terminology

- **Batch**: `Traits::Batch`, the unit of data that flows between operators. The
  protocol never looks inside it.
- **Task, task group**: a task is a small-step, re-entrant function. A task group is
  `num_tasks` parallel instances of one task, plus an optional continuation that runs
  once after all of them finish. Task groups are the only unit of work a host
  schedules.
- **TaskId**: the index of a task instance within its group, `0..num_tasks-1`.
- **Lane, ThreadId**: the execution lane an operator call belongs to. Operators keep
  their state per lane. The reference runtimes use `ThreadId = TaskId`. A lane is not an
  OS thread: a host may run a lane on any thread, as long as it never runs one lane on
  two threads at once.
- **DOP**: degree of parallelism, the number of lanes of a compiled pipeline. It is fixed
  by `bp::Compile(pipeline, dop)`.
- **Channel**: one source followed by a linear chain of pipes, feeding the stage's sink.
- **Pipelinexe** ("pipeline exe"): one executable stage of a compiled pipeline, that is,
  a set of channels feeding one sink. `bp::Compile` splits a pipeline into an ordered
  list of them.
- **Implicit source**: a source that a pipe creates to start a downstream stage, such as
  the scan of unmatched rows after a hash join probe.
- **Drain**: a pipe's tail-output callback, called after all of its input has ended.
- **Frontend, backend**: task groups an operator hands to the host to run around a
  stage. They are not about compilers or user interfaces:
  - a source's frontend runs **before** the stage that calls the source (preparation);
  - a sink's frontend runs **after** every stage feeding the sink (for example building
    a hash table from what the sink took in);
  - a backend is a companion group the host typically starts ahead and runs alongside,
    usually IO (reading, dequeuing, waiting on completions).
- **`PipelineBreaker`**: the name of the C++ concept that a Traits type satisfies (see
  [Traits](#traits)). Despite the name, it has nothing to do with the query-engine
  notion of a pipeline breaker, an operator that must consume all its input before it
  produces output. In this protocol, stages end at sinks and at pipes with implicit
  sources.
- **Re-entering** an operator: the runtime calls an operator callback again, usually
  with no input, to continue from its internal state. This is different from
  `Resumer::Resume()`, which only wakes a blocked task.

### OpOutput names

The `OpOutput` codes are named after the operator roles that may return them:

| Code | Returned by | Meaning |
|---|---|---|
| `PIPE_SINK_NEEDS_MORE` | pipe, sink | needs more input; produced nothing |
| `PIPE_EVEN(batch)` | pipe | produced one batch and can take another input now |
| `SOURCE_PIPE_HAS_MORE(batch)` | source, pipe, drain | produced one batch and has more: re-enter before giving it new input |
| `BLOCKED(resumer)` | source, pipe, drain, sink | cannot progress until the resumer is resumed |
| `PIPE_YIELD` | pipe, drain | asks for a scheduling point before a long synchronous step |
| `PIPE_YIELD_BACK` | pipe, drain | the long step is done (the next re-entry after `PIPE_YIELD`) |
| `FINISHED(optional batch)` | source, drain | end of stream, optionally with a last batch |
| `CANCELLED` | runtime only | reported once a plan is cancelled; an operator returning it breaks the protocol |

## Traits

The protocol is parameterized by a Traits type that satisfies the concept
`bp::PipelineBreaker` (`include/broken_pipeline/concepts.h`). It names the host's batch
type and its status and result transport. Query-level context is not part of Traits; it
travels as a type-erased pointer in `bp::TaskContext<Traits>`.

A Traits type must provide:

- `using Batch = ...;` (movable).
- `using Status = ...;` with `Status::OK()` and `status.ok()`.
- `template<class T> using Result = ...;` with an Arrow-like surface:
  - `result.ok()`, `result.status()`, `result.ValueOrDie()`;
  - constructible from `T` (success) and from `Status` (error).

Optionally, it provides `static Status ProtocolError(std::string_view message);`. With
it, an operator that breaks the `OpOutput` protocol (for example a sink returning
`PIPE_EVEN`) fails the plan with that status, like any operator error. Without it, the
runtime prints `message` and aborts, because carrying on would silently drop or
misroute batches.

The Arrow adapter in `include/broken_pipeline/traits/arrow.h` (`bp::traits::arrow`)
maps `Status` to `arrow::Status` and `Result<T>` to `arrow::Result<T>`, and defines
`ProtocolError` as `arrow::Status::Invalid`. A host that includes it provides the Arrow
include paths and libraries.

A minimal Traits type with no dependencies:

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

Defined in `include/broken_pipeline/task.h`: `bp::TaskStatus`, `bp::Task<Traits>`,
`bp::TaskGroup<Traits>`, `bp::Continuation<Traits>`, `bp::Resumer`, `bp::Awaiter` and
`bp::TaskContext<Traits>`.

Task and continuation entry points return `bp::TaskResult<Traits>`, an alias of
`Traits::Result<bp::TaskStatus>`. A scheduler calls a task instance repeatedly until it
returns `Finished`, `Cancelled` or an error.

`TaskStatus` codes:

- `Continue`: the task is runnable and should be called again.
- `Blocked(awaiter)`: the task cannot make progress; the scheduler waits on the awaiter
  (or suspends the task on it) before calling it again.
- `Yield`: the task asks for a scheduling point before continuing, typically before a
  long synchronous step. A scheduler may move it to another pool.
- `Finished`: the task completed successfully.
- `Cancelled`: the task was cancelled, typically because a sibling failed.

`TaskHint` marks a task or continuation as CPU or IO work. The protocol does not act on
it; a scheduler may use it to pick a pool.

`TaskContext` is what every task call receives:

- `const void* context`: the host's query-level context, possibly null.
  `ContextAs<T>()` and `ContextRef<T>()` recover the concrete type.
- `resumer_factory`: makes a `Resumer`.
- `awaiter_factory`: makes an `Awaiter` from one or more resumers.

### Blocking and waking

Blocking is built from host-owned primitives, so that no thread ever waits inside an
operator:

1. An operator that cannot make progress makes a resumer with the factory and returns
   `OpOutput::Blocked(resumer)`.
2. When every unfinished channel of a lane is blocked, the runtime groups their
   resumers into one awaiter with `TaskContext::awaiter_factory`, and the task returns
   `TaskStatus::Blocked(awaiter)`.
3. Whoever satisfies the condition (an IO callback, another operator, a backend task)
   calls `Resumer::Resume()`.
4. The host observes that through the awaiter and calls the task again.

`Resumer` and `Awaiter` are opaque to the protocol. They can be built on synchronous
primitives (condition variables), asynchronous ones (promises and futures, callbacks)
or coroutines.

## Operator protocol

Defined in `include/broken_pipeline/operator.h`: `bp::SourceOp<Traits>`,
`bp::PipeOp<Traits>`, `bp::SinkOp<Traits>` and `bp::OpOutput<Traits>`.

Operator callbacks return `bp::OpResult<Traits>`, an alias of
`Traits::Result<bp::OpOutput<Traits>>`. Each operator class is a factory of callbacks:
`SourceOp::Source()`, `PipeOp::Pipe()`, `PipeOp::Drain()` and `SinkOp::Sink()` each
return the callable the runtime calls (see [Contracts](#contracts) for how often the
runtime asks for them).

Callback signatures:

- Source: `OpResult(const TaskContext&, ThreadId)`
- Pipe: `OpResult(const TaskContext&, ThreadId, std::optional<Batch>)`
- Drain: `OpResult(const TaskContext&, ThreadId)`
- Sink: `OpResult(const TaskContext&, ThreadId, std::optional<Batch>)`

A pipe or sink gets a batch for new upstream input, and `std::nullopt` when the runtime
re-enters it to continue: after `SOURCE_PIPE_HAS_MORE`, after a blocked wake-up, or as
part of the yield handshake.

What each callback may return, as the reference runtimes enforce it:

| Callback | Allowed outputs |
|---|---|
| `Source()` | `SourcePipeHasMore(batch)`, `Finished(optional batch)`, `Blocked(resumer)`, an error |
| `Pipe()` | `PipeSinkNeedsMore()`, `PipeEven(batch)`, `SourcePipeHasMore(batch)`, `Blocked(resumer)`, `PipeYield()` then `PipeYieldBack()` on the next re-entry, an error |
| `Drain()` | `SourcePipeHasMore(batch)`, `Finished(optional batch)`, `Blocked(resumer)`, `PipeYield()` then `PipeYieldBack()` on the next re-entry, an error |
| `Sink()` | `PipeSinkNeedsMore()`, `Blocked(resumer)`, an error |

A sink never returns batches. `Blocked` from a sink does not hand the batch back: the
sink has taken it, and the runtime re-enters the sink with `std::nullopt` once the
resumer is resumed.

`Drain()` is called only after all of the pipe's upstream input on that lane has ended.

### Yield

`PIPE_YIELD` is a cooperative scheduling point before a long synchronous step, such as
spilling to disk. The task returns `TaskStatus::Yield()`, and a scheduler can run the
next step on an IO pool. On that next step the runtime re-enters the same operator, which
does the long step and returns `PIPE_YIELD_BACK`; the scheduler can then move the task
back to a CPU pool. This gives a two-phase scheduling point without the operator knowing
anything about pools.

### Frontend and backend task groups

- `SourceOp::Frontend()` returns task groups the host runs before the stage that calls
  the source.
- `SinkOp::Frontend()` returns task groups the host runs after every stage feeding the
  sink has finished.
- `SourceOp::Backend()` and `SinkOp::Backend()` return an optional task group the host
  typically starts before the stage and runs alongside it, often to start or wait on IO.
  A backend must end on its own once its work is done: a host that waits for it before
  reporting the pipeline finished would otherwise wait forever.

A common convention treats frontends as CPU work and backends as IO work, and marks
them with `TaskHint`. The protocol does not enforce this split.

Examples:

- A hash join build is a sink whose `Sink()` takes in the build side and whose frontend
  builds the hash table, often in parallel at the pipeline's DOP. Its backend can
  prepare spill files or wait for IO.
- In a right outer join, the probe may need to scan the build side for unmatched rows
  after probing. That scan is a pipe's `ImplicitSource()`, which becomes a downstream
  stage. The implicit source can have a frontend of its own (for example partitioning
  the hash table), separate from its per-lane scanning in `Source()`.

## Pipelines and compilation

`bp::Pipeline<Traits>` (`include/broken_pipeline/pipeline.h`) has a name, a list of
channels (each a source pointer and a list of pipe pointers) and one sink pointer.

### Several channels in one stage

- Several channels can feed one sink, for example the inputs of a union-all.
- Operators keep their state per lane, not per channel, so the channels of a lane
  interleave their calls into the shared sink: while the sink has one channel blocked,
  another may bring it a batch on the same lane. A sink that applies per-lane
  backpressure blocks that channel too. Returning the same resumer again is fine: a
  blocked task waits on each resumer once.
- The runtime polls channels in index order and prefers the lowest-index channel that
  can make progress, so it drains channel 0 first.

### Shared pipes

Channels may share pipes (fan-in into one operator, for example a probe fed by both
inputs of a union). The rules:

- Channels that share a pipe must share every pipe after it. `bp::Compile` rejects
  channels that share a pipe and then continue differently.
- On each lane, a channel does not feed a shared pipe while another channel has output
  pending in it (after `SOURCE_PIPE_HAS_MORE`, `BLOCKED`, `PIPE_YIELD` or
  `PIPE_YIELD_BACK`).
- The pipe is drained once per lane, after all of its inputs have ended, and the
  drain's output goes once through the pipes after it.

The runtimes enforce these rules; operators do not need to.
The `CoreTest.SharedPipe*` tests in `tests/core/core_test.cpp` walk through each rule
call by call.

### Stages

- `bp::Compile(pipeline, dop)` (`include/broken_pipeline/pipeline_exec.h`) returns a
  `bp::PipelineExec<Traits>`: the sink's frontend and backend, and an ordered list of
  pipelinexes.
- Compilation starts a new pipelinexe where a pipe returns a non-null
  `PipeOp::ImplicitSource()`. The pipes after it continue in the new pipelinexe, rooted
  at the implicit source.
- Pipelinexes are ordered by data dependency: the pipelinexe that reads an implicit
  source comes after every pipelinexe with a channel that runs the pipe producing it.
  When several channels share that pipe, the implicit source is read only after all of
  them are done.
- A pipe after a pipe with an implicit source therefore runs in several pipelinexes. It
  is drained only in the last of them, once every channel feeding it has finished;
  `Pipelinexe::Drains(channel, position)` says where.
- Only `PipeOp::ImplicitSource()` creates stage boundaries. `SinkOp::ImplicitSource()`
  exists for host-level orchestration, such as an aggregation sink that provides a
  source for its group-by results to a later pipeline, but `bp::Compile` does not use it.

`bp::Compile` rejects a pipeline it cannot run by throwing `std::invalid_argument` with
the pipeline's name:

- a dop of 0;
- a null sink, source or pipe;
- a source that feeds more than one channel (each channel needs its own source,
  implicit sources included);
- a pipe that appears twice in one channel;
- channels that share a pipe but continue differently after it.

### Lifetime

- `Pipeline` stores raw pointers. Operators must outlive the compiled plan and every
  task group made from it.
- Implicit sources returned by `PipeOp::ImplicitSource()` are owned by the compiled
  plan. Each pipelinexe, and each task group made from one, shares that ownership, so a
  task group stays valid after the `PipelineExec` it came from is destroyed.
- Implicit sources returned by `SinkOp::ImplicitSource()` belong to the host code that
  calls it.

## Reference runtimes

Each `Pipelinexe` offers two interchangeable runtimes that run the stage as a task group
of `dop` task instances:

- `Pipelinexe::PipeExec().TaskGroup()`: an explicit state machine.
- `Pipelinexe::PipeExecCoro().TaskGroup()`: the same protocol written with C++20
  coroutines, one coroutine frame per task instance.

Both run under the same typed test suite and must behave identically: a test drives
both through the same multi-channel pipeline (blocking, yielding, pipes with several
outputs, drains) and requires the same sequence of task statuses and batches.

Semantics:

- Each task instance uses its TaskId as ThreadId.
- A task call does a bounded amount of work and keeps its state to continue on a later
  call.
- If every unfinished channel of a lane is blocked, the task returns
  `TaskStatus::Blocked(awaiter)` built from the channels' resumers.
- If an operator returns `PIPE_YIELD`, the task returns `TaskStatus::Yield()`. On the
  next call the runtime resumes that same channel first and re-enters the yielding
  operator, expecting `PIPE_YIELD_BACK`, even if a lower-index channel became ready.
- Every task call passes the `TaskContext` it was given to the operators it runs. The
  runtimes never keep a context from an earlier call, so a scheduler may build a fresh
  context per call.
- If an operator returns an error, the plan is cancelled. The call that sees the error
  returns it; later calls return `TaskStatus::Cancelled()`.
- An output that breaks the protocol is reported through `Traits::ProtocolError` (see
  [Traits](#traits)) and cancels the plan the same way.
- An exception thrown by an operator cancels the plan and then propagates out of the
  task call unchanged; the other task instances then return `TaskStatus::Cancelled()`.

Overhead: `benchmarks/step_overhead.cpp` (no dependencies; configure with
`-DBROKEN_PIPELINE_BUILD_BENCHMARKS=ON`) moves batches from a source through one pipe
into a sink, each lane on a thread of its own, and reports the wall time per batch of a
lane. On an Apple M4 Max (Release, Apple Clang):

| runtime | dop 1 | dop 4 |
|---|---|---|
| `PipeExec` | 19 ns | 21 ns |
| `PipeExecCoro` | 56 ns | 62 ns |

`PipeExecCoro` resumes two coroutines per step (the stage's and the channel's), which
costs about three times a step of the state machine. Either is small next to an operator
that does real work on a batch.

## Contracts

What the protocol and the reference runtimes expect from operators and hosts, beyond
the per-callback outputs above.

Operators:

- **Callback factories are called more than once.** Every `Pipelinexe::PipeExec()` and
  `PipeExecCoro()` builds a fresh runtime, which asks each operator for its callbacks
  once per channel that uses it: `Source()` for the channel's source, `Pipe()` and
  `Drain()` for each pipe (once per channel sharing it, and again in each stage a pipe
  runs in), and `Sink()` once per channel. Keep an operator's state in the operator,
  indexed by ThreadId, and make the returned callables thin. State captured inside one
  returned callable is invisible to the others.
- **Frontends and backends may be asked for more than once.** `SourceOp::Frontend()` and
  `SourceOp::Backend()` are called each time `Pipelinexe::SourceExecs()` is called;
  `SinkOp::Frontend()` and `SinkOp::Backend()` once, by `bp::Compile`. Return new task
  groups on every call.
- **`ImplicitSource()`** is called once per pipe, by `bp::Compile`.
- **Lanes run in parallel.** The runtimes never call one lane concurrently, but
  different lanes run at the same time. Operators must be safe under that, especially
  shared objects such as the sink.
- **No blocking.** An operator that has to wait returns `Blocked(resumer)` instead of
  blocking its thread.

Hosts:

- **A task instance never runs concurrently with itself.** Different TaskIds of a group
  may run concurrently.
- **Call a task instance until it ends.** Keep calling it until it returns `Finished`,
  `Cancelled` or an error, and run the continuation, if any, once after every instance
  has finished.
- **Wake on any resumer.** An awaiter made from several resumers must let the task run
  again once any one of them is resumed. Waking early is harmless: the task finds no
  channel ready and returns `Blocked` again with the resumers still pending. Waiting for
  all of them can deadlock.
- **Schedule a task group from a `PipeExec` once.** The task groups a `PipeExec` (or
  `PipeExecCoro`) object returns share that object's execution state. To run the stage
  again, ask the pipelinexe for a new `PipeExec()`; resetting the operators' own state
  is up to them.
- **Order the groups.** Run a source's frontend before the stage that reads the source,
  the sink's frontend after every stage, and the pipelinexes in the order `bp::Compile`
  returned them. Wait for every backend before treating the pipeline as finished.
- **Keep operators alive** as long as any task group made from the plan.

## Headers

- `include/broken_pipeline/broken_pipeline.h`: umbrella header.
- `include/broken_pipeline/concepts.h`: the Traits concept.
- `include/broken_pipeline/task.h`: the task protocol.
- `include/broken_pipeline/operator.h`: the operator protocol.
- `include/broken_pipeline/pipeline.h`: the pipeline graph.
- `include/broken_pipeline/pipeline_exec.h`: compilation and the reference runtimes.
- `include/broken_pipeline/traits/arrow.h`: the optional Apache Arrow Traits adapter.

`doxygen docs/Doxyfile` generates the API reference from these headers.
