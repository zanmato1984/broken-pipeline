# Design rationale

Broken Pipeline makes a few choices that can look like gaps at first. Each one follows
from the same goal: a host, new or existing, must be able to adopt the protocol without
reshaping its scheduler, its threads or its async model. This page explains those
choices and what they cost.

- [The level of abstraction](#the-level-of-abstraction)
- [Small steps instead of blocking calls](#small-steps-instead-of-blocking-calls)
- [Opaque resumers and awaiters](#opaque-resumers-and-awaiters)
- [Lanes and a fixed DOP](#lanes-and-a-fixed-dop)
- [Stages, frontends and backends](#stages-frontends-and-backends)
- [No orchestration across pipelines](#no-orchestration-across-pipelines)
- [Early termination](#early-termination)
- [Reference runtimes and validation](#reference-runtimes-and-validation)

## The level of abstraction

The protocol could have been simpler to read if it had picked a thread pool, a future
type, a coroutine library or a status type. Each such pick would also have been a
requirement on the host: a host with a different pool, a different async model or its
own error type would have had to change them, or wrap the whole engine around them.

Instead, every point where a host already has an opinion is an interface:

- data and errors: the Traits type (`Batch`, `Status`, `Result<T>`);
- the unit of scheduling: `TaskGroup`, `Task`, `Continuation` and `TaskStatus`;
- waiting and waking: `Resumer` and `Awaiter`, made by factories the host provides;
- query-level state: an opaque context pointer;
- routing hints: `TaskHint`, which the protocol carries but never acts on.

The cost is real: there are more concepts to learn, a host writes some glue (its
factories and the loop that drives task groups), and calls go through type-erased
callables. The benefit is that nothing in the protocol needs the host to give up
something it already has.

## Small steps instead of blocking calls

An operator call does a bounded amount of work and returns. It never waits: when it
cannot make progress it returns `BLOCKED` with a resumer, and the task returns
`Blocked` to whoever drives it.

This is what lets one protocol fit both a host that runs tasks on a fixed set of
threads and a host that runs them as coroutines or callbacks. The thread that runs a
step is always free again when the step returns, so the host decides what to do with
it.

## Opaque resumers and awaiters

The protocol does not build on a particular future or waker type. A `Resumer` has two
operations (`Resume()` and `IsResumed()`), and an `Awaiter` has none the protocol uses.
The host creates both.

A host can therefore wake a task with whatever it has: a condition variable, a promise,
a callback that resubmits the task to a pool, a coroutine handle, or the waker of an
async runtime. A host built on futures maps a resumer onto its own wake-up mechanism; a
host built on threads maps it onto a condition variable. Neither has to adopt the
other's model.

## Lanes and a fixed DOP

Operators keep their state per lane, indexed by `ThreadId`, and the number of lanes
(the DOP) is fixed when a pipeline is compiled.

- Per-lane state needs no locks on the hot path: the runtimes never call one lane
  concurrently.
- A fixed DOP lets an operator size its per-lane state once, and lets a sink's frontend
  merge exactly `dop` partial results.
- A lane is a logical identity, not an OS thread. A host may run eight lanes on two
  threads, or move a lane from one thread to another between steps; it only has to
  avoid running one lane on two threads at once.

The tradeoff is that parallelism does not change while a stage runs. To run a stage at
another DOP, a host compiles the pipeline again. In exchange, operators stay simple and
the host keeps full control over how lanes map onto its threads.

## Stages, frontends and backends

A pipeline is split into stages only where a pipe returns an implicit source, and the
stages are ordered by data dependency. Within a stage, every lane runs every channel
into one sink.

Work that does not fit the per-lane streaming path is handed to the host as task groups
instead of being run by the runtime:

- a source's frontend (preparation before the stage);
- a sink's frontend (work after the stage, such as building a hash table);
- backends (companion work, usually IO, that runs alongside).

The runtime does not run these itself because they are exactly where hosts differ most:
how much parallelism to give them, which pool they run on, and whether IO is a blocking
thread or a completion callback.

## No orchestration across pipelines

The protocol orders the stages of one pipeline and stops there. Which pipelines run in
what order, how a join's build side relates to its probe side, how memory is shared and
when a query is done are host policy. They depend on the host's planner, its resource
management and its query lifecycle.

`SinkOp::ImplicitSource()` is the hook for chaining a sink's output into a later
pipeline. The host decides when to call it.

## Early termination

The protocol has no way for a pipe or sink to end its upstream: `FINISHED` from a pipe
or sink is a protocol violation. Building that in would mean a downstream operator
reaching back into its sources and into stages that are already running, which is hard
to make composable with shared pipes, drains and blocked operators.

A host can still stop early, such as for a `LIMIT`, with a convention that uses only
what the protocol already has:

1. When the limiting pipe has seen enough input, it sets a "no more input needed" flag
   in host-provided context and emits its last batch normally.
2. Every source that feeds that pipe checks the flag on its next call and returns
   `FINISHED`.
3. Drains then run as usual, the stage finishes, and the run ends `Finished`, not
   `Cancelled`.

Caveats:

- **Scope the flag** to the sources that feed the limiting pipe, not to the whole
  query: every one of them, including an implicit source of an earlier stage's pipe
  that feeds it, and no other. In a stage with several channels, only the channels
  that feed the pipe stop; the others run to their end. For a shared pipe, every
  source that feeds it checks the flag.
- **Backends check too.** A host waits for source backends before it considers a
  pipeline finished, so a backend that keeps producing for a stopped source has to
  check the flag and end.
- **A blocked source sees the flag only after it is resumed.** Whatever ends its wait
  has to resume it: a backend that stops on the flag wakes the lanes waiting on it.
- **Check the flag atomically with the wait.** A source that waits on a backend must
  check the flag and register its resumer under the same lock that the backend stops
  under. Otherwise a lane can block just after the backend stopped, and nothing ever
  wakes it.
- **In-flight batches are dropped by the pipe.** Batches already on their way (output
  pending after `SOURCE_PIPE_HAS_MORE` upstream, a drain's tail) still arrive. The
  limiting pipe keeps taking them and drops them; it never returns `FINISHED`.

Stopping a whole run from outside, such as for a query abort, is a different thing:
the host cancels the run, and it ends `Cancelled`.

This is a choice of composability over convenience, not a missing capability. The tests
in `tests/core/early_termination_test.cpp` and
`tests/schedule/early_termination_test.cpp` show the convention working at several
DOPs, with several channels, with shared pipes, with backends and with blocked sources.

## Reference runtimes and validation

The core ships two reference runtimes, `PipeExec` (a state machine) and `PipeExecCoro`
(C++20 coroutines), which must behave identically. Two implementations of one protocol
keep the protocol honest: anything only one of them can do is a gap in the
specification.

The optional `broken_pipeline::schedule` library goes further and runs the protocol
under four very different host models. It exists to validate the protocol, not as a
component to adopt; see [protocol-validation.md](protocol-validation.md).
