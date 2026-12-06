# Adoption guide

This guide is for a host, a new engine or an existing one, that wants to run its
operators through Broken Pipeline. It says what the host maps onto the protocol and
what the host must guarantee. The terms are defined in [protocol.md](protocol.md).

The host keeps its own scheduler, threads, async model and types. Adopting the protocol
means writing a thin layer between them and the protocol, not replacing them.

- [1. Types: Traits](#1-types-traits)
- [2. Scheduling: task groups](#2-scheduling-task-groups)
- [3. Threads: lanes and DOP](#3-threads-lanes-and-dop)
- [4. Waiting and waking: resumers and awaiters](#4-waiting-and-waking-resumers-and-awaiters)
- [5. Operators](#5-operators)
- [6. Running a pipeline](#6-running-a-pipeline)
- [7. Failure and cancellation](#7-failure-and-cancellation)
- [What the host must guarantee](#what-the-host-must-guarantee)
- [Worked mappings](#worked-mappings)

## 1. Types: Traits

Write a Traits type that names the host's own batch type and its status and result
types (see [Traits](protocol.md#traits)). If the host's error transport does not
already look like `ok()` / `status()` / `ValueOrDie()`, a thin wrapper is enough.

Define `Traits::ProtocolError` so an operator that breaks the protocol fails its plan
with the host's own error instead of aborting the process.

Query-level state (the query's memory budget, its cancellation state, its
configuration) does not go into Traits. Pass it as the context pointer of the
`TaskContext`, and recover it in operators with `ContextRef<T>()`.

## 2. Scheduling: task groups

Everything the host runs is a `TaskGroup`: `num_tasks` instances of one task plus an
optional continuation. The host's scheduler, whatever it is, drives them:

- Call each task instance with `(context, task_id)`. React to what it returns:
  - `Continue`: call it again, now or later. A host may run a few steps in place before
    going back to its queue.
  - `Blocked(awaiter)`: do not call it again until the awaiter says so (see section 4).
  - `Yield`: the next step is a long synchronous one. A host with separate pools can
    run that step on its IO pool, then move the task back.
  - `Finished`: this instance is done.
  - `Cancelled`, or an error: the instance is done; the host decides what the group's
    result is.
- After every instance has finished, run the continuation once, if there is one.
- Use `TaskHint` (CPU or IO) to route tasks if the host has more than one pool.

A host that already has a task abstraction usually wraps one task instance as one of
its own tasks, and the group as a set of them with a join.

## 3. Threads: lanes and DOP

Pick the DOP when compiling: `bp::Compile(pipeline, dop)`. Every stage then runs as a
task group of `dop` instances, and instance `i` is lane `i`.

A lane is not a thread. The host decides how lanes map onto its threads:

- one thread per lane;
- a fixed pool shared by every lane of every query;
- one thread that interleaves all lanes;
- coroutines resumed by whatever thread is free.

The only rule is that one lane never runs on two threads at once.

## 4. Waiting and waking: resumers and awaiters

The host provides two factories in the `TaskContext`:

- `resumer_factory`: returns a new `Resumer`. It wraps whatever the host wakes things
  with: a flag plus a condition variable, a promise, a callback that resubmits the
  task, a coroutine handle.
- `awaiter_factory`: given the resumers of a blocked lane, returns an `Awaiter`. It
  wraps whatever the host waits with.

When a task returns `Blocked(awaiter)`, the host recovers its own awaiter type and
waits on it in its own way: a thread waits on a condition variable, an event loop
registers a callback, a coroutine suspends. When any one of the resumers is resumed,
the host calls the task again.

Requirements:

- `Resume()` may be called from any thread, more than once, and before the task has
  even returned `Blocked`. It must not be lost in any of those cases.
- The awaiter must release the task when **any** of its resumers is resumed, not all
  of them. Releasing it early is harmless.
- Resumers should not keep their awaiters alive: a resumer that never fires should not
  leak the task's state.

## 5. Operators

Write the host's operators as `SourceOp`, `PipeOp` and `SinkOp` subclasses, or adapt
existing ones:

- Keep state per lane, indexed by `ThreadId`, and keep it in the operator object. The
  callback factories (`Source()`, `Pipe()`, `Drain()`, `Sink()`) are called more than
  once (see [Contracts](protocol.md#contracts)).
- Do a bounded amount of work per call. Where an existing operator would block a thread
  (waiting for IO, for memory, for a downstream consumer), return `Blocked(resumer)`
  and resume it from wherever the wait used to end.
- Before a long synchronous step (spilling, a large sort), return `PIPE_YIELD`; do the
  step on the next call and return `PIPE_YIELD_BACK`.
- Put work that is not per-lane streaming into task groups: preparation into a
  source's frontend, post-processing into a sink's frontend, IO into backends.
- For a phase that produces output only after all input (such as unmatched rows after a
  join probe), return an implicit source from the pipe.

## 6. Running a pipeline

Build a `bp::Pipeline`, compile it, and run its task groups in this order:

1. Start the sink's backend, if any.
2. For each pipelinexe, in the order `bp::Compile` returned them:
   1. start its sources' backends (`Pipelinexe::SourceExecs()`);
   2. run its sources' frontends;
   3. run the stage: `Pipelinexe::PipeExec().TaskGroup()` (or `PipeExecCoro()`);
   4. wait for the sources' backends.
3. Run the sink's frontends.
4. Wait for the sink's backend.

What runs in parallel, on which pools and with which priority is the host's choice. A
host that runs several pipelines of one query decides their order itself.

## 7. Failure and cancellation

- An operator error cancels the plan: the task instance that saw it returns the error,
  and the other instances of that stage return `Cancelled`. The host decides what
  that means for the group: typically the group fails with the first error.
- A sibling blocked on a resumer that only the failed instance would have resumed does
  not wake up by itself. When one instance of a group fails, the host should wake the
  blocked siblings so they observe the cancellation, and stop scheduling the group.
- To stop a run from outside (a query abort), the host stops scheduling its task groups
  and wakes blocked ones. For stopping early because the result is already complete,
  such as for a `LIMIT`, see [early termination](design.md#early-termination).
- Backends must end on their own once their work is done. A host that waits for
  backends would wait forever for one written as a service that runs until cancelled.

## What the host must guarantee

- One task instance never runs concurrently with itself.
- Each task instance is called until it returns `Finished`, `Cancelled` or an error;
  the continuation runs once, after every instance finished.
- A blocked task is called again once any of its resumers is resumed; no wake-up is
  lost.
- Task groups run in the order of section 6.
- Each task group from a `PipeExec` object is scheduled once.
- Operators outlive every task group made from the plan.

## Worked mappings

The optional `broken_pipeline::schedule` library contains four schedulers that map the
protocol onto very different host models: shared CPU and IO pools, one thread per lane,
coroutines on a pool per group, and a single-threaded engine driven by whichever thread
waits. Together with `RunPipeline`, they are worked examples of every step above.

They exist to validate the protocol, not to be adopted; see
[protocol-validation.md](protocol-validation.md). Read them as references for how a
mapping can look, and write the mapping to the host's own scheduler.
