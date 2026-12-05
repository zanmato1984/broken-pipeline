# Changelog

All notable changes to this project are recorded here. It starts after v0.1.1; the
earlier tags predate it.

## 0.2.0 (unreleased)

### Fixed

- After an operator returned `PIPE_YIELD`, both runtimes could run another channel
  on the lane picked for the yield-back step. The yielded channel is now re-entered
  first.
- `PipeExecCoro` kept the `TaskContext` of its first call and read it on every later
  step (a dangling pointer for schedulers that build a context per call).
- An operator output that breaks the protocol only tripped an `assert`, so release
  builds silently dropped batches. It now fails the plan (see `Traits::ProtocolError`).
- The coroutine runtime reported statuses differently from `PipeExec` and copied
  batches. Both runtimes now step alike, and move-only batches work.
- A failing task left siblings blocked on an awaiter hanging forever in every
  scheduler. The first failure now cancels its group and wakes blocked siblings.
- Exceptions thrown by tasks and continuations terminated the process or escaped
  from `WaitTaskGroup`; they are now errors.
- `ParallelCoroScheduler` could count a finished coroutine twice or hang;
  resumers leaked their awaiters through a reference cycle;
  `AsyncDualPoolScheduler` captured `this` in running groups, and a moved-from
  scheduler pointed at executors it did not own.
- `SequentialCoroScheduler` could lose wake-ups when several threads waited, and
  dropping a handle while another thread drove the engine was a use-after-free.
- `Compile` placed stages wrongly when channels share a pipe, so an implicit source
  could run before its pipe had seen all of its input. Stages are now ordered by
  dependency.
- Channels sharing a pipe interleaved their calls into it on one lane: a new batch
  while the pipe still had output pending (that output was lost), a drain per
  channel, and input after a drain. Both runtimes now keep the pipe's per-lane
  contract.
- An operator exception now cancels the plan, so sibling task instances stop.
- A pipe that follows a pipe with an implicit source runs in two pipelinexes and was
  drained in both: the first drain came before the implicit source's channel had fed
  it. It is now drained only in the last pipelinexe it runs in
  (`Pipelinexe::Drains`).
- Two pipes returning the same implicit source made it feed two channels; `Compile`
  now rejects that like any other shared source.
- `PipeExecCoro` lanes wrote to shared cache lines on every step, and every turn
  allocated. Per batch at dop 4 (M4 Max): 147 ns before, 62 ns now.
- A resumer kept a callback for every awaiter it was ever handed until it fired. One
  that stayed pending while its lane blocked again and again (a union whose other
  input is slow) grew without bound: 2 million callbacks and 190 MB after 2 million
  blocks. Callbacks of awaiters that are gone are now dropped.
- Destroying a `NaiveParallelScheduler` or `ParallelCoroScheduler` handle without
  waiting blocked forever if the group was blocked; an `AsyncDualPoolScheduler`
  handle left the group running. Every scheduler now cancels the group.
- `AsyncDualPoolScheduler` sent every step through a Folly executor's queue. Up to 16
  `Continue` steps now run in place. Per batch through `RunPipeline` at dop 4 (M4
  Max): 1557 ns before, 135 ns now.
- Two threads waiting for a `SequentialCoroScheduler` group without task instances
  could read its result before it was set; the continuation of such a group also ran
  outside the engine, alongside a task instance of another group. It now completes on
  the engine.
- Waiting twice for a `NaiveParallelScheduler` or `ParallelCoroScheduler` group was
  undefined behavior (`std::future::get` on an invalid future). It is now an error.

### Changed

- `Compile` throws `std::invalid_argument` for a pipeline it cannot run: `dop` 0, no
  sink, a missing source or a null pipe, a source feeding two channels, a pipe
  repeated within a channel, or channels that share a pipe but not every pipe after
  it.
- A task group reports the error of the first task to fail.
- Schedulers record per-step task statuses only when asked to.
- `BLOCKED` without a resumer is a protocol violation.
- Task groups share ownership of their implicit sources and may outlive the
  `PipelineExec`.

### Added

- `bp::schedule::RunPipeline` runs a compiled pipeline's task groups in protocol
  order on any of the four schedulers. It reports the first failure to happen, as it
  happens (`OnFirstFailure`): a failure that one causes is not reported instead, even
  if its group ends sooner. A backend that fails cancels the group running at the time
  (which may be waiting for its data), and its error is what the run returns; a
  `CancellationToken`, which several runs may share, stops runs from another thread;
  backends still running are cancelled and waited for before it returns. The Arrow
  example uses it.
- `benchmarks/scheduler_overhead.cpp`: each scheduler's cost through `RunPipeline`
  per batch, per batch that blocks, and per run.
- `CancelTaskGroup` and `OnFirstFailure` on every scheduler, and a
  `bp::schedule::PipelineExec` alias.
- A randomized contract test of both runtimes: random pipelines whose operators check
  their per-lane contract on every call.
- CI runs the full Arrow + Folly suite under ASan and UBSan too, and under TSan for
  every scheduler but the Folly-based `AsyncDualPool`. Typed tests are named after
  their scheduler and runtime.
- A dependency-free benchmark of both runtimes' per-batch overhead
  (`-DBROKEN_PIPELINE_BUILD_BENCHMARKS=ON`), and a macOS CI job (Apple Clang, release)
  that runs it.
- Default `Frontend`, `Backend`, `Drain` and `ImplicitSource` implementations for
  operators that need none.
- Core tests that need only GoogleTest (both runtimes, step-by-step parity, shared
  pipes, protocol violations), scheduler tests for cancellation, exceptions, races
  and shared pipes, and an install-and-consume smoke test.
- CI: GCC, Clang with ASan/UBSan and with TSan (`-Werror`), the full Arrow + Folly
  suite, the system-Arrow example, the installed package, and a clang-format check.
