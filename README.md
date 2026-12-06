# Broken Pipeline

Broken Pipeline is a header-only C++20 library that defines a protocol for
batch-at-a-time execution pipelines that are driven without blocking threads. Operators
(sources, pipes, sinks) and the scheduler that runs them talk only through this protocol.
The library also ships a reference runtime that runs a compiled pipeline as small,
resumable steps.

A Rust implementation of the same protocol lives in
[broken-pipeline-rs](https://github.com/zanmato1984/broken-pipeline-rs).

See [CHANGELOG.md](CHANGELOG.md) for what changed.

## Positioning

Broken Pipeline exists so that any host can adopt pipelined, non-blocking execution
without major surgery, whether it is a new project or an existing engine being
retrofitted.

A host already has a scheduler, a threading model and an async model, and usually has
good reasons for each. Broken Pipeline respects them and assumes as little about them as
it can:

- It does not own threads, pools, an event loop or an async runtime.
- It does not decide when, where or on which thread a step runs.
- It does not decide how a blocked task waits or how it is woken.
- It does not touch batches, errors or results: their types are the host's.

The price is a high level of abstraction. Where a library would normally pick an
implementation (a thread pool, futures, coroutines, a status type), Broken Pipeline
defines an interface and lets the host plug in what it has. This is deliberate: every
assumption the protocol made would be one more thing a host might have to change to
adopt it.

## Goals

- Define a small, explicit protocol between operators, a pipeline runtime and a
  scheduler.
- Make operator execution small-step and resumable, so no thread ever blocks inside an
  operator.
- Stay independent of any data structure library, scheduler or async runtime.
- Let operators written once run unchanged under any host that follows the protocol.

## What the host provides

The surface a host must implement is small:

- **Traits**: its batch, status and result types (`Traits`, see the
  [protocol reference](docs/protocol.md#traits)).
- **A way to drive task groups**: call each task instance repeatedly until it finishes,
  and act on what it returns (`Continue`, `Blocked`, `Yield`, `Finished`, `Cancelled`).
- **Resumer and awaiter factories**: its own wake-up primitive, wrapped as a `Resumer`,
  and its own way to wait for one, wrapped as an `Awaiter`.
- **Orchestration**: which task groups run in what order, and how several pipelines
  relate to each other.

What Broken Pipeline leaves to the host on purpose: the scheduler, threads, the async
runtime, and orchestration across pipelines. [docs/adoption-guide.md](docs/adoption-guide.md)
walks through the mapping.

## Non-goals

- Concrete operators.
- A scheduler, thread pool, async runtime or engine loop in the core.
- Orchestration across pipelines. The protocol orders the stages of one pipeline; how
  pipelines depend on each other is host policy.
- Early termination inside the protocol: a pipe or sink cannot end its upstream, and
  `FINISHED` from a pipe or sink is a protocol violation. A host can still stop early
  by a convention described in [docs/design.md](docs/design.md#early-termination).

## Documentation

- [docs/adoption-guide.md](docs/adoption-guide.md): how a host maps its scheduler,
  threads, async primitives and types onto the protocol, and what it must guarantee.
- [docs/protocol.md](docs/protocol.md): the protocol reference: terminology, Traits,
  tasks, operators, pipelines, compilation, the reference runtimes and their contracts.
- [docs/design.md](docs/design.md): why the protocol is shaped the way it is, and the
  tradeoffs it makes on purpose.
- [docs/protocol-validation.md](docs/protocol-validation.md): the bundled schedulers and
  `RunPipeline`, which exist to validate the protocol under very different host models.
- API reference: generate it with Doxygen from the headers
  (`doxygen docs/Doxyfile`, output in `build-docs/html`).

## Repository layout

- `include/broken_pipeline/`: the core headers (`broken_pipeline.h` includes all of
  them), and `traits/arrow.h`, an optional Apache Arrow Traits adapter.
- `include/broken_pipeline/schedule/` and `src/schedule/`: the optional
  `broken_pipeline::schedule` library, the protocol's validation harness (Arrow, Folly,
  glog).
- `tests/`: `tests/core/` needs only GoogleTest; the rest also needs Apache Arrow, Folly
  and glog.
- `benchmarks/`: the per-step overhead of the reference runtime, and of the validation
  schedulers.
- `examples/`: host projects that link the library with a bundled or a system Arrow.

CMake targets:

- `broken_pipeline::broken_pipeline`: the header-only core (INTERFACE target).
- `broken_pipeline::schedule`: the optional validation library.

Both are available from a subproject (`add_subdirectory`) and from an installed package
(`cmake --install`, then `find_package(broken_pipeline CONFIG REQUIRED)`);
`tests/install-consumer` is a minimal consumer of the installed package.

```cpp
#include <broken_pipeline/broken_pipeline.h>
```

## Build

The core is header-only. Build the interface target:

```bash
cmake -S . -B build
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

Build and run every test, including the validation schedulers (requires the Arrow C++
CMake package, Folly, glog and GoogleTest; `conda/broken-pipeline-dev.yml` provides all
of them):

```bash
conda env create -f conda/broken-pipeline-dev.yml
conda activate broken-pipeline-dev
cmake --preset tests -DCMAKE_PREFIX_PATH="$CONDA_PREFIX"
cmake --build --preset tests
ctest --preset tests
```

Generate the API reference (requires Doxygen):

```bash
doxygen docs/Doxyfile
```

CI (`.github/workflows/ci.yml`):

- checks formatting with clang-format 17, and builds the API reference with Doxygen
  warnings as errors;
- runs the core tests with GCC, with Clang under AddressSanitizer and
  UndefinedBehaviorSanitizer, with Clang under ThreadSanitizer, and with Apple Clang on
  macOS in Release, which also runs the benchmark (the Clang builds with `-Werror`);
- builds `tests/install-consumer` against the installed package;
- runs the full suite in the conda environment three times: plain (with the
  system-Arrow example), under AddressSanitizer and UndefinedBehaviorSanitizer, and under
  ThreadSanitizer. Folly is not built with TSan, so the TSan run leaves out the tests on
  Folly executors (`AsyncDualPool`, `FutureAwaiter`).

Typed tests are named after their runtime and scheduler (`ScheduleTest/ParallelCoro.X`),
so a `--gtest_filter` picks them.

The core tests include a randomized contract test (`tests/core/contract_fuzz_test.cpp`):
thousands of random pipelines (shared pipes, implicit sources, several stages, dop 1-4)
whose operators check, on every call, the per-lane contract the runtimes promise them.
A simulated scheduler drives them, stepping lanes and firing resumers in random order.

## License

Licensed under the Apache License, Version 2.0. See `LICENSE`.
