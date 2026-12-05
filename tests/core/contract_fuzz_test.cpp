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

// Randomized contract test of both runtimes, with no dependencies but GoogleTest.
//
// Each run builds a random pipeline: 1-5 channels, pipes shared by several channels,
// implicit sources (so several stages), dop 1-4. Its operators check, on every call,
// the per-lane contract the runtimes promise them. A simulated scheduler steps lanes
// and fires resumers in random order. At the end, every pipe with a drain must have
// been drained exactly once per lane, every sink BLOCKED re-entered once, and every
// row must have reached the sink.

#include <broken_pipeline/broken_pipeline.h>

#include <gtest/gtest.h>

#include <cstddef>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace bp::contract_fuzz_test {
namespace {

struct Status {
  static Status OK() { return Status(); }
  Status() = default;
  explicit Status(std::string msg) : msg_(std::move(msg)) {}
  bool ok() const { return msg_.empty(); }
  const std::string& message() const { return msg_; }

 private:
  std::string msg_;
};

template <class T>
class Result {
 public:
  Result(T value) : data_(std::move(value)) {}
  Result(Status status) : data_(std::move(status)) {}
  bool ok() const { return std::holds_alternative<T>(data_); }
  Status status() const { return ok() ? Status::OK() : std::get<Status>(data_); }
  T& ValueOrDie() & { return std::get<T>(data_); }
  const T& ValueOrDie() const& { return std::get<T>(data_); }
  T ValueOrDie() && { return std::move(std::get<T>(data_)); }

 private:
  std::variant<T, Status> data_;
};

struct Traits {
  using Batch = long;  // a number of rows
  using Status = contract_fuzz_test::Status;
  template <class T>
  using Result = contract_fuzz_test::Result<T>;
  static Status ProtocolError(std::string_view message) {
    return Status("protocol: " + std::string(message));
  }
};

using OpOutput = bp::OpOutput<Traits>;
using OpResult = bp::OpResult<Traits>;
using TaskContext = bp::TaskContext<Traits>;

class SimResumer final : public bp::Resumer {
 public:
  void Resume() override { resumed = true; }
  bool IsResumed() const override { return resumed; }
  bool resumed = false;
};

class SimAwaiter final : public bp::Awaiter {
 public:
  std::vector<std::shared_ptr<bp::Resumer>> resumers;
};

/// The randomness, the resumers not yet fired, and what the operators observed.
struct World {
  explicit World(std::uint64_t seed) : rng(seed) {}

  int Rand(int n) { return std::uniform_int_distribution<int>(0, n - 1)(rng); }

  std::shared_ptr<bp::Resumer> NewResumer() {
    auto resumer = std::make_shared<SimResumer>();
    pending.push_back(resumer);
    return resumer;
  }

  void Violate(std::string violation) { violations.push_back(std::move(violation)); }

  std::mt19937_64 rng;
  std::vector<std::shared_ptr<SimResumer>> pending;
  std::vector<std::string> violations;
  long rows_in = 0;
  long rows_out = 0;
};

/// Emits 0-3 random batches per lane, sometimes blocking first or finishing with the
/// last batch.
class FuzzSource final : public bp::SourceOp<Traits> {
 public:
  FuzzSource(std::string name, int dop, World& world)
      : bp::SourceOp<Traits>(std::move(name)), world_(world), lanes_(dop), done_(dop) {
    for (auto& lane : lanes_) {
      for (int i = world.Rand(4); i > 0; --i) {
        const long rows = 1 + world.Rand(5);
        lane.push_back(rows);
        world.rows_in += rows;
      }
    }
  }

  bp::PipelineSource<Traits> Source() override {
    return [this](const TaskContext&, bp::ThreadId lane_id) -> OpResult {
      if (done_[lane_id]) {
        world_.Violate(Name() + ": called after FINISHED");
      }
      if (world_.Rand(5) == 0) {
        return OpOutput::Blocked(world_.NewResumer());
      }
      auto& lane = lanes_[lane_id];
      if (lane.empty()) {
        done_[lane_id] = true;
        return OpOutput::Finished();
      }
      const long rows = lane.back();
      lane.pop_back();
      if (lane.empty() && world_.Rand(2) == 0) {
        done_[lane_id] = true;
        return OpOutput::Finished(rows);
      }
      return OpOutput::SourcePipeHasMore(rows);
    };
  }

 private:
  World& world_;
  std::vector<std::vector<long>> lanes_;
  std::vector<bool> done_;
};

/// Buffers rows and emits them in random chunks, at random blocking or yielding. Checks
/// that it is fed only when it has no output pending, re-entered only when it has,
/// and drained once per lane, after its last input.
class FuzzPipe final : public bp::PipeOp<Traits> {
 public:
  FuzzPipe(std::string name, int dop, bool has_drain, bool has_implicit_source,
           World& world)
      : bp::PipeOp<Traits>(std::move(name)),
        world_(world),
        lanes_(dop),
        has_drain_(has_drain),
        has_implicit_source_(has_implicit_source),
        dop_(dop) {}

  bp::PipelinePipe<Traits> Pipe() override {
    return [this](const TaskContext&, bp::ThreadId lane_id,
                  std::optional<long> input) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (lane.drain_started) {
        world_.Violate(Name() + ": piped after its drain started");
      }
      if (input.has_value()) {
        if (lane.state != kIdle) {
          world_.Violate(Name() + ": fed while output pending");
        }
        lane.rows += *input;
      } else if (lane.state == kIdle) {
        world_.Violate(Name() + ": re-entered without output pending");
      }
      return Step(lane, lane.state, /*draining=*/false);
    };
  }

  bp::PipelineDrain<Traits> Drain() override {
    if (!has_drain_) {
      return {};
    }
    return [this](const TaskContext&, bp::ThreadId lane_id) -> OpResult {
      auto& lane = lanes_[lane_id];
      if (lane.state != kIdle) {
        world_.Violate(Name() + ": drained while pipe output pending");
      }
      if (lane.drain_done) {
        world_.Violate(Name() + ": drained again after FINISHED");
      }
      if (!lane.drain_started) {
        lane.drain_started = true;
        ++lane.drains;
      }
      return Step(lane, lane.drain_state, /*draining=*/true);
    };
  }

  std::unique_ptr<bp::SourceOp<Traits>> ImplicitSource() override {
    if (!has_implicit_source_) {
      return nullptr;
    }
    return std::make_unique<FuzzSource>(Name() + ".implicit", dop_, world_);
  }

  bool HasDrain() const { return has_drain_; }
  int Drains(int lane_id) const { return lanes_[lane_id].drains; }

 private:
  enum State { kIdle, kPending, kBlocked, kYielded };
  struct Lane {
    long rows = 0;
    State state = kIdle;
    State drain_state = kIdle;
    bool drain_started = false;
    bool drain_done = false;
    int drains = 0;
  };

  OpResult Step(Lane& lane, State& state, bool draining) {
    if (state == kYielded) {
      state = kPending;  // re-entered after the yield: hand back
      return OpOutput::PipeYieldBack();
    }
    const int choice = world_.Rand(10);
    if (choice == 0) {
      state = kBlocked;
      return OpOutput::Blocked(world_.NewResumer());
    }
    if (choice == 1) {
      state = kYielded;
      return OpOutput::PipeYield();
    }
    if (lane.rows == 0) {
      state = kIdle;
      if (draining) {
        lane.drain_done = true;
        return OpOutput::Finished();
      }
      return OpOutput::PipeSinkNeedsMore();
    }
    long chunk = 1 + world_.Rand(static_cast<int>(lane.rows));
    if (draining) {
      if (chunk == lane.rows && world_.Rand(2) == 0) {
        lane.rows = 0;
        state = kIdle;
        lane.drain_done = true;
        return OpOutput::Finished(chunk);
      }
      lane.rows -= chunk;
      state = kPending;
      return OpOutput::SourcePipeHasMore(chunk);
    }
    int kind = world_.Rand(3);  // 0: hold the rows, 1: emit some, 2: emit evenly
    if (!has_drain_) {
      // Without a drain, rows held now would be lost: emit them all eventually.
      kind = kind == 0 ? 1 : kind;
      chunk = kind == 2 ? lane.rows : chunk;
    }
    if (kind == 0) {
      state = kIdle;
      return OpOutput::PipeSinkNeedsMore();
    }
    lane.rows -= chunk;
    if (kind == 1 && lane.rows > 0) {
      state = kPending;
      return OpOutput::SourcePipeHasMore(chunk);
    }
    state = kIdle;  // what is left, if anything, waits for more input or the drain
    return OpOutput::PipeEven(chunk);
  }

  World& world_;
  std::vector<Lane> lanes_;
  bool has_drain_;
  bool has_implicit_source_;
  int dop_;
};

/// Counts rows; blocks at random and checks each BLOCKED gets one re-entry.
class FuzzSink final : public bp::SinkOp<Traits> {
 public:
  FuzzSink(int dop, World& world) : world_(world), blocked_(dop), reentered_(dop) {}

  bp::PipelineSink<Traits> Sink() override {
    return [this](const TaskContext&, bp::ThreadId lane_id,
                  std::optional<long> input) -> OpResult {
      if (input.has_value()) {
        world_.rows_out += *input;
      } else {
        ++reentered_[lane_id];
      }
      if (world_.Rand(6) == 0) {
        ++blocked_[lane_id];
        return OpOutput::Blocked(world_.NewResumer());
      }
      return OpOutput::PipeSinkNeedsMore();
    };
  }

  int Blocked(int lane_id) const { return blocked_[lane_id]; }
  int Reentered(int lane_id) const { return reentered_[lane_id]; }

 private:
  World& world_;
  std::vector<int> blocked_;
  std::vector<int> reentered_;
};

/// Steps the group's task instances one at a time in random order, firing a pending
/// resumer at random; returns an error message, or nothing once all are finished.
std::optional<std::string> RunGroup(const bp::TaskGroup<Traits>& group, World& world) {
  TaskContext ctx;
  ctx.resumer_factory = [&world]() -> Result<std::shared_ptr<bp::Resumer>> {
    return world.NewResumer();
  };
  ctx.awaiter_factory = [](std::vector<std::shared_ptr<bp::Resumer>> resumers)
      -> Result<std::shared_ptr<bp::Awaiter>> {
    if (resumers.empty()) {
      return Status("awaiter without resumers");
    }
    auto awaiter = std::make_shared<SimAwaiter>();
    awaiter->resumers = std::move(resumers);
    return std::shared_ptr<bp::Awaiter>(std::move(awaiter));
  };

  enum TaskState { kRunnable, kBlocked, kDone };
  const std::size_t num_tasks = group.NumTasks();
  std::vector<TaskState> states(num_tasks, kRunnable);
  std::vector<std::shared_ptr<SimAwaiter>> awaiters(num_tasks);
  for (long step = 0; step < 200000; ++step) {
    std::vector<std::size_t> runnable;
    bool any_blocked = false;
    for (std::size_t task_id = 0; task_id < num_tasks; ++task_id) {
      if (states[task_id] == kBlocked) {
        for (const auto& resumer : awaiters[task_id]->resumers) {
          if (resumer->IsResumed()) {
            states[task_id] = kRunnable;
            break;
          }
        }
      }
      if (states[task_id] == kRunnable) {
        runnable.push_back(task_id);
      }
      any_blocked = any_blocked || states[task_id] == kBlocked;
    }
    if (runnable.empty() && !any_blocked) {
      return std::nullopt;
    }
    std::vector<std::shared_ptr<SimResumer>> unfired;
    for (const auto& resumer : world.pending) {
      if (!resumer->resumed) {
        unfired.push_back(resumer);
      }
    }
    if (!unfired.empty() && (runnable.empty() || world.Rand(3) == 0)) {
      unfired[world.Rand(static_cast<int>(unfired.size()))]->Resume();
      continue;
    }
    if (runnable.empty()) {
      return "deadlock: every lane blocked and no resumer left to fire";
    }
    const auto task_id = runnable[world.Rand(static_cast<int>(runnable.size()))];
    auto result = group.Task()(ctx, task_id);
    if (!result.ok()) {
      return result.status().message();
    }
    const auto& status = result.ValueOrDie();
    if (status.IsFinished()) {
      states[task_id] = kDone;
    } else if (status.IsCancelled()) {
      return "cancelled";
    } else if (status.IsBlocked()) {
      states[task_id] = kBlocked;
      awaiters[task_id] = std::static_pointer_cast<SimAwaiter>(status.GetAwaiter());
    }
  }
  return "livelock: step budget exhausted";
}

/// Builds and runs one random pipeline; returns what went wrong, if anything.
std::vector<std::string> RunOnce(std::uint64_t seed, bool coro) {
  World world(seed);
  const int dop = 1 + world.Rand(4);
  // Pipes form chains: each has at most one successor, so channels that share a pipe
  // share every pipe after it.
  const int num_pipes = world.Rand(8);
  std::vector<int> next(num_pipes);
  for (int i = 0; i < num_pipes; ++i) {
    next[i] = (i + 1 < num_pipes && world.Rand(4) != 0)
                  ? i + 1 + world.Rand(num_pipes - i - 1)
                  : -1;
  }
  std::vector<std::unique_ptr<FuzzPipe>> pipes;
  for (int i = 0; i < num_pipes; ++i) {
    pipes.push_back(std::make_unique<FuzzPipe>(
        "P" + std::to_string(i), dop, world.Rand(3) != 0, world.Rand(4) == 0, world));
  }
  std::vector<std::unique_ptr<FuzzSource>> sources;
  std::vector<bp::Pipeline<Traits>::Channel> channels;
  std::set<int> used;
  for (int c = 1 + world.Rand(5); c > 0; --c) {
    sources.push_back(std::make_unique<FuzzSource>("S" + std::to_string(c), dop, world));
    std::vector<bp::PipeOp<Traits>*> chain;
    if (num_pipes > 0 && world.Rand(4) != 0) {
      for (int p = world.Rand(num_pipes); p != -1; p = next[p]) {
        chain.push_back(pipes[p].get());
        used.insert(p);
      }
    }
    channels.push_back({sources.back().get(), std::move(chain)});
  }
  FuzzSink sink(dop, world);
  bp::Pipeline<Traits> pipeline("Fuzz", channels, &sink);

  std::vector<std::string> problems;
  auto exec = bp::Compile(pipeline, dop);  // implicit sources add their rows here
  for (const auto& pipelinexe : exec.Pipelinexes()) {
    auto group =
        coro ? pipelinexe.PipeExecCoro().TaskGroup() : pipelinexe.PipeExec().TaskGroup();
    if (auto error = RunGroup(group, world)) {
      problems.push_back(*error);
      return problems;
    }
  }
  problems = world.violations;
  for (int p : used) {
    for (int lane = 0; lane < dop; ++lane) {
      if (pipes[p]->HasDrain() && pipes[p]->Drains(lane) != 1) {
        problems.push_back(pipes[p]->Name() + ": drained " +
                           std::to_string(pipes[p]->Drains(lane)) + " times on a lane");
      }
    }
  }
  for (int lane = 0; lane < dop; ++lane) {
    if (sink.Blocked(lane) != sink.Reentered(lane)) {
      problems.push_back("sink: BLOCKED " + std::to_string(sink.Blocked(lane)) +
                         " times, re-entered " + std::to_string(sink.Reentered(lane)));
    }
  }
  if (world.rows_in != world.rows_out) {
    problems.push_back("rows in " + std::to_string(world.rows_in) + ", rows out " +
                       std::to_string(world.rows_out));
  }
  return problems;
}

class ContractFuzzTest : public ::testing::TestWithParam<bool> {};

INSTANTIATE_TEST_SUITE_P(Runtimes, ContractFuzzTest, ::testing::Values(false, true),
                         [](const auto& info) {
                           return info.param ? "PipeExecCoro" : "PipeExec";
                         });

TEST_P(ContractFuzzTest, RandomPipelinesKeepEveryOperatorContract) {
  constexpr std::uint64_t kRuns = 3000;
  int failures = 0;
  for (std::uint64_t seed = 0; seed < kRuns; ++seed) {
    const auto problems = RunOnce(seed * 104729 + 99991, GetParam());
    if (!problems.empty() && ++failures <= 5) {
      ADD_FAILURE() << "seed " << seed << ": " << problems.front() << " (and "
                    << problems.size() - 1 << " more)";
    }
  }
  EXPECT_EQ(failures, 0);
}

}  // namespace
}  // namespace bp::contract_fuzz_test
