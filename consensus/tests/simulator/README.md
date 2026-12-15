# Deterministic Simulation Testing

This simulator is a deterministic simulation testing (DST) harness for checking the safety and liveness of the Rust consensus implementation. It runs replicas under virtual time, scheduling message delivery, block synchronization, and timer expiration without relying on wall-clock time. Scenarios control network delays, Byzantine behavior, and node failures and recovery; randomized choices are seeded so that a scenario can be reproduced. For example, run the equivocation scenario from the repository root:

```bash
cargo test -p hotstuff-consensus --features dst --test simulator --release scenarios::equivocation_test -- --exact --nocapture
```

## Writing tests

Tests in [scenarios.rs](scenarios.rs) use `Setup` to configure the committee, delivery delay, and timeouts, then pass the simulator to a `Runner`. An `Env` defines the invariants and stopping condition; `Runner::run` advances virtual time and checks the invariants after each simulation step. The happy path below uses four honest replicas, a fixed delivery delay, and replica start times drawn from the seeded `Randomness` generator shared with `Setup`. It checks `safety()` throughout execution and stops when every replica has committed height 5 or higher, failing if the condition is not reached by virtual time 2,000. The `verbose` flag enables trace recording.

```rust
use super::dsl::{Setup, min_committed_height};
use super::invariants::safety;
use super::rng::Randomness;
use super::runner::{Env, Runner};

fn happy_path_scenario(seed: u64, verbose: bool) -> anyhow::Result<()> {
    let rnd = Randomness::new(seed);
    let sim = Setup::new(4)
        .rng(rnd.clone())
        .verbose(verbose)
        .delay(10)
        .timeouts(300, 100)
        .start_in_interval(&rnd, 0, 50)
        .build()?;
    let mut runner = Runner::new(sim);
    let mut env = Env::new()
        .invariant(safety())
        .stop_cond(|ctx| min_committed_height(ctx) >= 5)
        .deadline(2_000);

    runner.run(&mut env)
}
```

Use `runner.schedule_restart(replica_id, stop_at, recover_at, factory)?` to schedule a replica's stop and recovery in the timeline. The simulator retains its database, discards its in-memory state, and clears its timers and pending blocksync deliveries. At `recover_at`, it calls the `FnOnce` factory with that database and the simulator's clock source. The factory returns a new replica and its recovery effects, which the simulator executes through the current adversary. Each replica can have multiple restart intervals, with a strict gap between them. Stop and recovery events appear in the trace and are followed by the usual invariant checks.

Pass the scenario to `for_each_seed` with a reproducible sequence from `random_seeds(count)`. The test below runs the scenario above across 1,000 seeds. On the first failure, `for_each_seed` reruns that seed with `verbose = true` to record a trace, then reports the error and seed.

```rust
use super::dsl::{for_each_seed, random_seeds};

#[test]
fn happy_path_seeds() -> anyhow::Result<()> {
    for_each_seed(&random_seeds(1_000), happy_path_scenario)
}
```

`for_each_seed` reports completed seeds every 3% and at completion. Set `DST_CHECKPOINT` to save progress every 10 seconds, at each progress report, and before replaying a failure:

```bash
DST_CHECKPOINT="$PWD/target/tmp/twins-checkpoint.json" \
  cargo test -p hotstuff-consensus --features dst --test simulator --release \
  scenarios::twins_test -- --exact --nocapture --test-threads=1
```

Run the same command again to resume from the checkpoint's `next_seed`. The file records the scenario, completed count, last completed seed, next seed, and elapsed time. It is replaced atomically; an interrupted run may repeat work since the last save. Resume requires the same scenario and seed sequence. Use the same code and settings when continuing a run; use a new checkpoint path to start from the beginning. Keep each checkpoint exclusive to one running test.

## Trace visualization

The browser viewer shows the message timeline, block tree, QCs, commits, and replica state at each simulation step. Select a step to inspect its input, effects, state changes, and preceding events.

Runs with `verbose = true` save traces under `target/tmp/traces/`. To record a specific run, set the seed and scenario in the existing `replay_seed` test, using `replay(seed, equivocation)` for example, then run:

```bash
cargo test -p hotstuff-consensus --features dst --test simulator --release scenarios::replay_seed -- --exact --nocapture
```

Run the `python3 ... --serve` command printed under `Open trace`. It starts a local HTTP server and opens the viewer in a browser. Press `Ctrl+C` to stop the server.

You will see something like this:

![Simulation trace viewer showing the message timeline, block tree, and commit progress](assets/trace-viewer.png)

## Coverage

The scenarios in [scenarios.rs](scenarios.rs) check safety throughout execution. Before GST, delivery follows the scenario's delay or isolation policy. After GST, each network delivery and blocksync result gets a seeded random delay in `1..=delta`; messages to the same replica are delivered immediately. Pre-GST deliveries are capped at `GST + delta`. Commit progress means that every honest replica exceeds the maximum honest committed height recorded at entry into the selected epoch. The results below predate randomized post-GST delays; the scenarios have not yet been rerun with this change.

### Equivocation

**Network and nodes:** Pre-GST delays sampled from `1..=100 * delta`; staggered starts. A random subset of the `f` Byzantine replicas activates equivocation with 70% probability per input. An active leader sends two conflicting proposals for the same view to each recipient.

**What we check:** Safety and commit progress within the deadline for the next epoch after GST and honest startup.

**Result:** Success — 10,000 seeds, 0 failures.

### Twins

**Network and nodes:** `f = 2..=5`, `n = 3f + 1`; each faulty identity has one to `f - 1` additional instances with independent state. Before GST, `chaos` divides time into `1..=min(16, GST)` phases with random boundaries. Each phase selects a fixed delay, uniform delays, a random partition, isolation of a random group, or `HoldUntil`, with independently sampled parameters. Fixed delays and uniform bounds lie in `1..=100 * delta`; partitions and pauses use a base delay in `1..=delta`, with their release time inside the phase. Groups use `ReplicaID`, so twins of the same identity can be separated. A packet uses the policy active when it is sent; later phase changes do not reschedule it. `HoldUntil` also holds blocksync results, while `Partition` applies only its base delay to blocksync because the simulator does not model a sync sender. The `until_gst` wrapper bounds pending deliveries by `GST + delta` and samples each new delivery delay after GST from `1..=delta`.

Up to `f` randomly selected faulty replica instances that start before GST are scheduled to stop after their start and no later than GST. Each recovers from its own database at a random time strictly after its stop and no later than `GST + 2 * epoch_duration`. Twins can stop and recover independently. Honest replicas stay online.

The network uses a separate seed derived from the scenario seed. Verbose traces record that seed, the restart schedule, and phase boundaries with the chosen policies and their parameters.

**What we check:** Safety throughout execution, commit progress within the deadline for the next epoch after GST and honest startup, and complete exit from that epoch by its deadline. The run then waits for any remaining scheduled recoveries, continuing to check safety. Liveness deadlines do not wait for faulty replicas to recover.

**Result:** Not run with the new `chaos` policy and scheduled restarts.

### No epoch QC broadcast

**Network and nodes:** `n = 4`, `f = 1`; staggered starts and `chaos` before GST, followed by delivery delays in `1..=delta`. All three honest replicas are mutants that suppress standalone QC broadcasts at epoch boundaries, while retaining proposals, statuses, TC forwarding, timers, and block synchronization. They remain included in all honest-node checks. Node `n0`, the first leader of every epoch, is Byzantine. After GST, it reveals the first available epoch-boundary QC to one randomly selected honest replica, then suppresses all further outgoing network messages.

**What we check:** Safety throughout execution and commit progress by `first_epoch_entry + epoch_duration + 2d`, where `d = delta + blocksync_delta`. The measured epoch is the next one after the highest honest view once GST has passed and every honest replica has started. The Rust test expects a panic containing `no progress without QC broadcasts`, so reproducing the commit-progress failure passes the test.

**Result:** **Commit-progress deadline missed**, reproduced with seed `9018883062403043925`. At steps 2546–2548, `n0` sends `QC(275)` only to `n3`, which enters epoch 276 without rebroadcasting it. Nodes `n1` and `n2` receive the QC later through status messages and start their epoch timers roughly one and two view timeouts behind `n3`. This misalignment prevents the proposal in view 277 from gathering a quorum; all honest committed heights remain at 267 through the deadline of 149281. The trace demonstrates a missed progress deadline, not a permanent halt.

### Tail fork

**Network and nodes:** Pre-GST delays sampled from `1..=100 * delta`; staggered starts; `f = 3..=5`, `n = 3f + 1`. Every Byzantine leader proposes on the justify of the block certified by `high_qc`, bypassing the certified tip.

**What we check:** Safety, bounded commit progress, and complete exit from the measured epoch. After a common commit in the following epoch, check `1 <= lost <= 3f`, where `lost` counts views whose blocks did not enter the committed chain.

**Result:** Success — 10,000 seeds, 0 failures.

### Non-monotonic votes

**Network and nodes:** Pre-GST delays sampled from `1..=10_000 * delta`; staggered starts. Selected Byzantine replicas bypass the current-view and last-voted-view checks with 70% activation probability per input, while retaining the lock check.

**What we check:** Safety and commit progress within the deadline for the next epoch after GST and honest startup.

**Result:** Success — 10,000 seeds, 0 failures.

### Isolated honest replica catches up

**Network and nodes:** `f = 1..=3`, `n = 3f + 1`; all replicas start at time zero. One randomly selected honest replica is isolated until GST, chosen at two to five epoch durations. Messages crossing the isolation boundary and blocksync deliveries to that replica wait until `GST + delta`. Byzantine replicas behave normally before GST and suppress all outgoing network messages afterward.

**What we check:** The isolated replica has fallen behind in committed height at GST. After healing, all honest replicas cross the selected epoch boundary within `2d` of the first honest entry and make commit progress by the epoch deadline, with `d = delta + blocksync_delta`. Safety is checked throughout execution.

**Result:** Not run; the test is configured for 10,000 seeds.

### Recovery among Byzantine replicas

**Network and nodes:** Pre-GST delays sampled from `1..=100 * delta`; staggered starts. Of the `f` faulty replicas, `f-k` behave normally, then stop at random times and recover from their databases. Once all selected replicas have stopped, the other `k` suppress outgoing network messages. Honest replicas stay online.

**What we check:** After GST and recovery, all honest replicas cross the selected epoch boundary within `2d` of the first honest entry and make commit progress by the epoch deadline. Recovered faulty replicas remain outside the honest-node checks.

**Result:** Success — 100 seeds, 0 failures before the switch to scheduled restarts. Not rerun after this change.

### Recovery among honest replicas

**Network and nodes:** Pre-GST delays sampled from `1..=100 * delta`. A random nonempty subset of honest replicas stops and later recovers from its databases. All Byzantine replicas suppress outgoing network messages after the last selected honest replica stops.

**What we check:** Whether the honest replicas can resume epoch advancement and commit progress after recovery.

**Result:** **Failure of liveness**, reproduced with seed `4532161160992623299` before the switch to scheduled restarts; not rerun after this change. Some recovered replicas remain in an old epoch after missing its boundary certificates; the current recovery path does not ensure they receive a newer QC or TC. The remaining replicas cannot assemble the quorum needed to advance, and the simulation stalls with `no events, no timers`. The Rust test expects this panic, so reproducing the failure passes the test. These additional honest crashes exceed the fixed fault model.
