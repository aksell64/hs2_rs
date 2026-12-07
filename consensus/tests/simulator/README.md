# Deterministic Simulation Testing

This simulator is a deterministic simulation testing (DST) harness for checking the safety and liveness of the Rust consensus implementation. It runs replicas under virtual time, scheduling message delivery, block synchronization, and timer expiration without relying on wall-clock time. Scenarios control network delays, Byzantine behavior, and node failures and recovery; randomized choices are seeded so that a scenario can be reproduced. For example, run the equivocation scenario from the repository root:

```bash
cargo test -p hotstuff-consensus --features testing --test e2e --release simulator::scenarios::equivocation_test -- --exact --nocapture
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

Pass the scenario to `for_each_seed` with a reproducible sequence from `random_seeds(count)`. The test below runs the scenario above across 1,000 seeds. On the first failure, `for_each_seed` reruns that seed with `verbose = true` to record a trace, then reports the error and seed.

```rust
use super::dsl::{for_each_seed, random_seeds};

#[test]
fn happy_path_seeds() -> anyhow::Result<()> {
    for_each_seed(&random_seeds(1_000), happy_path_scenario)
}
```

## Trace visualization

The browser viewer shows the message timeline, block tree, QCs, commits, and replica state at each simulation step. Select a step to inspect its input, effects, state changes, and preceding events.

Runs with `verbose = true` save traces under `target/tmp/traces/`. To record a specific run, set the seed and scenario in the existing `replay_seed` test, using `replay(seed, equivocation)` for example, then run:

```bash
cargo test -p hotstuff-consensus --features testing --test e2e --release simulator::scenarios::replay_seed -- --exact --nocapture
```

Run the `python3 ... --serve` command printed under `Open trace`. It starts a local HTTP server and opens the viewer in a browser. Press `Ctrl+C` to stop the server.

You will see something like this:

![Simulation trace viewer showing the message timeline, block tree, and commit progress](assets/trace-viewer.png)

## Coverage

The scenarios in [scenarios.rs](scenarios.rs) check safety throughout execution. Before GST, delivery follows the scenario's delay or isolation policy. Network and blocksync delays are fixed at `delta` afterward; pre-GST deliveries are capped at `GST + delta`. Commit progress means that every honest replica exceeds the maximum honest committed height recorded at entry into the selected epoch.

### Equivocation

**Network and nodes:** Pre-GST delays sampled from `1..=100 * delta`; staggered starts. A random subset of the `f` Byzantine replicas activates equivocation with 70% probability per input. An active leader sends two conflicting proposals for the same view to each recipient.

**What we check:** Safety and commit progress within the deadline for the next epoch after GST and honest startup.

**Result:** Success — 10,000 seeds, 0 failures.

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

**Result:** Success — 100 seeds, 0 failures.

### Recovery among honest replicas

**Network and nodes:** Pre-GST delays sampled from `1..=100 * delta`. A random nonempty subset of honest replicas stops and later recovers from its databases. All Byzantine replicas suppress outgoing network messages after the last selected honest replica stops.

**What we check:** Whether the honest replicas can resume epoch advancement and commit progress after recovery.

**Result:** **Failure of liveness**, reproduced with seed `4532161160992623299`. Some recovered replicas remain in an old epoch after missing its boundary certificates; the current recovery path does not ensure they receive a newer QC or TC. The remaining replicas cannot assemble the quorum needed to advance, and the simulation stalls with `no events, no timers`. The Rust test expects this panic, so reproducing the failure passes the test. These additional honest crashes exceed the fixed fault model.
