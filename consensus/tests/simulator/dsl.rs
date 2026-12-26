use crate::progress::SeedProgress;
use crate::rng::{Randomness, SplitMix64};
use crate::simulator::Simulator;
use crate::trace::{Trace, record_violation, replica, with_name};
use crate::types::{Context, GlobalState, ManualClock, Replica, ReplicaID};
use anyhow::{Context as _, Result, bail, ensure};
use hotstuff_consensus::executor::Executor;
use hotstuff_consensus::mocks::genesis::genesis_config;
use hotstuff_consensus::mocks::kv::MemoryKV;
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestScheme};
use hotstuff_consensus::mocks::timeouts::FixedPolicy;
use hotstuff_consensus::protocol::leaders::RoundRobin;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::storage::kv_storage::KVStorage;
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::Command;
use hotstuff_consensus::types::clock::ClockSource;
use hotstuff_consensus::types::crypto::Notary;
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub type Sim<S = TestScheme, C = TestCommand, M = TestMempool> = Simulator<VirtualClock, S, C, M>;
pub type State<S = TestScheme, C = TestCommand, M = TestMempool> =
    GlobalState<VirtualClock, S, C, M>;

#[derive(Clone, Copy, Debug)]
pub enum NodeSelector {
    Id(NodeID),
    All,
    Range(u32),
}

pub fn with_probability<CS: ClockSource>(percent: u64) -> impl FnMut(&Context<'_, CS>) -> bool {
    assert!(
        percent <= 100,
        "probability must be between 0 and 100 percent"
    );
    move |ctx| ctx.randomness.chance(percent)
}

pub(super) const COMMAND_SPACE: u64 = 1_000_000;

#[derive(Clone, Default)]
pub struct VirtualClock(Arc<AtomicU64>);

impl ClockSource for VirtualClock {
    type Clock = u64;

    fn now(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

impl ManualClock for VirtualClock {
    fn set(&self, now: u64) {
        self.0.store(now, Ordering::Relaxed);
    }
}

pub struct Setup {
    n: u32,
    twins: BTreeMap<NodeID, u32>,
    crashed: BTreeSet<ReplicaID>,
    view_timeout: u64,
    lock_timeout: u64,
    delay: u64,
    rng: Randomness,
    verbose: bool,
    starts: BTreeMap<ReplicaID, u64>,
    stagger: Option<(u64, u64)>,
}

impl Setup {
    pub fn new(n: u32) -> Self {
        Self {
            n,
            twins: BTreeMap::new(),
            crashed: BTreeSet::new(),
            view_timeout: 100,
            lock_timeout: 30,
            delay: 10,
            rng: Randomness::new(0),
            verbose: false,
            starts: BTreeMap::new(),
            stagger: None,
        }
    }

    pub fn twins(mut self, node_id: NodeID, count: u32) -> Self {
        self.twins.insert(node_id, count);
        self
    }

    pub fn crashed(mut self, ids: impl IntoIterator<Item = u32>) -> Self {
        self.crashed
            .extend(ids.into_iter().map(|id| ReplicaID::from(NodeID(id))));
        self
    }

    pub fn timeouts(mut self, view_timeout: u64, lock_timeout: u64) -> Self {
        self.view_timeout = view_timeout;
        self.lock_timeout = lock_timeout;
        self
    }

    pub fn delay(mut self, delay: u64) -> Self {
        self.delay = delay;
        self
    }

    pub fn rng(mut self, rng: Randomness) -> Self {
        self.rng = rng;
        self
    }

    pub fn verbose(mut self, verbose: bool) -> Self {
        self.verbose = verbose;
        self
    }

    pub fn start_at(mut self, starts: impl IntoIterator<Item = (u32, u64)>) -> Self {
        self.starts.extend(
            starts
                .into_iter()
                .map(|(id, at)| (ReplicaID::from(NodeID(id)), at)),
        );
        self
    }

    pub fn start_in_interval(self, rng: &Randomness, start: u64, end: u64) -> Self {
        let n = self.n;
        self.start_at((0..n).map(|id| (id, rng.range(start, end))))
    }

    pub fn stagger(mut self, max: u64, seed: u64) -> Self {
        self.stagger = Some((max, seed));
        self
    }

    pub fn build(&self) -> Result<Sim> {
        self.build_with(|id, clock, timeouts, leaders| {
            let (replica, _) = Executor::new(
                Notary::new(Arc::new(TestScheme {
                    n: self.n,
                    id: Some(id.node_id),
                })),
                KVStorage::new(MemoryKV::new()),
                TestMempool::new(
                    (u64::from(id.instance) * u64::from(self.n) + u64::from(u32::from(id.node_id)))
                        * COMMAND_SPACE
                        + 1,
                ),
                id.node_id,
                clock,
                timeouts,
                leaders,
                genesis_config(TestScheme {
                    n: self.n,
                    id: None,
                }),
            )?;
            Ok(replica)
        })
    }

    pub fn build_with<S: Scheme, C: Command, M: Mempool<C>>(
        &self,
        mut create_node: impl FnMut(
            ReplicaID,
            VirtualClock,
            FixedPolicy<u64>,
            RoundRobin,
        ) -> Result<Replica<VirtualClock, S, C, M>>,
    ) -> Result<Sim<S, C, M>> {
        for (&node_id, &count) in &self.twins {
            ensure!(
                u32::from(node_id) < self.n,
                "{node_id:?} is outside the committee"
            );
            ensure!(count > 0, "{node_id:?} must have at least one instance");
        }
        let clock = VirtualClock::default();
        let crashed: BTreeSet<_> = self
            .replica_ids()
            .filter(|id| self.crashed.contains(&ReplicaID::from(id.node_id)))
            .collect();
        let mut nodes = BTreeMap::new();
        for id in self.replica_ids() {
            if crashed.contains(&id) {
                continue;
            }
            let replica = create_node(
                id,
                clock.clone(),
                FixedPolicy {
                    view_timeout: self.view_timeout,
                    lock_timeout: self.lock_timeout,
                },
                RoundRobin::new(self.n),
            )?;
            nodes.insert(id, replica);
        }
        let mut starts = self.starts.clone();
        if let Some((max, seed)) = self.stagger {
            let mut rng = SplitMix64::new(seed);
            for id in nodes.keys().filter(|id| id.instance == 0) {
                starts.entry(*id).or_insert_with(|| rng.range(0, max));
            }
        }
        for id in self.replica_ids() {
            let at = starts
                .get(&ReplicaID::from(id.node_id))
                .copied()
                .unwrap_or(0);
            starts.entry(id).or_insert(at);
        }
        let trace = self
            .verbose
            .then(|| {
                Trace::create(
                    &self.describe(&starts, &crashed),
                    self.n,
                    self.rng.seed(),
                    &crashed,
                )
            })
            .transpose()?;
        Ok(Simulator::new(
            clock,
            self.n,
            nodes,
            starts,
            self.delay,
            self.rng.clone(),
            trace,
        ))
    }

    fn replica_ids(&self) -> impl Iterator<Item = ReplicaID> + '_ {
        (0..self.n).flat_map(|id| {
            let node_id = NodeID(id);
            let count = self.twins.get(&node_id).copied().unwrap_or(1);
            (0..count).map(move |instance| ReplicaID { node_id, instance })
        })
    }

    fn describe(&self, starts: &BTreeMap<ReplicaID, u64>, crashed: &BTreeSet<ReplicaID>) -> String {
        let starts: Vec<String> = self
            .replica_ids()
            .filter(|id| !crashed.contains(id))
            .map(|id| format!("{}@{}", replica(id), starts.get(&id).copied().unwrap_or(0)))
            .collect();
        let crashed: Vec<String> = crashed.iter().copied().map(replica).collect();
        format!(
            "n = {}, Δ = {}, view timeout = {}, lock timeout = {}, crashed = [{}], starts = [{}], seed = {}",
            self.n,
            self.delay,
            self.view_timeout,
            self.lock_timeout,
            crashed.join(", "),
            starts.join(", "),
            self.rng.seed()
        )
    }
}

pub fn min_committed_height<S: Scheme, C: Command, M: Mempool<C>>(
    ctx: &Context<'_, VirtualClock, S, C, M>,
) -> u64 {
    ctx.honest_nodes()
        .map(|id| ctx.state.committed_height(id))
        .min()
        .unwrap_or(0)
}

pub fn max_committed_height<S: Scheme, C: Command, M: Mempool<C>>(
    ctx: &Context<'_, VirtualClock, S, C, M>,
) -> u64 {
    ctx.honest_nodes()
        .map(|id| ctx.state.committed_height(id))
        .max()
        .unwrap_or(0)
}

pub fn committed_proposers(state: &State, id: ReplicaID) -> Result<BTreeSet<NodeID>> {
    let replica = state.replica(id).context("the node is not running")?;
    let storage: &dyn ReadStorage<TestScheme, TestCommand> = replica.storage();
    let mut proposers = BTreeSet::new();
    let mut hash = storage.get_exec_hash()?;
    while let Some(block) = storage.get_block_by_hash(&hash)? {
        if block.height == 0 {
            break;
        }
        proposers.insert(NodeID::from(
            ((block.cmd.0 / COMMAND_SPACE) % u64::from(state.committee_size())) as u32,
        ));
        hash = block.parent;
    }
    Ok(proposers)
}

pub fn min_view<S: Scheme, C: Command, M: Mempool<C>>(
    ctx: &Context<'_, VirtualClock, S, C, M>,
) -> View {
    ctx.honest_views().map(|(_, view)| view).min().unwrap_or(0)
}

pub fn max_view<S: Scheme, C: Command, M: Mempool<C>>(
    ctx: &Context<'_, VirtualClock, S, C, M>,
) -> View {
    ctx.honest_views().map(|(_, view)| view).max().unwrap_or(0)
}

pub fn time_reached<S: Scheme, C: Command, M: Mempool<C>>(
    time: u64,
) -> impl Fn(&Context<'_, VirtualClock, S, C, M>) -> bool {
    move |ctx| ctx.state.next_time().is_none_or(|at| at > time)
}

/// Seed count for a scenario; `DST_SEEDS` overrides the default, e.g. for CI.
pub fn seed_count(default: usize) -> usize {
    std::env::var("DST_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub fn random_seeds(count: usize) -> Vec<u64> {
    let mut rng = SplitMix64::new(0);
    (0..count).map(|_| rng.next_u64()).collect()
}

/// Pass the scenario function directly so its name is available for the trace.
pub fn replay(seed: u64, scenario: impl FnOnce(u64, bool) -> Result<()>) -> Result<()> {
    with_name(std::any::type_name_of_val(&scenario), || {
        let result = scenario(seed, true);
        if let Err(err) = &result {
            record_violation(&format!("{err:#}"))?;
        }
        result
    })
}

/// `DST_SHARD=i/n` keeps every n-th seed starting at index i, to split a run across machines.
fn shard(seeds: &[u64]) -> Result<Vec<u64>> {
    let Ok(spec) = std::env::var("DST_SHARD") else {
        return Ok(seeds.to_vec());
    };
    let (i, n) = spec
        .split_once('/')
        .and_then(|(i, n)| Some((i.parse::<usize>().ok()?, n.parse::<usize>().ok()?)))
        .with_context(|| format!("DST_SHARD must be i/n, got {spec}"))?;
    ensure!(i < n, "DST_SHARD index {i} must be less than {n}");
    Ok(seeds.iter().skip(i).step_by(n).copied().collect())
}

pub fn for_each_seed(seeds: &[u64], test: impl Fn(u64, bool) -> Result<()>) -> Result<()> {
    let seeds = &shard(seeds)?;
    let path = std::env::var_os("DST_CHECKPOINT").map(std::path::PathBuf::from);
    let mut progress = SeedProgress::new(std::any::type_name_of_val(&test), seeds, path)?;
    for &seed in &seeds[progress.completed()..] {
        if let Err(err) = test(seed, false) {
            progress.failed(seed)?;
            let Err(rerun) = test(seed, true) else {
                bail!(
                    "seed {seed} failed, then passed when rerun with a trace: the simulation is not deterministic"
                );
            };
            record_violation(&format!("{rerun:#}"))?;
            return Err(err.context(format!("seed {seed}")));
        }
        progress.passed()?;
    }
    Ok(())
}
