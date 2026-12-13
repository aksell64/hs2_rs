use crate::adversary::{
    Adversary, ByzantineContext, ByzantineProxy, DeliveryContext, DeliveryPolicy, chained_proxy,
};
use crate::dsl::COMMAND_SPACE;
use crate::rng::Randomness;
use crate::timeline::Timeline;
use crate::trace::{Snapshot, Trace, describe, node};
use crate::viewer::NodeSnapshot;
use anyhow::{Context as _, Result, anyhow, ensure};
use bytes::Bytes;
use codec::{DecodeAll, Encode};
use hotstuff_consensus::mocks::genesis::genesis_config;
use hotstuff_consensus::mocks::kv::MemoryKV;
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestDigest, TestScheme};
use hotstuff_consensus::mocks::timeouts::FixedPolicy;
use hotstuff_consensus::types::message::{Message as ProtocolMessage, Recipient};
use hotstuff_consensus::network::network::Packet as NetworkPacket;
use hotstuff_consensus::protocol::driver::DriverInput;
use hotstuff_consensus::protocol::leaders::RoundRobin;
use hotstuff_consensus::sm::{Effects, NodeState};
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::storage::kv_storage::KVStorage;
use hotstuff_consensus::timer::queue::TimerQueue;
use hotstuff_consensus::timer::service::{TimerCommand, TimerEvent};
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::{Block, Command};
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_consensus::types::genesis::GenesisConfig;
use hotstuff_crypto::sign::Scheme;
use hotstuff_consensus::types::clock::{Clock, ClockSource};
use hotstuff_consensus::types::crypto::Notary;
use hotstuff_types::node::NodeID;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

pub type NodeStorage = KVStorage<MemoryKV<Vec<u8>, Vec<u8>>>;

pub type Replica<CS, S = TestScheme, C = TestCommand, M = TestMempool> =
    NodeState<S, C, NodeStorage, M, FixedPolicy<<CS as ClockSource>::Clock>, CS, RoundRobin>;

pub type NodeEffects<CS, S = TestScheme, C = TestCommand> =
    Effects<S, C, <CS as ClockSource>::Clock>;

pub fn no_effects<S: Scheme, C: Command, CL: Clock>() -> Effects<S, C, CL> {
    Effects {
        net: Vec::new(),
        timers: Vec::new(),
        sync: Vec::new(),
        committed: Vec::new(),
    }
}

fn merge<S: Scheme, C: Command, CL: Clock>(into: &mut Effects<S, C, CL>, other: Effects<S, C, CL>) {
    into.net.extend(other.net);
    into.timers.extend(other.timers);
    into.sync.extend(other.sync);
    into.committed.extend(other.committed);
}

pub enum Payload<'a, S: Scheme = TestScheme, C: Command = TestCommand> {
    Message {
        from: NodeID,
        msg: &'a ProtocolMessage<S, C>,
    },
    Sync {
        digest: &'a S::Digest,
    },
}

pub struct Packet<'a, S: Scheme = TestScheme, C: Command = TestCommand> {
    pub to: NodeID,
    pub payload: Payload<'a, S, C>,
}

impl<S: Scheme, C: Command> Packet<'_, S, C> {
    pub fn from(&self) -> Option<NodeID> {
        match self.payload {
            Payload::Message { from, .. } => Some(from),
            Payload::Sync { .. } => None,
        }
    }

    pub fn view(&self) -> Option<View> {
        match self.payload {
            Payload::Message { msg, .. } => Some(match msg {
                ProtocolMessage::ProposalMsg(proposal) => proposal.view,
                ProtocolMessage::VoteMsg(vote) => vote.view(),
                ProtocolMessage::WishMsg(wish) => wish.view(),
                ProtocolMessage::StatusMsg { view, .. } => *view,
                ProtocolMessage::TCMsg(tc) => tc.view(),
                ProtocolMessage::QCMsg(qc) => qc.view(),
            }),
            Payload::Sync { .. } => None,
        }
    }
}

pub enum Event {
    Start {
        node_id: NodeID,
    },
    Deliver {
        id: u64,
        packet: NetworkPacket,
    },
    Synced {
        node_id: NodeID,
        blocks: Vec<Vec<u8>>,
    },
    Timer {
        node_id: NodeID,
        timer: TimerEvent,
    },
}

pub struct ProcessEventResult {
    label: Option<String>,
    synced: Option<(usize, usize)>,
}

impl Event {
    fn node_id(&self) -> NodeID {
        match self {
            Self::Start { node_id }
            | Self::Synced { node_id, .. }
            | Self::Timer { node_id, .. } => *node_id,
            Self::Deliver { packet, .. } => packet.to,
        }
    }

    fn action(&self) -> &'static str {
        match self {
            Event::Start { .. } => "start",
            Event::Deliver { .. } => "deliver",
            Event::Synced { .. } => "synced",
            Event::Timer { timer, .. } => match timer {
                TimerEvent::ViewTimeout(_) => "view_timeout",
                TimerEvent::LockTimeout(_) => "lock_timeout",
            },
        }
    }

    fn message_id(&self) -> Option<u64> {
        match self {
            Event::Deliver { id, .. } => Some(*id),
            _ => None,
        }
    }
}

pub trait ManualClock: ClockSource + Clone {
    fn set(&self, now: Self::Clock);
}

pub struct Commit<CL, D = TestDigest> {
    pub at: CL,
    pub height: u64,
    pub hash: D,
}

pub struct GlobalState<
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    nodes: BTreeMap<NodeID, Replica<CS, S, C, M>>,
    timeline: Timeline<CS>,
    timers: BTreeMap<NodeID, TimerQueue<CS::Clock>>,
    committee_size: u32,
    unstarted: BTreeMap<NodeID, Replica<CS, S, C, M>>,
    stable_net_delay: <<CS as ClockSource>::Clock as Clock>::Duration,
    commits: BTreeMap<NodeID, Vec<Commit<CS::Clock, S::Digest>>>,
    view_timeouts: u64,
}

pub struct Context<
    'a,
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    pub state: &'a GlobalState<CS, S, C, M>,
    pub randomness: Randomness,
    pub byzantine: &'a BTreeSet<NodeID>,
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> Context<'_, CS, S, C, M> {
    pub fn honest_nodes(&self) -> impl Iterator<Item = NodeID> + '_ {
        self.state.running().filter(|id| !self.is_byzantine(*id))
    }

    pub fn honest_unstarted(&self) -> impl Iterator<Item = NodeID> + '_ {
        self.state
            .unstarted
            .keys()
            .copied()
            .filter(|id| !self.is_byzantine(*id))
    }

    pub fn is_byzantine(&self, node_id: NodeID) -> bool {
        self.byzantine.contains(&node_id)
    }

    pub fn byzantine_nodes(&self) -> impl Iterator<Item = NodeID> + '_ {
        self.byzantine.iter().copied()
    }

    pub fn honest_commit_logs(
        &self,
    ) -> impl Iterator<Item = (NodeID, &[Commit<CS::Clock, S::Digest>])> {
        self.state
            .commits
            .iter()
            .filter(|(id, _)| !self.is_byzantine(**id))
            .map(|(id, log)| (*id, log.as_slice()))
    }

    pub fn honest_views(&self) -> impl Iterator<Item = (NodeID, View)> {
        self.state
            .nodes
            .iter()
            .filter(|(id, _)| !self.is_byzantine(**id))
            .map(|(id, node)| {
                let view = ReadStorage::<S, C>::get_cur_view(node.storage());
                (*id, view.unwrap())
            })
    }
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> GlobalState<CS, S, C, M> {
    pub fn committee_size(&self) -> u32 {
        self.committee_size
    }

    pub fn clock(&self) -> &CS {
        self.timeline.clock()
    }

    pub fn now(&self) -> CS::Clock {
        self.timeline.now()
    }

    pub fn running(&self) -> impl Iterator<Item = NodeID> + '_ {
        self.nodes.keys().copied()
    }

    pub fn replica(&self, node_id: NodeID) -> Option<&Replica<CS, S, C, M>> {
        self.nodes.get(&node_id)
    }

    pub fn timeline(&self) -> &Timeline<CS> {
        &self.timeline
    }

    pub fn timers(&self, node_id: NodeID) -> Option<&TimerQueue<CS::Clock>> {
        self.timers.get(&node_id)
    }

    pub fn committed_height(&self, node_id: NodeID) -> u64 {
        self.commits
            .get(&node_id)
            .and_then(|log| log.last())
            .map_or(0, |commit| commit.height)
    }

    pub fn view_timeouts(&self) -> u64 {
        self.view_timeouts
    }

    pub fn stable_net_delay(&self) -> Duration<CS> {
        self.stable_net_delay
    }

    pub fn next_time(&self) -> Option<CS::Clock> {
        self.timers
            .values()
            .filter_map(TimerQueue::next_deadline)
            .chain(self.timeline.next_time())
            .min()
    }
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> GlobalState<CS, S, C, M>
where
    CS::Clock: Debug,
{
    fn stores_block(&self, id: NodeID, hash: &S::Digest) -> bool {
        self.nodes.get(&id).is_some_and(|replica| {
            let storage: &dyn ReadStorage<S, C> = replica.storage();
            storage.get_block_by_hash(hash).expect("in-memory storage read failed").is_some()
        })
    }

    fn node_snapshots(&self, known: &[S::Digest]) -> BTreeMap<NodeID, NodeSnapshot<S::Digest>> {
        self.nodes
            .iter()
            .chain(&self.unstarted)
            .map(|(id, replica)| (*id, self.node_snapshot(*id, replica, known)))
            .collect()
    }

    fn node_snapshot(
        &self,
        id: NodeID,
        replica: &Replica<CS, S, C, M>,
        known: &[S::Digest],
    ) -> NodeSnapshot<S::Digest> {
        let storage: &dyn ReadStorage<S, C> = replica.storage();
        let view = storage.get_cur_view().expect("in-memory storage read failed");
        let high_qc = storage.get_high_qc().expect("in-memory storage read failed");
        let lock = storage.get_locked_qc().expect("in-memory storage read failed");
        let timers = self.timers.get(&id);
        NodeSnapshot {
            view,
            leader: storage.get_cur_leader().expect("in-memory storage read failed"),
            proposed: storage.get_proposed_view().expect("in-memory storage read failed") == view,
            high_qc: (high_qc.view(), high_qc.block()),
            lock: (lock.view(), lock.block()),
            voted_view: storage.get_voted_view().expect("in-memory storage read failed"),
            exec_height: storage.get_exec_height().expect("in-memory storage read failed"),
            exec_hash: storage.get_exec_hash().expect("in-memory storage read failed"),
            committed: self.commits.get(&id).map_or_else(Vec::new, |log| {
                log.iter().map(|commit| commit.hash).collect()
            }),
            stored: known
                .iter()
                .copied()
                .filter(|hash| storage.get_block_by_hash(hash).expect("in-memory storage read failed").is_some())
                .collect(),
            view_timers: timers.map_or_else(Vec::new, |timers| {
                timers
                    .view_timers()
                    .iter()
                    .map(|(view, deadline)| format!("v{view}@{deadline:?}"))
                    .collect()
            }),
            lock_timer: timers
                .and_then(TimerQueue::lock_timer)
                .map(|timer| format!("v{}@{:?}", timer.view, timer.deadline)),
        }
    }
}

pub type Duration<CS> = <<CS as ClockSource>::Clock as Clock>::Duration;

pub struct Simulator<
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    state: GlobalState<CS, S, C, M>,
    timeouts: FixedPolicy<CS::Clock>,
    trace: Option<Trace<S::Digest>>,
    pub rng: Randomness,
    next_message_id: u64,
}

impl<CS: ManualClock, S: Scheme, C: Command, M: Mempool<C>> Simulator<CS, S, C, M>
where
    CS::Clock: Debug,
{
    pub fn new(
        clock: CS,
        committee_size: u32,
        nodes: BTreeMap<NodeID, Replica<CS, S, C, M>>,
        starts: BTreeMap<NodeID, CS::Clock>,
        stable_net_delay: Duration<CS>,
        timeouts: FixedPolicy<CS::Clock>,
        rng: Randomness,
        trace: Option<Trace<S::Digest>>,
    ) -> Self {
        let mut timeline = Timeline::new(clock);
        for node_id in nodes.keys().copied() {
            let at = starts.get(&node_id).copied().unwrap_or(timeline.now());
            timeline.add_event(Event::Start { node_id }, at);
        }
        let mut simulator = Self {
            state: GlobalState {
                committee_size,
                nodes: BTreeMap::new(),
                unstarted: nodes,
                timeline,
                timers: BTreeMap::new(),
                stable_net_delay,
                commits: BTreeMap::new(),
                view_timeouts: 0,
            },
            timeouts,
            trace,
            rng,
            next_message_id: 0,
        };
        simulator.record_initial_state();
        simulator
    }

    pub fn context<'a>(&'a self, byzantine: &'a BTreeSet<NodeID>) -> Context<'a, CS, S, C, M> {
        Context {
            state: &self.state,
            randomness: self.rng.clone(),
            byzantine,
        }
    }

    pub fn trace_behaviors<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        adversary: &Adversary<CS, DP, S, C, M>,
    ) {
        if let Some(trace) = &mut self.trace {
            let byzantine = &adversary.byzantine_nodes;
            let behaviors = byzantine
                .iter()
                .map(|id| {
                    let names = adversary
                        .behaviors
                        .get(id)
                        .into_iter()
                        .flatten()
                        .map(|proxy| proxy.name)
                        .collect();
                    (u32::from(*id), names)
                })
                .collect();
            let mutations: BTreeMap<_, Vec<_>> = adversary
                .behaviors
                .iter()
                .filter(|(id, _)| !byzantine.contains(id))
                .map(|(id, handlers)| {
                    (
                        u32::from(*id),
                        handlers.iter().map(|proxy| proxy.name).collect(),
                    )
                })
                .collect();
            let nodes: Vec<_> = byzantine.iter().copied().map(node).collect();
            trace.note(format!("byzantine = [{}]", nodes.join(", ")));
            if !mutations.is_empty() {
                let nodes: Vec<_> = mutations.keys().map(|id| node(NodeID::from(*id))).collect();
                trace.note(format!("mutated = [{}]", nodes.join(", ")));
            }
            trace.viewer.set_behaviors(byzantine, behaviors, mutations);
        }
    }

    fn record_initial_state(&mut self) {
        let Some(trace) = &mut self.trace else {
            return;
        };
        let now = self.state.now();
        trace
            .viewer
            .begin(now, None, "init", "initial state".to_owned());
        let genesis = self.state.unstarted.values().next().and_then(|replica| {
            let storage: &dyn ReadStorage<S, C> = replica.storage();
            let hash = storage.get_exec_hash().expect("in-memory storage read failed");
            storage.get_block_by_hash(&hash).expect("in-memory storage read failed")
        });
        if let Some(genesis) = genesis {
            trace.viewer.block(&genesis, None, None);
        }
        self.record_nodes();
    }

    fn record_nodes(&mut self) {
        if let Some(trace) = &mut self.trace {
            let nodes = self.state.node_snapshots(trace.viewer.known_blocks());
            trace.viewer.finish(nodes);
        }
    }

    pub fn state(&self) -> &GlobalState<CS, S, C, M> {
        &self.state
    }

    pub fn replica_mut(&mut self, node_id: NodeID) -> Option<&mut Replica<CS, S, C, M>> {
        self.state.nodes.get_mut(&node_id)
    }

    pub fn timeline_mut(&mut self) -> &mut Timeline<CS> {
        &mut self.state.timeline
    }

    pub fn timers_mut(&mut self, node_id: NodeID) -> Option<&mut TimerQueue<CS::Clock>> {
        self.state.timers.get_mut(&node_id)
    }

    pub fn advance_to(&mut self, at: CS::Clock) {
        assert!(self.state.next_time().is_none_or(|next| next > at));
        self.state.timeline.advance_to(at);
    }

    pub fn stop_node(&mut self, node_id: NodeID) -> Result<NodeStorage> {
        let replica = self
            .state
            .nodes
            .remove(&node_id)
            .with_context(|| format!("cannot stop {node_id:?}: node is not running"))?;
        let storage = replica.into_storage();
        self.state.timers.remove(&node_id);
        self.state.timeline.cancel_sync(node_id);
        self.record_lifecycle_event(self.state.now(), node_id, "stop", &no_effects());
        self.record_nodes();
        Ok(storage)
    }

    pub fn recover_node_with<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        node_id: NodeID,
        storage: NodeStorage,
        notary: Notary<S>,
        mempool: M,
        genesis: GenesisConfig<S, C>,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<()> {
        let n = self.state.committee_size;
        ensure!(
            u32::from(node_id) < n,
            "{node_id:?} is outside the committee"
        );
        ensure!(
            !self.state.nodes.contains_key(&node_id)
                && !self.state.unstarted.contains_key(&node_id),
            "{node_id:?} is already present in the simulator"
        );
        let (replica, effects) = NodeState::new(
            notary,
            storage,
            mempool,
            node_id,
            self.state.clock().clone(),
            FixedPolicy {
                view_timeout: self.timeouts.view_timeout,
                lock_timeout: self.timeouts.lock_timeout,
            },
            RoundRobin::new(n),
            genesis,
        )?;
        self.state.nodes.insert(node_id, replica);
        self.state.timers.insert(node_id, TimerQueue::new());
        let now = self.state.now();
        self.record_lifecycle_event(now, node_id, "recover", &effects);
        self.execute_effects(now, node_id, effects, adversary)?;
        self.record_nodes();
        Ok(())
    }

    pub fn note(&mut self, note: String) {
        if let Some(trace) = &mut self.trace {
            trace.note(note);
        }
    }

    pub fn mark(&mut self, at: CS::Clock, label: &str) {
        if let Some(trace) = &mut self.trace {
            trace.mark(at, label);
        }
    }
}

impl<CS: ManualClock, S: Scheme, C: Command, M: Mempool<C>> Simulator<CS, S, C, M>
where
    CS::Clock: Debug,
{
    pub fn tick<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<bool> {
        let Some((node_id, now, effects)) = self.advance_next_time(adversary)? else {
            return Ok(false);
        };
        self.execute_effects(now, node_id, effects, adversary)?;
        self.record_nodes();
        Ok(true)
    }

    fn next_event(&mut self) -> Option<Event> {
        let at = self.state.next_time()?;
        self.state.timeline.advance_to(at);
        let timer_nodes: Vec<NodeID> = self
            .state
            .timers
            .iter()
            .filter(|(_, timers)| {
                timers
                    .next_deadline()
                    .is_some_and(|deadline| deadline <= at)
            })
            .map(|(id, _)| *id)
            .collect();

        let pending_timers = timer_nodes.len();
        let pending_events = self.state.timeline.pending(at);
        let candidates = pending_events + pending_timers;
        let pick = if candidates > 1 {
            self.rng.range(0, candidates as u64 - 1) as usize
        } else {
            0
        };

        if pick < pending_events {
            self.state.timeline.take(at, pick)
        } else {
            let node_id = timer_nodes[pick - pending_events];
            let timer = self
                .state
                .timers
                .get_mut(&node_id)
                .and_then(|timers| timers.pop_due(at))
                .expect("a timer is due at the earliest deadline");
            Some(Event::Timer { node_id, timer })
        }
    }

    pub fn process_event(&mut self, event: Event) -> Result<ProcessEventResult> {
        let traced = self.trace.is_some();
        let mut synced = None;
        let (node_id, inputs, label) = match event {
            Event::Start { node_id } => {
                if let Some(replica) = self.state.unstarted.remove(&node_id) {
                    self.state.nodes.insert(node_id, replica);
                    self.state.timers.insert(node_id, TimerQueue::new());
                }
                (node_id, Vec::new(), traced.then(|| "start".to_owned()))
            }
            Event::Deliver {
                packet: NetworkPacket { from, to, bytes },
                ..
            } => {
                let msg = ProtocolMessage::<S, C>::decode_all(&mut &bytes[..])
                    .map_err(|err| anyhow!("undecodable message from {from:?}: {err:?}"))?;
                let label =
                    traced.then(|| format!("received {} from {}", describe(&msg), node(from)));
                (to, vec![msg.into_input(from)], label)
            }
            Event::Synced { node_id, blocks } => {
                let label = traced.then(|| format!("synced {} blocks", blocks.len()));
                let mut inputs = Vec::with_capacity(blocks.len());
                let mut redundant = 0;
                for bytes in blocks {
                    let block = Block::<S, C>::decode_all(&mut &bytes[..])
                        .map_err(|err| anyhow!("undecodable block: {err:?}"))?;
                    redundant +=
                        usize::from(traced && self.state.stores_block(node_id, &block.hash));
                    inputs.push(DriverInput::BlockSynced(block));
                }
                synced = Some((inputs.len(), redundant));
                (node_id, inputs, label)
            }
            Event::Timer { node_id, timer } => {
                let label = traced.then(|| format!("**{timer:?}**"));
                let input = match timer {
                    TimerEvent::ViewTimeout(view) => {
                        self.state.view_timeouts += 1;
                        DriverInput::ViewTimerFired(view)
                    }
                    TimerEvent::LockTimeout(view) => DriverInput::LockTimerFired(view),
                };
                (node_id, vec![input], label)
            }
        };

        if let Some(replica) = self.state.nodes.get_mut(&node_id) {
            for input in inputs {
                replica.add_input_to_queue(input);
            }
        }
        Ok(ProcessEventResult { label, synced })
    }

    fn advance_next_time<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<Option<(NodeID, CS::Clock, Effects<S, C, CS::Clock>)>> {
        let Some(event) = self.next_event() else {
            return Ok(None);
        };
        let now = self.state.timeline.now();

        let traced = self.trace.is_some();
        let node_id = event.node_id();
        let action = event.action();
        let message_id = event.message_id();
        let result = self.process_event(event)?;

        let mut executed_behaviors = Vec::new();
        let handlers = adversary.behaviors.get_mut(&node_id);
        let mut proxy = handlers
            .filter(|proxies| !proxies.is_empty())
            .map(|proxies| {
                chained_proxy(proxies.iter_mut().collect(), |name| {
                    if traced && !executed_behaviors.contains(&name) {
                        executed_behaviors.push(name);
                    }
                })
            })
            .and_then(|mut proxy| {
                let context = self.context(&adversary.byzantine_nodes);
                (proxy.activate_when)(&context).then_some(proxy)
            });
        let effects = match proxy.as_mut() {
            Some(proxy) => self.apply_behavior(node_id, proxy)?,
            None => match self.state.nodes.get_mut(&node_id) {
                Some(replica) => replica.apply()?,
                None => no_effects(),
            },
        };
        drop(proxy);
        self.record_event(
            now,
            node_id,
            action,
            message_id,
            result,
            executed_behaviors,
            &effects,
        );
        Ok(Some((node_id, now, effects)))
    }

    fn record_event(
        &mut self,
        now: CS::Clock,
        node_id: NodeID,
        action: &'static str,
        message_id: Option<u64>,
        result: ProcessEventResult,
        executed_behaviors: Vec<&'static str>,
        effects: &NodeEffects<CS, S, C>,
    ) {
        let Some(label) = result.label else {
            return;
        };
        let label = if self.state.nodes.contains_key(&node_id) {
            label
        } else if self.state.unstarted.contains_key(&node_id) {
            format!("{label} [not started]")
        } else {
            format!("{label} [crashed]")
        };
        let snapshot = self.snapshot(node_id);
        if let Some(trace) = &mut self.trace {
            let trace_label = if executed_behaviors.is_empty() {
                label.clone()
            } else {
                format!("{label} [handlers: {}]", executed_behaviors.join(", "))
            };
            trace.step(now, node_id, &trace_label, effects, snapshot);
            trace.viewer.begin(now, Some(node_id), action, label);
            trace.viewer.record_behaviors(executed_behaviors);
            if let Some(id) = message_id {
                trace.viewer.received(id);
            }
            if !effects.sync.is_empty() {
                trace.viewer.tag("sync");
            }
            if let Some((blocks, redundant)) = result.synced {
                trace.viewer.synced(blocks, redundant);
            }
        }
    }

    fn record_lifecycle_event(
        &mut self,
        now: CS::Clock,
        node_id: NodeID,
        action: &'static str,
        effects: &NodeEffects<CS, S, C>,
    ) {
        if self.trace.is_none() {
            return;
        }
        let snapshot = self.snapshot(node_id);
        if let Some(trace) = &mut self.trace {
            trace.step(now, node_id, action, effects, snapshot);
            trace
                .viewer
                .begin(now, Some(node_id), action, action.to_owned());
        }
    }

    fn record_sent(
        &mut self,
        id: u64,
        from: NodeID,
        to: NodeID,
        msg: &ProtocolMessage<S, C>,
    ) {
        if let Some(trace) = &mut self.trace {
            trace.viewer.sent(id, from, to, msg);
        }
    }

    fn snapshot(&self, node_id: NodeID) -> Option<Snapshot> {
        let storage: &dyn ReadStorage<S, C> = self.state.nodes.get(&node_id)?.storage();
        let high_qc = storage
            .get_high_qc()
            .expect("in-memory storage read failed");
        let view = storage
            .get_cur_view()
            .expect("in-memory storage read failed");
        Some(Snapshot {
            view,
            high_qc: high_qc.view(),
            locked: storage.get_locked_qc().expect("in-memory storage read failed").view(),
            exec: storage.get_exec_height().expect("in-memory storage read failed"),
            proposed: storage.get_proposed_view().expect("in-memory storage read failed") == view,
            missing_high_qc_block: storage
                .get_block_by_hash(&high_qc.block())
                .expect("in-memory storage read failed")
                .is_none(),
        })
    }

    fn apply_behavior(
        &mut self,
        node_id: NodeID,
        proxy: &mut ByzantineProxy<'_, CS, S, C, M>,
    ) -> Result<NodeEffects<CS, S, C>> {
        let Some(mut replica) = self.state.nodes.remove(&node_id) else {
            return Ok(no_effects());
        };
        let effects = Self::run_behavior(node_id, &mut replica, &self.state, &self.rng, proxy);
        self.state.nodes.insert(node_id, replica);
        effects
    }

    fn run_behavior(
        node_id: NodeID,
        replica: &mut Replica<CS, S, C, M>,
        state: &GlobalState<CS, S, C, M>,
        randomness: &Randomness,
        proxy: &mut ByzantineProxy<'_, CS, S, C, M>,
    ) -> Result<NodeEffects<CS, S, C>> {
        let mut effects = no_effects();
        while let Some(input) = replica.pop_input() {
            let mut context = ByzantineContext::new(node_id, replica, state, randomness.clone());
            let result = (proxy.behavior)(&mut context, input)?;
            merge(&mut effects, result);
        }
        Ok(effects)
    }

    pub fn execute_effects<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        now: CS::Clock,
        node_id: NodeID,
        effects: Effects<S, C, CS::Clock>,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<()> {
        if !self.state.nodes.contains_key(&node_id) {
            return Ok(());
        }
        for envelope in effects.net {
            let bytes = Bytes::from(envelope.msg.encode());
            let recipients: Vec<NodeID> = match envelope.to {
                Recipient::All => {
                    let mut all: Vec<NodeID> = self
                        .state
                        .nodes
                        .keys()
                        .chain(self.state.unstarted.keys())
                        .copied()
                        .collect();
                    all.sort();
                    all
                }
                Recipient::Node(to) => vec![to],
            };

            for to in recipients {
                let at = if to == node_id {
                    now
                } else {
                    let packet = Packet {
                        to,
                        payload: Payload::Message {
                            from: node_id,
                            msg: &envelope.msg,
                        },
                    };
                    self.route(&mut adversary.delivery, now, &packet)
                };
                let id = self.next_message_id;
                self.next_message_id += 1;
                self.record_sent(id, node_id, to, &envelope.msg);
                let event = Event::Deliver {
                    id,
                    packet: NetworkPacket {
                        from: node_id,
                        to,
                        bytes: bytes.clone(),
                    },
                };
                self.state.timeline.add_event(event, at);
            }
        }

        let timers = self.state.timers.entry(node_id).or_default();
        for command in effects.timers {
            match command {
                TimerCommand::SetEpochTimers(epoch) => timers.set_epoch_timers(epoch),
                TimerCommand::SetLockTimer(timeout) => timers.set_lock_timer(timeout),
                TimerCommand::ClearLockTimer(view) => timers.stop_lock_timer(view),
                TimerCommand::ClearViewTimersBelow(view) => timers.stop_view_timers_below(view),
            }
        }

        for digest in effects.sync {
            let blocks = self.missing_branch(node_id, digest);
            if blocks.is_empty() {
                continue;
            }
            let packet = Packet {
                to: node_id,
                payload: Payload::Sync { digest: &digest },
            };
            let at = self.route(&mut adversary.delivery, now, &packet);
            self.state
                .timeline
                .add_event(Event::Synced { node_id, blocks }, at);
        }

        if !effects.committed.is_empty() {
            let log = self.state.commits.entry(node_id).or_default();
            for block in effects.committed {
                if log
                    .last()
                    .is_some_and(|commit| commit.height >= block.height)
                {
                    let previous = log
                        .iter()
                        .find(|commit| commit.height == block.height)
                        .context("replayed commit is missing from the commit log")?;
                    ensure!(
                        previous.hash == block.hash,
                        "{node_id:?} replayed a conflicting commit at height {}",
                        block.height
                    );
                    continue;
                }
                log.push(Commit {
                    at: now,
                    height: block.height,
                    hash: block.hash,
                });
            }
        }
        Ok(())
    }

    fn route<DP: DeliveryPolicy<CS, S, C, M>>(
        &self,
        policy: &mut DP,
        now: CS::Clock,
        packet: &Packet<S, C>,
    ) -> CS::Clock {
        let context = DeliveryContext {
            now,
            state: &self.state,
        };
        let delay = policy.route(&context, packet);
        now.add(delay)
    }

    pub fn missing_branch(&self, node_id: NodeID, digest: S::Digest) -> Vec<Vec<u8>> {
        let lookup = |id: &NodeID, hash: &S::Digest| {
            ReadStorage::<S, C>::get_block_by_hash(self.state.nodes[id].storage(), hash)
                .expect("in-memory storage read failed")
        };
        let mut branch = Vec::new();
        let mut cursor = digest;
        while lookup(&node_id, &cursor).is_none() {
            let Some(block) = self.state.nodes.keys().find_map(|id| lookup(id, &cursor)) else {
                break;
            };
            cursor = block.parent;
            branch.push(block.encode());
        }
        branch.reverse();
        branch
    }
}

impl<CS: ManualClock> Simulator<CS>
where
    CS::Clock: Debug,
{
    pub fn recover_node<DP: DeliveryPolicy<CS>>(
        &mut self,
        node_id: NodeID,
        storage: NodeStorage,
        adversary: &mut Adversary<CS, DP>,
    ) -> Result<()> {
        let n = self.state.committee_size;
        let view = ReadStorage::<TestScheme, TestCommand>::get_cur_view(&storage)?;
        self.recover_node_with(
            node_id,
            storage,
            Notary::new(Arc::new(TestScheme {
                n,
                id: Some(node_id),
            })),
            TestMempool::new(u64::from(u32::from(node_id)) * COMMAND_SPACE + view + 1),
            genesis_config(TestScheme { n, id: None }),
            adversary,
        )
    }
}
