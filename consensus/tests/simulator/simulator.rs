use crate::adversary::{Adversary, ByzantineContext, ByzantineProxy, chained_proxy};
use crate::delivery::{DeliveryContext, DeliveryDecision, DeliveryPolicy};
use crate::rng::Randomness;
use crate::timeline::Timeline;
use crate::trace::{Snapshot, Trace, describe, node, replica};
use crate::types::{
    Commit, Context, Duration, Event, GlobalState, ManualClock, NetworkPacket, NodeEffects,
    NodeStorage, Packet, Payload, ProcessEventResult, Replica, ReplicaID, ScheduledRecovery,
    merge_effects, no_effects,
};
use anyhow::{Context as _, Result, anyhow, ensure};
use bytes::Bytes;
use codec::{DecodeAll, Encode};
use hotstuff_consensus::executor::Effects;
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestScheme};
use hotstuff_consensus::protocol::sm::StateMachineInput;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::timer::queue::TimerQueue;
use hotstuff_consensus::timer::service::{TimerCommand, TimerEvent};
use hotstuff_consensus::types::block::{Block, Command};
use hotstuff_consensus::types::clock::{Clock, ClockSource};
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_consensus::types::message::{Message as ProtocolMessage, Recipient};
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

pub struct Simulator<
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    state: GlobalState<CS, S, C, M>,
    trace: Option<Trace<S::Digest>>,
    pub rng: Randomness,
    next_message_id: u64,
    stopped: BTreeMap<ReplicaID, NodeStorage>,
    recoveries: BTreeMap<(ReplicaID, CS::Clock), ScheduledRecovery<CS, S, C, M>>,
}

impl<CS: ManualClock, S: Scheme, C: Command, M: Mempool<C>> Simulator<CS, S, C, M>
where
    CS::Clock: Debug,
{
    pub fn new(
        clock: CS,
        committee_size: u32,
        nodes: BTreeMap<ReplicaID, Replica<CS, S, C, M>>,
        starts: BTreeMap<ReplicaID, CS::Clock>,
        stable_net_delay: Duration<CS>,
        rng: Randomness,
        trace: Option<Trace<S::Digest>>,
    ) -> Self {
        let mut timeline = Timeline::new(clock);
        for replica_id in nodes.keys().copied() {
            let at = starts.get(&replica_id).copied().unwrap_or(timeline.now());
            timeline.add_event(Event::Start { replica_id }, at);
        }
        let mut simulator = Self {
            state: GlobalState {
                committee_size,
                replica_ids: (0..committee_size)
                    .map(|id| ReplicaID::from(NodeID(id)))
                    .chain(nodes.keys().copied())
                    .chain(starts.keys().copied())
                    .collect(),
                nodes: BTreeMap::new(),
                unstarted: nodes,
                timeline,
                timers: BTreeMap::new(),
                stable_net_delay,
                commits: BTreeMap::new(),
                view_timeouts: 0,
            },
            trace,
            rng,
            next_message_id: 0,
            stopped: BTreeMap::new(),
            recoveries: BTreeMap::new(),
        };
        if let Some(trace) = &mut simulator.trace {
            trace.register_replicas(simulator.state.replica_ids());
        }
        simulator.record_initial_state();
        simulator
    }

    /// Advances virtual time to the next event, processes it, and executes the resulting effects.
    /// Records replica states when tracing is enabled. Returns `false` if no event remains.
    pub fn tick<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<bool> {
        let Some((replica_id, now, effects)) = self.advance_next_time(adversary)? else {
            return Ok(false);
        };
        self.execute_effects(now, replica_id, effects, adversary)?;
        self.record_nodes();
        Ok(true)
    }

    fn next_event(&mut self) -> Option<Event> {
        let at = self.state.next_time()?;
        self.state.timeline.advance_to(at);
        let timer_nodes: Vec<ReplicaID> = self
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
            let replica_id = timer_nodes[pick - pending_events];
            let timer = self
                .state
                .timers
                .get_mut(&replica_id)
                .and_then(|timers| timers.pop_due(at))
                .expect("a timer is due at the earliest deadline");
            Some(Event::Timer { replica_id, timer })
        }
    }

    pub fn process_event(&mut self, event: Event) -> Result<ProcessEventResult<CS, S, C>> {
        let traced = self.trace.is_some();
        let mut synced = None;
        let mut effects = no_effects();
        let (replica_id, inputs, label) = match event {
            Event::Start { replica_id } => {
                if let Some(replica) = self.state.unstarted.remove(&replica_id) {
                    self.state.nodes.insert(replica_id, replica);
                    self.state.timers.insert(replica_id, TimerQueue::new());
                }
                (replica_id, Vec::new(), traced.then(|| "start".to_owned()))
            }
            Event::Stop { replica_id } => {
                ensure!(
                    !self.stopped.contains_key(&replica_id),
                    "{replica_id:?} is already stopped"
                );
                let storage = self.remove_replica(replica_id)?;
                self.stopped.insert(replica_id, storage);
                (replica_id, Vec::new(), traced.then(|| "stop".to_owned()))
            }
            Event::Recover { replica_id } => {
                let recovery = self
                    .recoveries
                    .remove(&(replica_id, self.state.now()))
                    .with_context(|| format!("missing recovery factory for {replica_id:?}"))?;
                let storage = self
                    .stopped
                    .remove(&replica_id)
                    .with_context(|| format!("missing stopped storage for {replica_id:?}"))?;
                effects = self.restore_replica(replica_id, storage, recovery.factory)?;
                (replica_id, Vec::new(), traced.then(|| "recover".to_owned()))
            }
            Event::Deliver {
                packet: NetworkPacket { from, to, bytes },
                ..
            } => {
                let msg = ProtocolMessage::<S, C>::decode_all(&mut &bytes[..])
                    .map_err(|err| anyhow!("undecodable message from {from:?}: {err:?}"))?;
                let label =
                    traced.then(|| format!("received {} from {}", describe(&msg), replica(from)));
                (to, vec![msg.into_input(from.node_id)], label)
            }
            Event::Synced { replica_id, blocks } => {
                let label = traced.then(|| format!("synced {} blocks", blocks.len()));
                let mut inputs = Vec::with_capacity(blocks.len());
                let mut redundant = 0;
                for bytes in blocks {
                    let block = Block::<S, C>::decode_all(&mut &bytes[..])
                        .map_err(|err| anyhow!("undecodable block: {err:?}"))?;
                    redundant +=
                        usize::from(traced && self.state.stores_block(replica_id, &block.hash));
                    inputs.push(StateMachineInput::BlockSynced(block));
                }
                synced = Some((inputs.len(), redundant));
                (replica_id, inputs, label)
            }
            Event::Timer { replica_id, timer } => {
                let label = traced.then(|| format!("**{timer:?}**"));
                let input = match timer {
                    TimerEvent::ViewTimeout(view) => {
                        self.state.view_timeouts += 1;
                        StateMachineInput::ViewTimerFired(view)
                    }
                    TimerEvent::LockTimeout(view) => StateMachineInput::LockTimerFired(view),
                };
                (replica_id, vec![input], label)
            }
        };

        if let Some(replica) = self.state.nodes.get_mut(&replica_id) {
            for input in inputs {
                replica.add_input_to_queue(input);
            }
        }
        Ok(ProcessEventResult {
            label,
            synced,
            effects,
        })
    }

    /// Takes the next event, advances virtual time to its scheduled time, and executes it.
    /// Returns the replica ID, event time, and resulting effects, or `None` if no event remains.
    fn advance_next_time<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<Option<(ReplicaID, CS::Clock, Effects<S, C, CS::Clock>)>> {
        let Some(event) = self.next_event() else {
            return Ok(None);
        };
        let now = self.state.timeline.now();

        let replica_id = event.replica_id();
        let action = event.action();
        let message_id = event.message_id();
        let mut result = self.process_event(event)?;

        let (effects, executed_behaviors) = self.apply_inputs(replica_id, adversary)?;
        merge_effects(&mut result.effects, effects);
        self.record_event(
            now,
            replica_id,
            action,
            message_id,
            &result,
            executed_behaviors,
        );
        Ok(Some((replica_id, now, result.effects)))
    }

    fn apply_inputs<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        replica_id: ReplicaID,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<(NodeEffects<CS, S, C>, Vec<&'static str>)> {
        let traced = self.trace.is_some();
        let mut executed_behaviors = Vec::new();
        let handlers = adversary.behaviors.get_mut(&replica_id);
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
            Some(proxy) => self.apply_behavior(replica_id, proxy)?,
            None => match self.state.nodes.get_mut(&replica_id) {
                Some(replica) => replica.apply()?,
                None => no_effects(),
            },
        };
        drop(proxy);
        Ok((effects, executed_behaviors))
    }

    fn apply_behavior(
        &mut self,
        replica_id: ReplicaID,
        proxy: &mut ByzantineProxy<'_, CS, S, C, M>,
    ) -> Result<NodeEffects<CS, S, C>> {
        let Some(mut replica) = self.state.nodes.remove(&replica_id) else {
            return Ok(no_effects());
        };
        let effects = Self::run_behavior(replica_id, &mut replica, &self.state, &self.rng, proxy);
        self.state.nodes.insert(replica_id, replica);
        effects
    }

    fn run_behavior(
        replica_id: ReplicaID,
        replica: &mut Replica<CS, S, C, M>,
        state: &GlobalState<CS, S, C, M>,
        randomness: &Randomness,
        proxy: &mut ByzantineProxy<'_, CS, S, C, M>,
    ) -> Result<NodeEffects<CS, S, C>> {
        let mut effects = no_effects();
        while let Some(input) = replica.pop_input() {
            let mut context = ByzantineContext::new(replica_id, replica, state, randomness.clone());
            let result = (proxy.behavior)(&mut context, input)?;
            merge_effects(&mut effects, result);
        }
        Ok(effects)
    }

    pub fn execute_effects<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        now: CS::Clock,
        replica_id: ReplicaID,
        effects: Effects<S, C, CS::Clock>,
        adversary: &mut Adversary<CS, DP, S, C, M>,
    ) -> Result<()> {
        if !self.state.nodes.contains_key(&replica_id) {
            return Ok(());
        }
        for envelope in effects.net {
            let bytes = Bytes::from(envelope.msg.encode());
            let recipients: Vec<ReplicaID> = match envelope.to {
                Recipient::All => {
                    let mut all: Vec<ReplicaID> = self
                        .state
                        .nodes
                        .keys()
                        .chain(self.state.unstarted.keys())
                        .copied()
                        .collect();
                    all.sort();
                    all
                }
                Recipient::Node(to) => self
                    .state
                    .replica_ids()
                    .filter(|id| id.node_id == to)
                    .collect(),
            };

            for to in recipients {
                let at = if to == replica_id {
                    Some(now)
                } else {
                    let packet = Packet {
                        to,
                        payload: Payload::Message {
                            from: replica_id,
                            msg: &envelope.msg,
                        },
                    };
                    self.route(&mut adversary.delivery, now, &packet)
                };
                let id = self.next_message_id;
                self.next_message_id += 1;
                self.record_sent(id, replica_id, to, &envelope.msg);
                let Some(at) = at else {
                    self.record_dropped(id, now, replica_id, to, &envelope.msg);
                    continue;
                };
                let event = Event::Deliver {
                    id,
                    packet: NetworkPacket {
                        from: replica_id,
                        to,
                        bytes: bytes.clone(),
                    },
                };
                self.state.timeline.add_event(event, at);
            }
        }

        let timers = self.state.timers.entry(replica_id).or_default();
        for command in effects.timers {
            match command {
                TimerCommand::SetEpochTimers(epoch) => timers.set_epoch_timers(epoch),
                TimerCommand::SetLockTimer(timeout) => timers.set_lock_timer(timeout),
                TimerCommand::ClearLockTimer(view) => timers.stop_lock_timer(view),
                TimerCommand::ClearViewTimersBelow(view) => timers.stop_view_timers_below(view),
            }
        }

        for digest in effects.sync {
            let blocks = self.missing_branch(replica_id, digest);
            if blocks.is_empty() {
                continue;
            }
            let packet = Packet {
                to: replica_id,
                payload: Payload::Sync { digest: &digest },
            };
            let Some(at) = self.route(&mut adversary.delivery, now, &packet) else {
                continue;
            };
            self.state
                .timeline
                .add_event(Event::Synced { replica_id, blocks }, at);
        }

        if !effects.committed.is_empty() {
            let log = self.state.commits.entry(replica_id).or_default();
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
                        "{replica_id:?} replayed a conflicting commit at height {}",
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
    ) -> Option<CS::Clock> {
        let context = DeliveryContext {
            now,
            state: &self.state,
        };
        match policy.route(&context, packet) {
            DeliveryDecision::Delay(delay) => Some(now.add(delay)),
            DeliveryDecision::Drop => None,
        }
    }

    pub fn missing_branch(&self, replica_id: ReplicaID, digest: S::Digest) -> Vec<Vec<u8>> {
        let lookup = |id: &ReplicaID, hash: &S::Digest| {
            ReadStorage::<S, C>::get_block_by_hash(self.state.nodes[id].storage(), hash)
                .expect("in-memory storage read failed")
        };
        let mut branch = Vec::new();
        let mut cursor = digest;
        while lookup(&replica_id, &cursor).is_none() {
            let Some(block) = self.state.nodes.keys().find_map(|id| lookup(id, &cursor)) else {
                break;
            };
            cursor = block.parent;
            branch.push(block.encode());
        }
        branch.reverse();
        branch
    }

    pub fn context<'a>(&'a self, byzantine: &'a BTreeSet<NodeID>) -> Context<'a, CS, S, C, M> {
        Context {
            state: &self.state,
            randomness: self.rng.clone(),
            byzantine,
        }
    }

    pub fn state(&self) -> &GlobalState<CS, S, C, M> {
        &self.state
    }

    pub fn replica_mut(&mut self, replica_id: ReplicaID) -> Option<&mut Replica<CS, S, C, M>> {
        self.state.nodes.get_mut(&replica_id)
    }

    pub fn timeline_mut(&mut self) -> &mut Timeline<CS> {
        &mut self.state.timeline
    }

    pub fn timers_mut(&mut self, replica_id: ReplicaID) -> Option<&mut TimerQueue<CS::Clock>> {
        self.state.timers.get_mut(&replica_id)
    }

    pub fn advance_to(&mut self, at: CS::Clock) {
        assert!(self.state.next_time().is_none_or(|next| next > at));
        self.state.timeline.advance_to(at);
    }

    pub fn schedule_restart(
        &mut self,
        replica_id: ReplicaID,
        stop_at: CS::Clock,
        recover_at: CS::Clock,
        factory: impl FnOnce(NodeStorage, CS) -> Result<(Replica<CS, S, C, M>, NodeEffects<CS, S, C>)>
        + 'static,
    ) -> Result<()> {
        ensure!(
            stop_at >= self.state.now(),
            "cannot schedule a stop in the past"
        );
        ensure!(stop_at < recover_at, "recovery must follow the stop");
        ensure!(
            self.state.nodes.contains_key(&replica_id)
                || self.state.unstarted.contains_key(&replica_id)
                || self.stopped.contains_key(&replica_id),
            "{replica_id:?} is not present in the simulator"
        );
        if let Some(start_at) = self.state.timeline.start_time(replica_id) {
            ensure!(
                stop_at > start_at,
                "{replica_id:?} must start before stopping"
            );
        }
        for (&(id, end), recovery) in &self.recoveries {
            ensure!(
                id != replica_id || recover_at < recovery.stop_at || end < stop_at,
                "restart intervals overlap for {replica_id:?}"
            );
        }
        self.recoveries.insert(
            (replica_id, recover_at),
            ScheduledRecovery {
                stop_at,
                factory: Box::new(factory),
            },
        );
        self.state
            .timeline
            .add_event(Event::Stop { replica_id }, stop_at);
        self.state
            .timeline
            .add_event(Event::Recover { replica_id }, recover_at);
        Ok(())
    }

    fn remove_replica(&mut self, replica_id: ReplicaID) -> Result<NodeStorage> {
        let replica = self
            .state
            .nodes
            .remove(&replica_id)
            .with_context(|| format!("cannot stop {replica_id:?}: node is not running"))?;
        let storage = replica.into_storage();
        self.state.timers.remove(&replica_id);
        self.state.timeline.cancel_sync(replica_id);
        Ok(storage)
    }

    fn restore_replica(
        &mut self,
        replica_id: ReplicaID,
        storage: NodeStorage,
        factory: impl FnOnce(NodeStorage, CS) -> Result<(Replica<CS, S, C, M>, NodeEffects<CS, S, C>)>,
    ) -> Result<NodeEffects<CS, S, C>> {
        ensure!(
            u32::from(replica_id.node_id) < self.state.committee_size,
            "{replica_id:?} is outside the committee"
        );
        ensure!(
            !self.state.nodes.contains_key(&replica_id)
                && !self.state.unstarted.contains_key(&replica_id)
                && !self.stopped.contains_key(&replica_id),
            "{replica_id:?} is already present in the simulator"
        );
        let (replica, effects) = factory(storage, self.state.clock().clone())
            .with_context(|| format!("failed to recover {replica_id:?}"))?;
        self.state.replica_ids.insert(replica_id);
        self.state.nodes.insert(replica_id, replica);
        self.state.timers.insert(replica_id, TimerQueue::new());
        Ok(effects)
    }
}

impl<CS: ManualClock, S: Scheme, C: Command, M: Mempool<C>> Simulator<CS, S, C, M>
where
    CS::Clock: Debug,
{
    pub fn trace_behaviors<DP: DeliveryPolicy<CS, S, C, M>>(
        &mut self,
        adversary: &Adversary<CS, DP, S, C, M>,
    ) {
        if let Some(trace) = &mut self.trace {
            let byzantine = &adversary.byzantine_nodes;
            let behaviors = self
                .state
                .replica_ids()
                .filter(|id| byzantine.contains(&id.node_id))
                .map(|id| {
                    let names = adversary
                        .behaviors
                        .get(&id)
                        .into_iter()
                        .flatten()
                        .map(|proxy| proxy.name)
                        .collect();
                    (id, names)
                })
                .collect();
            let mutations: BTreeMap<_, Vec<_>> = adversary
                .behaviors
                .iter()
                .filter(|(id, _)| !byzantine.contains(&id.node_id))
                .map(|(id, handlers)| (*id, handlers.iter().map(|proxy| proxy.name).collect()))
                .collect();
            let nodes: Vec<_> = byzantine.iter().copied().map(node).collect();
            trace.note(format!("byzantine = [{}]", nodes.join(", ")));
            if !mutations.is_empty() {
                let nodes: Vec<_> = mutations.keys().copied().map(replica).collect();
                trace.note(format!("mutated = [{}]", nodes.join(", ")));
            }
            trace.viewer.set_behaviors(byzantine, behaviors, mutations);
        }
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
            let hash = storage
                .get_exec_hash()
                .expect("in-memory storage read failed");
            storage
                .get_block_by_hash(&hash)
                .expect("in-memory storage read failed")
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

    fn record_event(
        &mut self,
        now: CS::Clock,
        replica_id: ReplicaID,
        action: &'static str,
        message_id: Option<u64>,
        result: &ProcessEventResult<CS, S, C>,
        executed_behaviors: Vec<&'static str>,
    ) {
        let Some(label) = &result.label else {
            return;
        };
        let label = if action == "stop" || self.state.nodes.contains_key(&replica_id) {
            label.clone()
        } else if self.state.unstarted.contains_key(&replica_id) {
            format!("{label} [not started]")
        } else {
            format!("{label} [crashed]")
        };
        let snapshot = self.snapshot(replica_id);
        if let Some(trace) = &mut self.trace {
            let trace_label = if executed_behaviors.is_empty() {
                label.clone()
            } else {
                format!("{label} [handlers: {}]", executed_behaviors.join(", "))
            };
            trace.step(now, replica_id, &trace_label, &result.effects, snapshot);
            trace.viewer.begin(now, Some(replica_id), action, label);
            trace.viewer.record_behaviors(executed_behaviors);
            if let Some(id) = message_id {
                trace.viewer.received(id);
            }
            if !result.effects.sync.is_empty() {
                trace.viewer.tag("sync");
            }
            if let Some((blocks, redundant)) = result.synced {
                trace.viewer.synced(blocks, redundant);
            }
        }
    }

    fn record_sent(
        &mut self,
        id: u64,
        from: ReplicaID,
        to: ReplicaID,
        msg: &ProtocolMessage<S, C>,
    ) {
        if let Some(trace) = &mut self.trace {
            trace.viewer.sent(id, from, to, msg);
        }
    }

    fn record_dropped(
        &mut self,
        id: u64,
        now: CS::Clock,
        from: ReplicaID,
        to: ReplicaID,
        msg: &ProtocolMessage<S, C>,
    ) {
        if let Some(trace) = &mut self.trace {
            trace.dropped(id, now, from, to, msg);
        }
    }

    fn snapshot(&self, replica_id: ReplicaID) -> Option<Snapshot> {
        let storage: &dyn ReadStorage<S, C> = self.state.nodes.get(&replica_id)?.storage();
        let high_qc = storage
            .get_high_qc()
            .expect("in-memory storage read failed");
        let view = storage
            .get_cur_view()
            .expect("in-memory storage read failed");
        Some(Snapshot {
            view,
            high_qc: high_qc.view(),
            locked: storage
                .get_locked_qc()
                .expect("in-memory storage read failed")
                .view(),
            exec: storage
                .get_exec_height()
                .expect("in-memory storage read failed"),
            proposed: storage
                .get_proposed_view()
                .expect("in-memory storage read failed")
                == view,
            missing_high_qc_block: storage
                .get_block_by_hash(&high_qc.block())
                .expect("in-memory storage read failed")
                .is_none(),
        })
    }
}
