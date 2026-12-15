use crate::adversary::Adversary;
use crate::delivery::fixed;
use crate::dsl::{Setup, VirtualClock};
use crate::projection::{SpecPacket, project_spec_packet};
use crate::simulator::Simulator;
use crate::types::{GlobalState, ReplicaID, no_effects};
use anyhow::{Context, anyhow, bail, ensure};
use codec::DecodeAll;
use hotstuff_consensus::mocks::genesis::genesis_config;
use hotstuff_consensus::mocks::kv::MemoryKV;
use hotstuff_consensus::mocks::mempool::IncrementalMempool;
use hotstuff_consensus::mocks::scheme::{IncrementalScheme, TestCommand, TestDigest, digest};
use hotstuff_consensus::protocol::sm::StateMachineInput;
use hotstuff_consensus::executor::Executor;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::storage::kv_storage::KVStorage;
use hotstuff_consensus::timer::service::TimerEvent;
use hotstuff_consensus::types::block::Block;
use hotstuff_consensus::types::crypto::Notary;
use hotstuff_consensus::types::genesis::genesis_block;
use hotstuff_consensus::types::message::{Envelope, Message, Recipient};
use hotstuff_types::node::NodeID;
use quint_connect::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub struct Adapter {
    committee_size: u32,
    faulty: Vec<NodeID>,
    sim: Option<Simulator<VirtualClock, IncrementalScheme, TestCommand, IncrementalMempool>>,
    pub scheme: IncrementalScheme,
    pub mempool: IncrementalMempool,
    genesis: Option<Block<IncrementalScheme, TestCommand>>,
    inbox_nodes: BTreeSet<NodeID>,
    sync_requests: BTreeMap<NodeID, Vec<TestDigest>>,
}

impl Adapter {
    pub fn new(committee_size: u32, faulty: Vec<NodeID>) -> Self {
        Self {
            committee_size,
            faulty,
            sim: None,
            sync_requests: BTreeMap::new(),
            scheme: IncrementalScheme::shared(committee_size),
            mempool: IncrementalMempool::shared(1),
            genesis: None,
            inbox_nodes: BTreeSet::new(),
        }
    }

    pub fn state(
        &self,
    ) -> &GlobalState<VirtualClock, IncrementalScheme, TestCommand, IncrementalMempool> {
        self.sim().state()
    }

    fn sim(&self) -> &Simulator<VirtualClock, IncrementalScheme, TestCommand, IncrementalMempool> {
        self.sim.as_ref().expect("simulator is not initialized")
    }

    fn sim_mut(
        &mut self,
    ) -> &mut Simulator<VirtualClock, IncrementalScheme, TestCommand, IncrementalMempool> {
        self.sim.as_mut().expect("simulator is not initialized")
    }

    pub fn known_blocks(&self) -> Vec<Block<IncrementalScheme, TestCommand>> {
        let mut blocks = self.scheme.blocks();
        blocks.extend(self.genesis.iter().cloned());
        blocks
    }

    pub fn inbox_nodes(&self) -> impl Iterator<Item = NodeID> + '_ {
        self.inbox_nodes.iter().copied()
    }

    pub fn sync_requests(&self, id: NodeID) -> impl Iterator<Item = TestDigest> + '_ {
        self.sync_requests.get(&id).into_iter().flatten().copied()
    }

    pub fn spec_hash(&self, hash: TestDigest) -> Result<i64> {
        let value = u32::from_be_bytes(hash.0);
        Ok(if value == u32::MAX {
            -1
        } else {
            i64::from(value)
        })
    }

    pub fn from_spec_hash(&self, hash: i64) -> Result<TestDigest> {
        if hash == -1 {
            return Ok(digest(u32::MAX));
        }
        let value = u32::try_from(hash).context("spec hash is outside the mock digest range")?;
        ensure!(
            value < u32::MAX,
            "spec hash is reserved for the genesis parent"
        );
        Ok(digest(value))
    }

    pub fn notary(&self, id: NodeID) -> Notary<IncrementalScheme> {
        Notary::new(Arc::new(self.scheme.for_node(id)))
    }

    pub(super) fn init(&mut self) -> Result<()> {
        *self = Self::new(self.committee_size, self.faulty.clone());

        let notary = Notary::new(Arc::new(self.scheme.clone()));
        let genesis = || genesis_config(self.scheme.clone());
        self.genesis = Some(genesis_block(&notary, genesis()).context("invalid MBT genesis")?);
        let mut sim = Setup::new(self.committee_size)
            .delay(1)
            .timeouts(1, 1)
            .crashed(self.faulty.iter().map(|id| (*id).into()))
            .build_with(|id, clock, timeouts, leaders| {
                let (node, _) = Executor::new(
                    self.notary(id.node_id),
                    KVStorage::new(MemoryKV::new()),
                    self.mempool.for_node(),
                    id.node_id,
                    clock,
                    timeouts,
                    leaders,
                    genesis(),
                )?;
                Ok(node)
            })?;

        let honest: Vec<NodeID> = (0..self.committee_size)
            .map(NodeID)
            .filter(|id| !self.faulty.contains(id))
            .collect();

        for id in &honest {
            let start_evt = sim
                .timeline_mut()
                .take_start((*id).into())
                .with_context(|| format!("missing start for {id:?}"))?;
            sim.process_event(start_evt)?;
        }

        self.inbox_nodes.extend(honest);
        self.sim = Some(sim);

        Ok(())
    }

    pub(super) fn apply_step(&mut self, id: u32, packet_index: usize) -> Result<()> {
        let node_id = NodeID(id);

        let maybe_deliver = self
            .sim_mut()
            .timeline_mut()
            .take_packet_to_by_index(ReplicaID::from(node_id), packet_index);

        let node = self
            .sim_mut()
            .replica_mut(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find node {node_id:?}"))?;

        if let Some(deliver) = maybe_deliver {
            let message =
                Message::<IncrementalScheme, TestCommand>::decode_all(&mut &deliver.bytes[..])
                    .map_err(|err| {
                        anyhow!("failed to decode message from {:?}: {err}", deliver.from)
                    })?;
            node.add_input_to_queue(message.into_input(deliver.from.node_id));
        }

        let mut effects = node.apply_next()?.unwrap_or_else(no_effects);

        let mut net = Vec::new();
        for envelope in effects.net.drain(..) {
            match envelope.to {
                Recipient::Node(to) => {
                    self.inbox_nodes.insert(to);
                    net.push(envelope);
                }
                Recipient::All => {
                    for &to in &self.inbox_nodes {
                        net.push(Envelope {
                            to: Recipient::Node(to),
                            msg: envelope.msg.clone(),
                        });
                    }
                }
            }
        }
        effects.net = net;

        let requests = self.sync_requests.entry(node_id).or_default();
        for hash in effects.sync.drain(..) {
            if !requests.contains(&hash) {
                requests.push(hash);
            }
        }

        let now = self.state().now();
        let mut adversary =
            Adversary::new(self.faulty.iter().copied().map(u32::from)).delivery(fixed(0));
        self.sim_mut()
            .execute_effects(now, node_id.into(), effects, &mut adversary)
    }

    pub(super) fn fire_view_timer(&mut self, id: u32) -> Result<()> {
        let node_id = NodeID(id);
        let timers = self
            .sim_mut()
            .timers_mut(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find timers for {node_id:?}"))?;
        ensure!(
            timers.lock_timer().is_none(),
            "cannot fire view timer while lock timer is armed for {node_id:?}"
        );
        let Some(TimerEvent::ViewTimeout(view)) = timers.take_view() else {
            bail!("no view timer for {node_id:?}");
        };

        let node = self
            .sim_mut()
            .replica_mut(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        node.add_input_to_queue(StateMachineInput::ViewTimerFired(view));
        Ok(())
    }

    pub(super) fn fire_lock_timer(&mut self, id: u32) -> Result<()> {
        let node_id = NodeID(id);
        let timers = self
            .sim_mut()
            .timers_mut(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find timers for {node_id:?}"))?;
        let Some(TimerEvent::LockTimeout(view)) = timers.take_lock() else {
            bail!("no lock timer for {node_id:?}");
        };

        let node = self
            .sim_mut()
            .replica_mut(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        node.add_input_to_queue(StateMachineInput::LockTimerFired(view));
        Ok(())
    }

    pub(super) fn deliver_faulty(&mut self, id: u32, packet: SpecPacket) -> Result<()> {
        let node_id = NodeID(id);
        let packet = project_spec_packet(self, node_id, packet)?;
        let message = Message::<IncrementalScheme, TestCommand>::decode_all(&mut &packet.bytes[..])
            .map_err(|err| anyhow!("failed to decode message from {:?}: {err}", packet.from))?;
        self.sim_mut()
            .replica_mut(ReplicaID::from(node_id))
            .context("failed to find node")?
            .add_input_to_queue(message.into_input(packet.from));
        Ok(())
    }

    pub(super) fn synchronize_node(&mut self, id: u32) -> Result<()> {
        let node_id = NodeID(id);
        let node = self
            .state()
            .replica(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        let storage: &dyn ReadStorage<IncrementalScheme, TestCommand> = node.storage();
        let requests = self
            .sync_requests
            .get(&node_id)
            .with_context(|| format!("no blocksync requests for {node_id:?}"))?;
        let mut completed = Vec::new();
        let mut inputs = Vec::new();

        for &hash in requests {
            if storage.get_block_by_hash(&hash)?.is_some() {
                completed.push(hash);
                continue;
            }
            let branch = self.sim().missing_branch(ReplicaID::from(node_id), hash);
            if branch.is_empty() {
                continue;
            }
            for bytes in branch {
                let block = Block::<IncrementalScheme, TestCommand>::decode_all(&mut &bytes[..])
                    .map_err(|err| {
                        anyhow!("failed to decode synced block for {node_id:?}: {err}")
                    })?;
                inputs.push(StateMachineInput::BlockSynced(block));
            }
            completed.push(hash);
        }

        ensure!(
            !completed.is_empty(),
            "no blocksync progress for {node_id:?}"
        );
        let node = self
            .sim_mut()
            .replica_mut(ReplicaID::from(node_id))
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        for input in inputs {
            node.add_input_to_queue(input);
        }
        self.sync_requests
            .entry(node_id)
            .or_default()
            .retain(|hash| !completed.contains(hash));
        Ok(())
    }
}
