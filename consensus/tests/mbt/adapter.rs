use crate::adversary::fixed;
use crate::dsl::{Setup, VirtualClock};
use crate::projection::{Spec, SpecPacket, project_spec_packet};
use crate::simulator::{GlobalState, Simulator, no_effects};
use anyhow::{Context, anyhow, bail, ensure};
use codec::DecodeAll;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestDigest, TestScheme};
use hotstuff_consensus::protocol::driver::DriverInput;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::timer::service::TimerEvent;
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::Block;
use hotstuff_consensus::types::certificate::BlockQC;
use hotstuff_consensus::types::crypto::Notary;
use hotstuff_consensus::types::message::Message;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use quint_connect::*;
use std::collections::{BTreeMap, HashMap};

pub type S = TestScheme;
pub type C = TestCommand;
pub type Replica = crate::simulator::Replica<VirtualClock>;

pub struct BlockGenerator<S: Scheme> {
    notary: Notary<S>,
    next_cmd: u64,
    blocks: HashMap<S::Digest, Block<S, TestCommand>>,
}

impl<S: Scheme> BlockGenerator<S> {
    pub fn new(notary: Notary<S>, genesis: Block<S, TestCommand>) -> Result<Self> {
        let next_cmd = genesis
            .cmd
            .0
            .checked_add(1)
            .context("command space exhausted")?;
        Ok(Self {
            notary,
            next_cmd,
            blocks: HashMap::from([(genesis.hash, genesis)]),
        })
    }

    pub fn notary(&self) -> &Notary<S> {
        &self.notary
    }

    pub fn blocks(&self) -> &HashMap<S::Digest, Block<S, TestCommand>> {
        &self.blocks
    }

    pub fn generate_block(
        &mut self,
        parent: S::Digest,
        qc: BlockQC<S>,
        height: u64,
    ) -> Result<Block<S, TestCommand>> {
        let next_cmd = self
            .next_cmd
            .checked_add(1)
            .context("command space exhausted")?;
        let cmd = TestCommand(self.next_cmd);
        let hash = self.notary.block_hash(&parent, &cmd, &qc, height);
        ensure!(
            !self.blocks.contains_key(&hash),
            "generated block hash {hash:?} is already registered"
        );
        let block = Block {
            parent,
            cmd,
            justify: qc,
            height,
            hash,
        };
        self.blocks.insert(hash, block.clone());
        self.next_cmd = next_cmd;
        Ok(block)
    }
}

pub struct Adapter {
    committee_size: u32,
    faulty: Vec<NodeID>,
    sim: Option<Simulator<VirtualClock>>,
    sync_requests: BTreeMap<NodeID, Vec<TestDigest>>,
    spec_hashes: HashMap<TestDigest, i64>,
}

impl Driver for Adapter {
    type State = Spec;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
                init => self.init()?,
                apply_step(id: u32, packet_index: usize) => self.apply_step(id, packet_index)?,
                fire_view_timer(id: u32) => self.fire_view_timer(id)?,
                fire_lock_timer(id: u32) => self.fire_lock_timer(id)?,
                deliver_faulty(id: u32, packet: SpecPacket) => self.deliver_faulty(id, packet)?,
                synchronize_node(id: u32) => self.synchronize_node(id)?,
        })
    }
}

impl Adapter {
    pub fn new(committee_size: u32, faulty: Vec<NodeID>) -> Self {
        Self {
            committee_size,
            faulty,
            sim: None,
            sync_requests: BTreeMap::new(),
            spec_hashes: HashMap::new(),
        }
    }

    pub fn state(&self) -> &GlobalState<VirtualClock> {
        self.sim().state()
    }

    fn sim(&self) -> &Simulator<VirtualClock> {
        self.sim.as_ref().expect("simulator is not initialized")
    }

    fn sim_mut(&mut self) -> &mut Simulator<VirtualClock> {
        self.sim.as_mut().expect("simulator is not initialized")
    }

    pub fn known_hashes(&self) -> impl Iterator<Item = (&TestDigest, &i64)> {
        self.spec_hashes.iter()
    }

    pub fn spec_hash(&self, hash: TestDigest) -> Result<i64> {
        self.spec_hashes
            .get(&hash)
            .copied()
            .with_context(|| format!("unknown block hash {hash:?}"))
    }

    pub fn from_spec_hash(&self, spec_hash: i64) -> Result<TestDigest> {
        self.spec_hashes
            .iter()
            .find_map(|(&hash, &registered)| (registered == spec_hash).then_some(hash))
            .with_context(|| format!("unknown spec block hash {spec_hash}"))
    }

    fn init(&mut self) -> Result<()> {
        *self = Self::new(self.committee_size, self.faulty.clone());

        let mut sim = Setup::new(self.committee_size)
            .delay(1)
            .timeouts(1, 1)
            .crashed(self.faulty.iter().map(|id| (*id).into()))
            .build()?;

        let honest: Vec<NodeID> = (0..self.committee_size)
            .map(NodeID)
            .filter(|id| !self.faulty.contains(id))
            .collect();

        for id in &honest {
            let start_evt = sim.timeline_mut().take_start(*id).context("")?;
            sim.process_event(start_evt)?;
        }

        let first_honest_id = *honest.first().unwrap();
        let replica = sim
            .state()
            .replica(first_honest_id)
            .with_context(|| format!("node {first_honest_id:?} is not running"))?;

        let storage: &dyn ReadStorage<S, C> = replica.storage();
        let genesis_hash = storage.get_exec_hash()?;
        let genesis = storage
            .get_block_by_hash(&genesis_hash)?
            .context("genesis block is missing")?;

        self.register_spec_hash(genesis.hash, 0)?;
        self.register_spec_hash(genesis.parent, -1)?;
        self.sim = Some(sim);

        Ok(())
    }

    fn apply_step(&mut self, id: u32, packet_index: usize) -> Result<()> {
        let node_id = NodeID(id);

        let maybe_deliver = self
            .sim_mut()
            .timeline_mut()
            .take_packet_to_by_index(node_id, packet_index);

        let node = self
            .sim_mut()
            .replica_mut(node_id)
            .with_context(|| format!("failed to find node {node_id:?}"))?;

        if let Some(deliver) = maybe_deliver {
            let message = Message::<S, C>::decode_all(&mut &deliver.bytes[..]).map_err(|err| {
                anyhow!("failed to decode message from {:?}: {err}", deliver.from)
            })?;
            node.add_input_to_queue(message.into_input(deliver.from));
        }

        let mut effects = node.apply_next()?.unwrap_or_else(no_effects);

        for envelope in &effects.net {
            if let Message::ProposalMsg(proposal) = &envelope.msg {
                let spec_hash = self.calc_spec_hash(proposal.view, node_id)?;
                self.register_spec_hash(proposal.block.hash, spec_hash)?;
            }
        }

        let requests = self.sync_requests.entry(node_id).or_default();
        for hash in effects.sync.drain(..) {
            if !requests.contains(&hash) {
                requests.push(hash);
            }
        }

        let now = self.state().now();
        self.sim_mut()
            .execute_effects(now, node_id, effects, &mut fixed(0))
    }

    fn fire_view_timer(&mut self, id: u32) -> Result<()> {
        let node_id = NodeID(id);
        let timers = self
            .sim_mut()
            .timers_mut(node_id)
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
            .replica_mut(node_id)
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        node.add_input_to_queue(DriverInput::ViewTimerFired(view));
        Ok(())
    }

    fn fire_lock_timer(&mut self, id: u32) -> Result<()> {
        let node_id = NodeID(id);
        let timers = self
            .sim_mut()
            .timers_mut(node_id)
            .with_context(|| format!("failed to find timers for {node_id:?}"))?;
        let Some(TimerEvent::LockTimeout(view)) = timers.take_lock() else {
            bail!("no lock timer for {node_id:?}");
        };

        let node = self
            .sim_mut()
            .replica_mut(node_id)
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        node.add_input_to_queue(DriverInput::LockTimerFired(view));
        Ok(())
    }

    fn deliver_faulty(&mut self, id: u32, packet: SpecPacket) -> Result<()> {
        let node_id = NodeID(id);
        let packet = project_spec_packet(self, node_id, packet)?;
        let message = Message::<S, C>::decode_all(&mut &packet.bytes[..])
            .map_err(|err| anyhow!("failed to decode message from {:?}: {err}", packet.from))?;
        self.sim_mut()
            .replica_mut(node_id)
            .context("failed to find node")?
            .add_input_to_queue(message.into_input(packet.from));
        Ok(())
    }

    fn synchronize_node(&mut self, id: u32) -> Result<()> {
        let node_id = NodeID(id);
        let node = self
            .state()
            .replica(node_id)
            .with_context(|| format!("failed to find node {node_id:?}"))?;
        let storage: &dyn ReadStorage<S, C> = node.storage();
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
            let branch = self.sim().missing_branch(node_id, hash);
            if branch.is_empty() {
                continue;
            }
            for bytes in branch {
                let block = Block::<S, C>::decode_all(&mut &bytes[..]).map_err(|err| {
                    anyhow!("failed to decode synced block for {node_id:?}: {err}")
                })?;
                inputs.push(DriverInput::BlockSynced(block));
            }
            completed.push(hash);
        }

        ensure!(
            !completed.is_empty(),
            "no blocksync progress for {node_id:?}"
        );
        let node = self
            .sim_mut()
            .replica_mut(node_id)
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

    pub fn register_spec_hash(&mut self, hash: TestDigest, spec_hash: i64) -> Result<()> {
        if let Some(registered) = self.spec_hashes.get(&hash) {
            ensure!(
                *registered == spec_hash,
                "conflicting mapping for {hash:?}: registered {registered}, received {spec_hash}",
            );
            return Ok(());
        }

        ensure!(
            !self.spec_hashes.values().any(|&value| value == spec_hash),
            "spec hash {spec_hash} is already assigned to another block",
        );

        self.spec_hashes.insert(hash, spec_hash);
        Ok(())
    }

    fn calc_spec_hash(&self, view: View, proposer: NodeID) -> Result<i64> {
        let view = i64::try_from(view)?;
        let proposer = i64::from(u32::from(proposer));
        Ok((view * i64::from(self.committee_size) + proposer) * 2)
    }
}
