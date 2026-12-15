use crate::rng::Randomness;
use crate::timeline::Timeline;
use crate::viewer::NodeSnapshot;
use anyhow::Result;
use bytes::Bytes;
use hotstuff_consensus::executor::{Effects, Executor};
use hotstuff_consensus::mocks::kv::MemoryKV;
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestDigest, TestScheme};
use hotstuff_consensus::mocks::timeouts::FixedPolicy;
use hotstuff_consensus::protocol::leaders::RoundRobin;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::storage::kv_storage::KVStorage;
use hotstuff_consensus::timer::queue::TimerQueue;
use hotstuff_consensus::timer::service::TimerEvent;
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::Command;
use hotstuff_consensus::types::clock::{Clock, ClockSource};
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_consensus::types::message::Message as ProtocolMessage;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaID {
    pub node_id: NodeID,
    pub instance: u32,
}

impl From<NodeID> for ReplicaID {
    fn from(node_id: NodeID) -> Self {
        Self {
            node_id,
            instance: 0,
        }
    }
}

pub struct NetworkPacket {
    pub from: ReplicaID,
    pub to: ReplicaID,
    pub bytes: Bytes,
}

pub type NodeStorage = KVStorage<MemoryKV<Vec<u8>, Vec<u8>>>;

pub type Replica<CS, S = TestScheme, C = TestCommand, M = TestMempool> =
    Executor<S, C, NodeStorage, M, FixedPolicy<<CS as ClockSource>::Clock>, CS, RoundRobin>;

pub type NodeEffects<CS, S = TestScheme, C = TestCommand> =
    Effects<S, C, <CS as ClockSource>::Clock>;

pub type Duration<CS> = <<CS as ClockSource>::Clock as Clock>::Duration;

pub(super) struct ScheduledRecovery<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> {
    pub stop_at: CS::Clock,
    pub factory:
        Box<dyn FnOnce(NodeStorage, CS) -> Result<(Replica<CS, S, C, M>, NodeEffects<CS, S, C>)>>,
}

pub fn no_effects<S: Scheme, C: Command, CL: Clock>() -> Effects<S, C, CL> {
    Effects {
        net: Vec::new(),
        timers: Vec::new(),
        sync: Vec::new(),
        committed: Vec::new(),
    }
}

pub fn merge_effects<S: Scheme, C: Command, CL: Clock>(
    into: &mut Effects<S, C, CL>,
    other: Effects<S, C, CL>,
) {
    into.net.extend(other.net);
    into.timers.extend(other.timers);
    into.sync.extend(other.sync);
    into.committed.extend(other.committed);
}

pub enum Payload<'a, S: Scheme = TestScheme, C: Command = TestCommand> {
    Message {
        from: ReplicaID,
        msg: &'a ProtocolMessage<S, C>,
    },
    Sync {
        digest: &'a S::Digest,
    },
}

pub struct Packet<'a, S: Scheme = TestScheme, C: Command = TestCommand> {
    pub to: ReplicaID,
    pub payload: Payload<'a, S, C>,
}

impl<S: Scheme, C: Command> Packet<'_, S, C> {
    pub fn from(&self) -> Option<ReplicaID> {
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
        replica_id: ReplicaID,
    },
    Stop {
        replica_id: ReplicaID,
    },
    Recover {
        replica_id: ReplicaID,
    },
    Deliver {
        id: u64,
        packet: NetworkPacket,
    },
    Synced {
        replica_id: ReplicaID,
        blocks: Vec<Vec<u8>>,
    },
    Timer {
        replica_id: ReplicaID,
        timer: TimerEvent,
    },
}

pub struct ProcessEventResult<CS: ClockSource, S: Scheme = TestScheme, C: Command = TestCommand> {
    pub(super) label: Option<String>,
    pub(super) synced: Option<(usize, usize)>,
    pub(super) effects: NodeEffects<CS, S, C>,
}

impl Event {
    pub(super) fn replica_id(&self) -> ReplicaID {
        match self {
            Self::Start { replica_id }
            | Self::Stop { replica_id }
            | Self::Recover { replica_id }
            | Self::Synced { replica_id, .. }
            | Self::Timer { replica_id, .. } => *replica_id,
            Self::Deliver { packet, .. } => packet.to,
        }
    }

    pub(super) fn action(&self) -> &'static str {
        match self {
            Event::Start { .. } => "start",
            Event::Stop { .. } => "stop",
            Event::Recover { .. } => "recover",
            Event::Deliver { .. } => "deliver",
            Event::Synced { .. } => "synced",
            Event::Timer { timer, .. } => match timer {
                TimerEvent::ViewTimeout(_) => "view_timeout",
                TimerEvent::LockTimeout(_) => "lock_timeout",
            },
        }
    }

    pub(super) fn message_id(&self) -> Option<u64> {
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
    pub(super) replica_ids: BTreeSet<ReplicaID>,
    pub(super) nodes: BTreeMap<ReplicaID, Replica<CS, S, C, M>>,
    pub(super) timeline: Timeline<CS>,
    pub(super) timers: BTreeMap<ReplicaID, TimerQueue<CS::Clock>>,
    pub(super) committee_size: u32,
    pub(super) unstarted: BTreeMap<ReplicaID, Replica<CS, S, C, M>>,
    pub(super) stable_net_delay: <<CS as ClockSource>::Clock as Clock>::Duration,
    pub(super) commits: BTreeMap<ReplicaID, Vec<Commit<CS::Clock, S::Digest>>>,
    pub(super) view_timeouts: u64,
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
    pub fn honest_nodes(&self) -> impl Iterator<Item = ReplicaID> + '_ {
        self.state
            .running()
            .filter(|id| !self.is_byzantine(id.node_id))
    }

    pub fn honest_unstarted(&self) -> impl Iterator<Item = ReplicaID> + '_ {
        self.state
            .unstarted
            .keys()
            .copied()
            .filter(|id| !self.is_byzantine(id.node_id))
    }

    pub fn is_byzantine(&self, node_id: NodeID) -> bool {
        self.byzantine.contains(&node_id)
    }

    pub fn byzantine_nodes(&self) -> impl Iterator<Item = NodeID> + '_ {
        self.byzantine.iter().copied()
    }

    pub fn honest_commit_logs(
        &self,
    ) -> impl Iterator<Item = (ReplicaID, &[Commit<CS::Clock, S::Digest>])> {
        self.state
            .commits
            .iter()
            .filter(|(id, _)| !self.is_byzantine(id.node_id))
            .map(|(id, log)| (*id, log.as_slice()))
    }

    pub fn honest_views(&self) -> impl Iterator<Item = (ReplicaID, View)> {
        self.state
            .nodes
            .iter()
            .filter(|(id, _)| !self.is_byzantine(id.node_id))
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

    pub fn replica_ids(&self) -> impl Iterator<Item = ReplicaID> + '_ {
        self.replica_ids.iter().copied()
    }

    pub fn running(&self) -> impl Iterator<Item = ReplicaID> + '_ {
        self.nodes.keys().copied()
    }

    pub fn replica(&self, replica_id: ReplicaID) -> Option<&Replica<CS, S, C, M>> {
        self.nodes.get(&replica_id)
    }

    pub fn timeline(&self) -> &Timeline<CS> {
        &self.timeline
    }

    pub fn timers(&self, replica_id: ReplicaID) -> Option<&TimerQueue<CS::Clock>> {
        self.timers.get(&replica_id)
    }

    pub fn committed_height(&self, replica_id: ReplicaID) -> u64 {
        self.commits
            .get(&replica_id)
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
    pub(super) fn stores_block(&self, id: ReplicaID, hash: &S::Digest) -> bool {
        self.nodes.get(&id).is_some_and(|replica| {
            let storage: &dyn ReadStorage<S, C> = replica.storage();
            storage
                .get_block_by_hash(hash)
                .expect("in-memory storage read failed")
                .is_some()
        })
    }

    pub(super) fn node_snapshots(
        &self,
        known: &[S::Digest],
    ) -> BTreeMap<ReplicaID, NodeSnapshot<S::Digest>> {
        self.nodes
            .iter()
            .chain(&self.unstarted)
            .map(|(id, replica)| (*id, self.node_snapshot(*id, replica, known)))
            .collect()
    }

    fn node_snapshot(
        &self,
        id: ReplicaID,
        replica: &Replica<CS, S, C, M>,
        known: &[S::Digest],
    ) -> NodeSnapshot<S::Digest> {
        let storage: &dyn ReadStorage<S, C> = replica.storage();
        let view = storage
            .get_cur_view()
            .expect("in-memory storage read failed");
        let high_qc = storage
            .get_high_qc()
            .expect("in-memory storage read failed");
        let lock = storage
            .get_locked_qc()
            .expect("in-memory storage read failed");
        let timers = self.timers.get(&id);
        NodeSnapshot {
            view,
            leader: storage
                .get_cur_leader()
                .expect("in-memory storage read failed"),
            proposed: storage
                .get_proposed_view()
                .expect("in-memory storage read failed")
                == view,
            high_qc: (high_qc.view(), high_qc.block()),
            lock: (lock.view(), lock.block()),
            voted_view: storage
                .get_voted_view()
                .expect("in-memory storage read failed"),
            exec_height: storage
                .get_exec_height()
                .expect("in-memory storage read failed"),
            exec_hash: storage
                .get_exec_hash()
                .expect("in-memory storage read failed"),
            committed: self.commits.get(&id).map_or_else(Vec::new, |log| {
                log.iter().map(|commit| commit.hash).collect()
            }),
            stored: known
                .iter()
                .copied()
                .filter(|hash| {
                    storage
                        .get_block_by_hash(hash)
                        .expect("in-memory storage read failed")
                        .is_some()
                })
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
