use crate::adapter::Adapter;
use crate::dsl::VirtualClock;
use crate::types::{Replica, ReplicaID};
use anyhow::{Context, anyhow, bail, ensure};
use codec::{DecodeAll, Encode};
use hotstuff_consensus::mocks::mempool::IncrementalMempool;
use hotstuff_consensus::mocks::scheme::{IncrementalScheme, TestCommand, TestSignature};
use hotstuff_consensus::network::network::Packet;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::{Block, Proposal};
use hotstuff_consensus::types::certificate::{BlockQC, QuorumCertificate};
use hotstuff_consensus::types::crypto::{Hashable, Notary};
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_consensus::types::message::Message;
use hotstuff_consensus::types::vote::Vote;
use hotstuff_consensus::types::wish::Wish;
use hotstuff_crypto::sign::PartialSignature;
use hotstuff_types::node::NodeID;
use itf::Value;
use itf::de::{self, As};
use itf::value::Record;
use quint_connect::{Result, State};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, PartialEq, Deserialize)]
pub struct Spec {
    nodes_states: BTreeMap<u32, SpecExecutor>,
    net: SpecNet,
    block_generator: SpecBlockGenerator,
    blocksyncs: BTreeMap<u32, SpecBlockSync>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecBlockGenerator {
    next_hash: u64,
    next_cmd: u64,
    blocks: BTreeMap<i64, SpecBlock>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecBlockSync {
    requested: BTreeSet<i64>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecExecutor {
    sm: SpecStateMachine,
    kv: SpecKv,
    view_timers: BTreeSet<View>,
    #[serde(with = "As::<de::Option::<_>>")]
    lock_timer: Option<View>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecStateMachine {
    #[serde(with = "As::<de::Option::<_>>")]
    pending_proposal_view: Option<View>,
    consensus: SpecConsensus,
    pacemaker: SpecPacemaker,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecConsensus {
    qc_lock: SpecQC,
    voted_view: View,
    proposed_view: View,
    exec_hash: i64,
    exec_height: u64,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecPacemaker {
    high_qc: SpecQC,
    cur_view: View,
    cur_leader: u32,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecKv {
    block_by_hash: BTreeMap<i64, SpecBlock>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecQC {
    certificate: SpecCert,
    block: i64,
    view: View,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecCert {
    signature: SpecSignature,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
pub enum SpecSignature {
    QuorumCert(BTreeSet<u32>),
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecBlock {
    hash: i64,
    cmd: u64,
    parent: i64,
    height: u64,
    justify: SpecQC,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecNet {
    inbox: BTreeMap<u32, Vec<SpecPacket>>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecPacket {
    sender: u32,
    msg: SpecMessage,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
pub enum SpecMessage {
    ProposalMsg { block: SpecBlock, view: View },
    VoteMsg { view: View, block: i64 },
    WishMsg(View),
    StatusMsg { qc: SpecQC, view: View },
    TCMsg { certificate: SpecCert, view: View },
    QCMsg(SpecQC),
}

impl<R: AsRef<Adapter>> State<R> for Spec {
    fn from_spec(value: Value) -> Result<Self> {
        let Value::Record(record) = value else {
            bail!("spec state is not a record");
        };
        let mut short = Record::new();
        for (key, value) in record {
            let name = key.rsplit("::").next().unwrap_or(&key).to_string();
            short.insert(name, value);
        }
        Ok(Self::deserialize(Value::Record(short))?)
    }

    fn from_driver(run: &R) -> Result<Self> {
        let adapter = run.as_ref();
        let state = adapter.state();
        let mut nodes_states = BTreeMap::new();
        let mut inbox = BTreeMap::new();
        let mut blocksyncs = BTreeMap::new();
        for id in state.running() {
            ensure!(id.instance == 0, "Quint has no state for replica {id:?}");
            let node = state
                .replica(id)
                .with_context(|| format!("node {id:?} is not running"))?;
            nodes_states.insert(u32::from(id.node_id), project_node(adapter, id, node)?);
            blocksyncs.insert(
                u32::from(id.node_id),
                SpecBlockSync {
                    requested: adapter
                        .sync_requests(id.node_id)
                        .map(|hash| adapter.spec_hash(hash))
                        .collect::<Result<_>>()?,
                },
            );
        }
        for id in adapter.inbox_nodes() {
            let packets = state
                .timeline()
                .iter_packets_to(id.into())
                .map(|packet| {
                    ensure!(
                        packet.from.instance == 0 && packet.to.instance == 0,
                        "Quint has no packet endpoints for replica instances"
                    );
                    project_packet(adapter, packet.from.node_id, &packet.bytes)
                })
                .collect::<Result<_>>()?;
            inbox.insert(u32::from(id), packets);
        }
        Ok(Spec {
            nodes_states,
            net: SpecNet { inbox },
            blocksyncs,
            block_generator: SpecBlockGenerator {
                next_hash: adapter.scheme.next_hash(),
                next_cmd: adapter.mempool.next_cmd(),
                blocks: adapter
                    .known_blocks()
                    .iter()
                    .map(|block| {
                        Ok((
                            adapter.spec_hash(block.hash)?,
                            project_block(adapter, block)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
            },
        })
    }
}

fn read(
    node: &Replica<VirtualClock, IncrementalScheme, TestCommand, IncrementalMempool>,
) -> &impl ReadStorage<IncrementalScheme, TestCommand> {
    node.storage()
}

fn project_node(
    adapter: &Adapter,
    id: ReplicaID,
    node: &Replica<VirtualClock, IncrementalScheme, TestCommand, IncrementalMempool>,
) -> Result<SpecExecutor> {
    let db = read(node);
    let mut block_by_hash = BTreeMap::new();
    for known in adapter.known_blocks() {
        if let Some(block) = db.get_block_by_hash(&known.hash)? {
            block_by_hash.insert(
                adapter.spec_hash(known.hash)?,
                project_block(adapter, &block)?,
            );
        }
    }
    let timers = adapter
        .state()
        .timers(id)
        .with_context(|| format!("timers are missing for {id:?}"))?;
    Ok(SpecExecutor {
        sm: SpecStateMachine {
            pending_proposal_view: db.get_pending_proposal_view()?,
            consensus: SpecConsensus {
                qc_lock: project_qc(adapter, &db.get_locked_qc()?)?,
                voted_view: db.get_voted_view()?,
                proposed_view: db.get_proposed_view()?,
                exec_hash: adapter.spec_hash(db.get_exec_hash()?)?,
                exec_height: db.get_exec_height()?,
            },
            pacemaker: SpecPacemaker {
                high_qc: project_qc(adapter, &db.get_high_qc()?)?,
                cur_view: db.get_cur_view()?,
                cur_leader: u32::from(db.get_cur_leader()?),
            },
        },
        kv: SpecKv { block_by_hash },
        view_timers: timers.view_timers().keys().copied().collect(),
        lock_timer: timers.lock_timer().map(|timer| timer.view),
    })
}

fn project_packet(adapter: &Adapter, sender: NodeID, bytes: &[u8]) -> Result<SpecPacket> {
    let message = Message::<IncrementalScheme, TestCommand>::decode_all(&mut &bytes[..])
        .map_err(|err| anyhow!("failed to decode message from {sender:?}: {err}"))?;
    let msg = match message {
        Message::ProposalMsg(proposal) => SpecMessage::ProposalMsg {
            block: project_block(adapter, &proposal.block)?,
            view: proposal.view,
        },
        Message::VoteMsg(vote) => SpecMessage::VoteMsg {
            view: vote.view(),
            block: adapter.spec_hash(vote.block_hash())?,
        },
        Message::WishMsg(wish) => SpecMessage::WishMsg(wish.view()),
        Message::StatusMsg { qc, view } => SpecMessage::StatusMsg {
            qc: project_qc(adapter, &qc)?,
            view,
        },
        Message::TCMsg(tc) => SpecMessage::TCMsg {
            certificate: project_cert(&tc),
            view: tc.view(),
        },
        Message::QCMsg(qc) => SpecMessage::QCMsg(project_qc(adapter, &qc)?),
    };
    Ok(SpecPacket {
        sender: u32::from(sender),
        msg,
    })
}

pub fn project_spec_packet(
    adapter: &mut Adapter,
    to: NodeID,
    packet: SpecPacket,
) -> Result<Packet> {
    let from = NodeID(packet.sender);
    let notary = adapter.notary(from);
    let message: Message<IncrementalScheme, TestCommand> = match packet.msg {
        SpecMessage::ProposalMsg { block, view } => Message::ProposalMsg(Proposal {
            block: project_spec_block(adapter, &notary, block)?,
            view,
        }),
        SpecMessage::VoteMsg { view, block } => Message::VoteMsg(
            notary
                .sign(Vote {
                    view,
                    block: adapter.from_spec_hash(block)?,
                })
                .context("failed to sign vote")?,
        ),
        SpecMessage::WishMsg(view) => {
            Message::WishMsg(notary.sign(Wish { view }).context("failed to sign wish")?)
        }
        SpecMessage::StatusMsg { qc, view } => Message::StatusMsg {
            qc: project_spec_qc(adapter, &notary, qc)?,
            view,
        },
        SpecMessage::TCMsg { certificate, view } => {
            Message::TCMsg(project_spec_cert(&notary, Wish { view }, certificate)?)
        }
        SpecMessage::QCMsg(qc) => Message::QCMsg(project_spec_qc(adapter, &notary, qc)?),
    };
    Ok(Packet::new(from, to, message.encode().into()))
}

fn project_spec_block(
    adapter: &mut Adapter,
    notary: &Notary<IncrementalScheme>,
    block: SpecBlock,
) -> Result<Block<IncrementalScheme, TestCommand>> {
    let expected_hash = adapter.from_spec_hash(block.hash)?;
    if let Some(stored) = adapter
        .known_blocks()
        .into_iter()
        .find(|stored| stored.hash == expected_hash)
    {
        ensure!(
            project_block(adapter, &stored)? == block,
            "conflicting contents for spec block {}",
            block.hash
        );
        return Ok(stored);
    }
    ensure!(
        block.hash == i64::try_from(adapter.scheme.next_hash())?,
        "unexpected fresh block hash {}",
        block.hash
    );
    ensure!(
        block.cmd == adapter.mempool.next_cmd(),
        "unexpected fresh block command {}",
        block.cmd
    );
    let parent = adapter.from_spec_hash(block.parent)?;
    let justify = project_spec_qc(adapter, notary, block.justify)?;
    let cmd = adapter.mempool.next_command();
    let hash = notary.block_hash(&parent, &cmd, &justify, block.height);
    ensure!(
        hash == expected_hash,
        "generated hash does not match spec block {}",
        block.hash
    );
    Ok(Block {
        parent,
        cmd,
        justify,
        height: block.height,
        hash,
    })
}

fn project_spec_qc(
    adapter: &Adapter,
    notary: &Notary<IncrementalScheme>,
    qc: SpecQC,
) -> Result<BlockQC<IncrementalScheme>> {
    project_spec_cert(
        notary,
        Vote {
            view: qc.view,
            block: adapter.from_spec_hash(qc.block)?,
        },
        qc.certificate,
    )
}

fn project_spec_cert<T: Hashable>(
    notary: &Notary<IncrementalScheme>,
    subject: T,
    certificate: SpecCert,
) -> Result<QuorumCertificate<IncrementalScheme, T>> {
    let SpecSignature::QuorumCert(signers) = certificate.signature;
    notary
        .aggregate(
            subject,
            signers
                .into_iter()
                .map(|id| PartialSignature::new(NodeID(id), TestSignature)),
        )
        .map_err(|err| anyhow!("failed to reconstruct certificate: {err:?}"))
}

fn project_block(
    adapter: &Adapter,
    block: &Block<IncrementalScheme, TestCommand>,
) -> Result<SpecBlock> {
    Ok(SpecBlock {
        hash: adapter.spec_hash(block.hash)?,
        cmd: block.cmd.0,
        parent: adapter.spec_hash(block.parent)?,
        height: block.height,
        justify: project_qc(adapter, &block.justify)?,
    })
}

fn project_qc(adapter: &Adapter, qc: &BlockQC<IncrementalScheme>) -> Result<SpecQC> {
    Ok(SpecQC {
        certificate: project_cert(qc),
        block: adapter.spec_hash(qc.block())?,
        view: qc.view(),
    })
}

fn project_cert<T>(qc: &QuorumCertificate<IncrementalScheme, T>) -> SpecCert {
    let signers = qc
        .raw
        .aggregate()
        .signers()
        .iter()
        .map(|id| u32::from(*id))
        .collect();
    SpecCert {
        signature: SpecSignature::QuorumCert(signers),
    }
}
