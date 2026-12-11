use crate::adapter::{Adapter, C, Replica, S};
use anyhow::{Context, anyhow, bail, ensure};
use codec::{DecodeAll, Encode};
use hotstuff_consensus::mocks::scheme::{TestCommand, TestSignature};
use hotstuff_consensus::network::network::Packet;
use hotstuff_consensus::storage::ReadStorage;
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::{Block, Proposal};
use hotstuff_consensus::types::certificate::{BlockQC, QuorumCertificate};
use hotstuff_consensus::types::crypto::{Notary, Signable};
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
use std::sync::Arc;

#[derive(Debug, PartialEq, Deserialize)]
pub struct Spec {
    nodes_states: BTreeMap<u32, SpecNode>,
    net: SpecNet,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecNode {
    driver: SpecDriver,
    kv: SpecKv,
    view_timers: BTreeSet<View>,
    #[serde(with = "As::<de::Option::<_>>")]
    lock_timer: Option<View>,
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct SpecDriver {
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

impl State<Adapter> for Spec {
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

    fn from_driver(adapter: &Adapter) -> Result<Self> {
        let state = adapter.state();
        let mut nodes_states = BTreeMap::new();
        let mut inbox = BTreeMap::new();
        for id in state.running() {
            let node = state
                .replica(id)
                .with_context(|| format!("node {id:?} is not running"))?;
            nodes_states.insert(u32::from(id), project_node(adapter, id, node)?);
            let packets = state
                .timeline()
                .iter_packets_to(id)
                .map(|packet| project_packet(adapter, packet.from, &packet.bytes))
                .collect::<Result<_>>()?;
            inbox.insert(u32::from(id), packets);
        }
        Ok(Spec {
            nodes_states,
            net: SpecNet { inbox },
        })
    }
}

fn read(node: &Replica) -> &impl ReadStorage<S, C> {
    node.storage()
}

fn project_node(adapter: &Adapter, id: NodeID, node: &Replica) -> Result<SpecNode> {
    let db = read(node);
    let mut block_by_hash = BTreeMap::new();
    for (digest, hash) in adapter.known_hashes() {
        if let Some(block) = db.get_block_by_hash(digest)? {
            block_by_hash.insert(*hash, project_block(adapter, &block)?);
        }
    }
    let timers = adapter
        .state()
        .timers(id)
        .with_context(|| format!("timers are missing for {id:?}"))?;
    Ok(SpecNode {
        driver: SpecDriver {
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
    let message = Message::<S, C>::decode_all(&mut &bytes[..])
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

pub fn project_spec_packet(adapter: &mut Adapter, to: NodeID, packet: SpecPacket) -> Result<Packet> {
    let from = NodeID(packet.sender);
    let notary = Notary::new(Arc::new(S {
        n: adapter.state().committee_size(),
        id: Some(from),
    }));
    let message: Message<S, C> = match packet.msg {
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
    notary: &Notary<S>,
    block: SpecBlock,
) -> Result<Block<S, C>> {
    if let Some(hash) = adapter
        .known_hashes()
        .find_map(|(&hash, &spec_hash)| (spec_hash == block.hash).then_some(hash))
    {
        for id in adapter.state().running() {
            let node = adapter
                .state()
                .replica(id)
                .with_context(|| format!("node {id:?} is not running"))?;
            if let Some(stored) = read(node).get_block_by_hash(&hash)? {
                ensure!(
                    project_block(adapter, &stored)? == block,
                    "conflicting contents for spec block {}",
                    block.hash,
                );
                return Ok(stored);
            }
        }
    }

    let parent = adapter.from_spec_hash(block.parent)?;
    let justify = project_spec_qc(adapter, notary, block.justify)?;
    let cmd = TestCommand(u64::try_from(block.hash)?);
    let hash = notary.block_hash(&parent, &cmd, &justify, block.height);
    adapter.register_spec_hash(hash, block.hash)?;
    Ok(Block {
        parent,
        cmd,
        justify,
        height: block.height,
        hash,
    })
}

fn project_spec_qc(adapter: &Adapter, notary: &Notary<S>, qc: SpecQC) -> Result<BlockQC<S>> {
    project_spec_cert(
        notary,
        Vote {
            view: qc.view,
            block: adapter.from_spec_hash(qc.block)?,
        },
        qc.certificate,
    )
}

fn project_spec_cert<T: Signable>(
    notary: &Notary<S>,
    subject: T,
    certificate: SpecCert,
) -> Result<QuorumCertificate<S, T>> {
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

fn project_block(adapter: &Adapter, block: &Block<S, C>) -> Result<SpecBlock> {
    Ok(SpecBlock {
        hash: adapter.spec_hash(block.hash)?,
        parent: adapter.spec_hash(block.parent)?,
        height: block.height,
        justify: project_qc(adapter, &block.justify)?,
    })
}

fn project_qc(adapter: &Adapter, qc: &BlockQC<S>) -> Result<SpecQC> {
    Ok(SpecQC {
        certificate: project_cert(qc),
        block: adapter.spec_hash(qc.block())?,
        view: qc.view(),
    })
}

fn project_cert<T>(qc: &QuorumCertificate<S, T>) -> SpecCert {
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
