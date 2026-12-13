use anyhow::{Result, ensure};
use crate::byzantine::ByzantineProxy;
use crate::dsl::{NodeSelector, VirtualClock};
use crate::rng::Randomness;
use crate::simulator::{Duration, GlobalState};
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestScheme};
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::Command;
use hotstuff_consensus::types::clock::ClockSource;
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_consensus::types::message::Message as ProtocolMessage;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::collections::{BTreeMap, BTreeSet};

pub struct Adversary<
    CS: ClockSource,
    D: DeliveryPolicy<CS, S, C, M>,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    pub delivery: D,
    pub byzantine_nodes: BTreeSet<NodeID>,
    pub byzantine: BTreeMap<NodeID, Vec<ByzantineProxy<'static, CS, S, C, M>>>,
    pub mutations: BTreeMap<NodeID, Vec<ByzantineProxy<'static, CS, S, C, M>>>,
    factories: Vec<BehaviorFactory<CS, S, C, M>>,
}

enum BehaviorKind {
    Byzantine,
    Mutated,
}

struct BehaviorFactory<
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    kind: BehaviorKind,
    selector: NodeSelector,
    constructor: Box<dyn FnMut() -> ByzantineProxy<'static, CS, S, C, M>>,
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> Adversary<CS, StableDelay, S, C, M> {
    /// Declares faulty nodes even when they have no active Byzantine behavior.
    pub fn new(ids: impl IntoIterator<Item = u32>) -> Self {
        Self {
            delivery: StableDelay,
            byzantine_nodes: ids.into_iter().map(NodeID::from).collect(),
            byzantine: BTreeMap::new(),
            mutations: BTreeMap::new(),
            factories: Vec::new(),
        }
    }
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>, D: DeliveryPolicy<CS, S, C, M>>
    Adversary<CS, D, S, C, M>
{
    pub fn delivery<P: DeliveryPolicy<CS, S, C, M>>(
        self,
        delivery: P,
    ) -> Adversary<CS, P, S, C, M> {
        Adversary {
            delivery,
            byzantine_nodes: self.byzantine_nodes,
            byzantine: self.byzantine,
            mutations: self.mutations,
            factories: self.factories,
        }
    }

    /// Creates a separate proxy for each selected Byzantine node before the run starts.
    pub fn byzantine_node(
        mut self,
        selector: NodeSelector,
        constructor: impl FnMut() -> ByzantineProxy<'static, CS, S, C, M> + 'static,
    ) -> Self {
        self.factories.push(BehaviorFactory {
            kind: BehaviorKind::Byzantine,
            selector,
            constructor: Box::new(constructor),
        });
        self
    }

    /// Overrides selected non-Byzantine nodes without excluding them from honest-node checks.
    /// All and Range select from the committee, including nodes that have not started yet.
    pub fn mutate_node(
        mut self,
        selector: NodeSelector,
        constructor: impl FnMut() -> ByzantineProxy<'static, CS, S, C, M> + 'static,
    ) -> Self {
        self.factories.push(BehaviorFactory {
            kind: BehaviorKind::Mutated,
            selector,
            constructor: Box::new(constructor),
        });
        self
    }

    pub fn prepare_behaviors(&mut self, committee_size: u32, rng: &Randomness) -> Result<()> {
        if self.factories.is_empty() {
            return Ok(());
        }
        let byzantines: Vec<_> = self.byzantine_nodes.iter().copied().collect();
        let honest: Vec<_> = (0..committee_size)
            .map(NodeID::from)
            .filter(|id| !self.byzantine_nodes.contains(id))
            .collect();
        for mut factory in self.factories.drain(..) {
            let (candidates, handlers, method) = match factory.kind {
                BehaviorKind::Byzantine => (&byzantines, &mut self.byzantine, "byzantine_node"),
                BehaviorKind::Mutated => (&honest, &mut self.mutations, "mutate_node"),
            };
            let selected = match factory.selector {
                NodeSelector::Id(id) => {
                    ensure!(
                        candidates.contains(&id),
                        "{id:?} is not eligible for {method}"
                    );
                    vec![id]
                }
                NodeSelector::All => candidates.clone(),
                NodeSelector::Range(f) => rng
                    .sample_range(candidates.len() as u32, f)
                    .into_iter()
                    .map(|index| candidates[index as usize])
                    .collect(),
            };
            for id in selected {
                handlers
                    .entry(id)
                    .or_default()
                    .push((factory.constructor)());
            }
        }
        Ok(())
    }
}

pub type Ctx<'a, S = TestScheme, C = TestCommand, M = TestMempool> =
    DeliveryContext<'a, VirtualClock, S, C, M>;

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

pub enum Fate<D> {
    Delay(D),
    Drop,
}

pub struct DeliveryContext<
    'a,
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    pub now: CS::Clock,
    pub state: &'a GlobalState<CS, S, C, M>,
}

pub trait DeliveryPolicy<
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
>
{
    fn route(
        &mut self,
        context: &DeliveryContext<CS, S, C, M>,
        packet: &Packet<S, C>,
    ) -> Fate<Duration<CS>>;
}

impl<CS, S, C, M, F> DeliveryPolicy<CS, S, C, M> for F
where
    CS: ClockSource,
    S: Scheme,
    C: Command,
    M: Mempool<C>,
    F: FnMut(&DeliveryContext<CS, S, C, M>, &Packet<S, C>) -> Fate<Duration<CS>>,
{
    fn route(
        &mut self,
        context: &DeliveryContext<CS, S, C, M>,
        packet: &Packet<S, C>,
    ) -> Fate<Duration<CS>> {
        self(context, packet)
    }
}

pub struct FixedDelay<D> {
    pub delay: D,
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<CS, S, C, M>
    for FixedDelay<Duration<CS>>
{
    fn route(&mut self, _: &DeliveryContext<CS, S, C, M>, _: &Packet<S, C>) -> Fate<Duration<CS>> {
        Fate::Delay(self.delay)
    }
}

pub struct StableDelay;

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<CS, S, C, M>
    for StableDelay
{
    fn route(
        &mut self,
        context: &DeliveryContext<CS, S, C, M>,
        _: &Packet<S, C>,
    ) -> Fate<Duration<CS>> {
        Fate::Delay(context.state.stable_net_delay())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Proposal,
    Vote,
    Wish,
    Status,
    Tc,
    Qc,
    Sync,
}

impl<S: Scheme, C: Command> Packet<'_, S, C> {
    pub fn from(&self) -> Option<NodeID> {
        match self.payload {
            Payload::Message { from, .. } => Some(from),
            Payload::Sync { .. } => None,
        }
    }

    pub fn kind(&self) -> Kind {
        match self.payload {
            Payload::Message { msg, .. } => match msg {
                ProtocolMessage::ProposalMsg(_) => Kind::Proposal,
                ProtocolMessage::VoteMsg(_) => Kind::Vote,
                ProtocolMessage::WishMsg(_) => Kind::Wish,
                ProtocolMessage::StatusMsg { .. } => Kind::Status,
                ProtocolMessage::TCMsg(_) => Kind::Tc,
                ProtocolMessage::QCMsg(_) => Kind::Qc,
            },
            Payload::Sync { .. } => Kind::Sync,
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

pub fn fixed(delay: u64) -> FixedDelay<u64> {
    FixedDelay { delay }
}

pub struct Uniform {
    lo: u64,
    hi: u64,
    rng: Randomness,
}

pub fn uniform(lo: u64, hi: u64, rng: Randomness) -> Uniform {
    Uniform { lo, hi, rng }
}

impl<S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<VirtualClock, S, C, M> for Uniform {
    fn route(&mut self, _: &Ctx<S, C, M>, _: &Packet<S, C>) -> Fate<u64> {
        Fate::Delay(self.rng.range(self.lo, self.hi))
    }
}

pub struct UntilGst<P> {
    gst: u64,
    delta: u64,
    before: P,
}

pub fn until_gst<P>(gst: u64, delta: u64, before: P) -> UntilGst<P> {
    UntilGst { gst, delta, before }
}

impl<S: Scheme, C: Command, M: Mempool<C>, P: DeliveryPolicy<VirtualClock, S, C, M>>
    DeliveryPolicy<VirtualClock, S, C, M> for UntilGst<P>
{
    fn route(&mut self, context: &Ctx<S, C, M>, packet: &Packet<S, C>) -> Fate<u64> {
        if context.now >= self.gst {
            return Fate::Delay(self.delta);
        }
        let cap = self.gst + self.delta - context.now;
        match self.before.route(context, packet) {
            Fate::Delay(delay) => Fate::Delay(delay.min(cap)),
            Fate::Drop => Fate::Delay(cap),
        }
    }
}

pub struct Partition {
    groups: Vec<BTreeSet<NodeID>>,
    heal: u64,
    delay: u64,
}

pub fn partition<const N: usize>(groups: [&[u32]; N], heal: u64, delay: u64) -> Partition {
    Partition {
        groups: groups
            .iter()
            .map(|group| group.iter().copied().map(NodeID::from).collect())
            .collect(),
        heal,
        delay,
    }
}

pub fn isolate_node_from_all(node: u32, heal: u64, delay: u64) -> Partition {
    partition([&[node]], heal, delay)
}

impl Partition {
    fn group_of(&self, id: NodeID) -> Option<usize> {
        self.groups.iter().position(|group| group.contains(&id))
    }
}

impl<S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<VirtualClock, S, C, M> for Partition {
    fn route(&mut self, context: &Ctx<S, C, M>, packet: &Packet<S, C>) -> Fate<u64> {
        let split = packet
            .from()
            .is_some_and(|from| self.group_of(from) != self.group_of(packet.to));
        if split && context.now < self.heal {
            Fate::Delay(self.heal - context.now + self.delay)
        } else {
            Fate::Delay(self.delay)
        }
    }
}

pub struct When<F, A, B> {
    pred: F,
    then: A,
    otherwise: B,
}

pub fn when<S: Scheme, C: Command, M: Mempool<C>, F, A, B>(
    pred: F,
    then: A,
    otherwise: B,
) -> When<F, A, B>
where
    F: FnMut(&Ctx<S, C, M>, &Packet<S, C>) -> bool,
{
    When {
        pred,
        then,
        otherwise,
    }
}

impl<S: Scheme, C: Command, M: Mempool<C>, F, A, B> DeliveryPolicy<VirtualClock, S, C, M>
    for When<F, A, B>
where
    F: FnMut(&Ctx<S, C, M>, &Packet<S, C>) -> bool,
    A: DeliveryPolicy<VirtualClock, S, C, M>,
    B: DeliveryPolicy<VirtualClock, S, C, M>,
{
    fn route(&mut self, context: &Ctx<S, C, M>, packet: &Packet<S, C>) -> Fate<u64> {
        if (self.pred)(context, packet) {
            self.then.route(context, packet)
        } else {
            self.otherwise.route(context, packet)
        }
    }
}

pub struct Lossy<P> {
    percent: u64,
    rng: Randomness,
    inner: P,
}

pub fn lossy<P>(percent: u64, rng: Randomness, inner: P) -> Lossy<P> {
    Lossy {
        percent,
        rng,
        inner,
    }
}

impl<S: Scheme, C: Command, M: Mempool<C>, P: DeliveryPolicy<VirtualClock, S, C, M>>
    DeliveryPolicy<VirtualClock, S, C, M> for Lossy<P>
{
    fn route(&mut self, context: &Ctx<S, C, M>, packet: &Packet<S, C>) -> Fate<u64> {
        if self.rng.chance(self.percent) {
            Fate::Drop
        } else {
            self.inner.route(context, packet)
        }
    }
}
