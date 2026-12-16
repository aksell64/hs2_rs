use crate::dsl::VirtualClock;
use crate::rng::Randomness;
use crate::trace::replica;
use crate::types::{Duration, GlobalState, Packet, Payload, ReplicaID};
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestScheme};
use hotstuff_consensus::types::block::Command;
use hotstuff_consensus::types::clock::ClockSource;
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::collections::BTreeSet;

pub type Ctx<'a, S = TestScheme, C = TestCommand, M = TestMempool> =
    DeliveryContext<'a, VirtualClock, S, C, M>;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryDecision<D> {
    Delay(D),
    Drop,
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
    ) -> DeliveryDecision<Duration<CS>>;
}

impl<CS, S, C, M, F> DeliveryPolicy<CS, S, C, M> for F
where
    CS: ClockSource,
    S: Scheme,
    C: Command,
    M: Mempool<C>,
    F: FnMut(&DeliveryContext<CS, S, C, M>, &Packet<S, C>) -> DeliveryDecision<Duration<CS>>,
{
    fn route(
        &mut self,
        context: &DeliveryContext<CS, S, C, M>,
        packet: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<CS>> {
        self(context, packet)
    }
}

pub struct FixedDelay<D> {
    pub delay: D,
}

impl<CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<CS, S, C, M>
    for FixedDelay<Duration<CS>>
{
    fn route(
        &mut self,
        _: &DeliveryContext<CS, S, C, M>,
        _: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<CS>> {
        DeliveryDecision::Delay(self.delay)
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
    ) -> DeliveryDecision<Duration<CS>> {
        DeliveryDecision::Delay(context.state.stable_net_delay())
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
    fn route(
        &mut self,
        _: &Ctx<S, C, M>,
        _: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<VirtualClock>> {
        DeliveryDecision::Delay(self.rng.range(self.lo, self.hi))
    }
}

pub struct Lossy<P> {
    percent: u64,
    inner: P,
    rng: Randomness,
}

pub fn lossy<P>(percent: u64, inner: P, rng: Randomness) -> Lossy<P> {
    assert!(percent <= 100);
    Lossy {
        percent,
        inner,
        rng,
    }
}

impl<CS, S, C, M, P> DeliveryPolicy<CS, S, C, M> for Lossy<P>
where
    CS: ClockSource,
    S: Scheme,
    C: Command,
    M: Mempool<C>,
    P: DeliveryPolicy<CS, S, C, M>,
{
    fn route(
        &mut self,
        context: &DeliveryContext<CS, S, C, M>,
        packet: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<CS>> {
        if matches!(&packet.payload, Payload::Message { .. }) && self.rng.chance(self.percent) {
            DeliveryDecision::Drop
        } else {
            self.inner.route(context, packet)
        }
    }
}

pub struct HoldUntil {
    until: u64,
    delay: u64,
}

pub fn hold_until(until: u64, delay: u64) -> HoldUntil {
    HoldUntil { until, delay }
}

impl<S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<VirtualClock, S, C, M> for HoldUntil {
    fn route(
        &mut self,
        context: &Ctx<S, C, M>,
        _: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<VirtualClock>> {
        DeliveryDecision::Delay(self.until.saturating_sub(context.now) + self.delay)
    }
}

pub struct UntilGst<P> {
    gst: u64,
    delta: u64,
    before: P,
    rng: Randomness,
}

pub fn until_gst<P>(gst: u64, delta: u64, before: P, rng: Randomness) -> UntilGst<P> {
    assert!(delta > 0);
    UntilGst {
        gst,
        delta,
        before,
        rng,
    }
}

impl<S: Scheme, C: Command, M: Mempool<C>, P: DeliveryPolicy<VirtualClock, S, C, M>>
    DeliveryPolicy<VirtualClock, S, C, M> for UntilGst<P>
{
    fn route(
        &mut self,
        context: &Ctx<S, C, M>,
        packet: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<VirtualClock>> {
        if context.now >= self.gst {
            return DeliveryDecision::Delay(self.rng.range(1, self.delta));
        }
        let cap = self.gst + self.delta - context.now;
        match self.before.route(context, packet) {
            DeliveryDecision::Delay(delay) => DeliveryDecision::Delay(delay.min(cap)),
            DeliveryDecision::Drop => DeliveryDecision::Drop,
        }
    }
}

pub struct Chaos {
    phases: Vec<NetworkPhase>,
}

pub struct NetworkPhase {
    pub start: u64,
    pub end: u64,
    policy: NetworkPolicy,
}

enum NetworkPolicy {
    Fixed(FixedDelay<u64>),
    Uniform(Uniform),
    Partition(Partition),
    HoldUntil(HoldUntil),
}

pub fn chaos(
    gst: u64,
    delta: u64,
    phase_count: u32,
    replicas: impl IntoIterator<Item = ReplicaID>,
    rng: Randomness,
) -> Chaos {
    assert!(delta > 0);
    assert!(phase_count > 0 && u64::from(phase_count) <= gst);
    let max_delay = delta.checked_mul(100).expect("network delay overflow");
    assert!(
        gst.checked_add(max_delay).is_some(),
        "GST deadline overflow"
    );
    let replicas: Vec<_> = replicas
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let count = u32::try_from(replicas.len()).expect("too many replicas");
    assert!(count >= 2, "chaos requires at least two replicas");
    let mut boundaries = BTreeSet::from([0, gst]);
    while boundaries.len() < phase_count as usize + 1 {
        boundaries.insert(rng.range(1, gst - 1));
    }
    let boundaries: Vec<_> = boundaries.into_iter().collect();
    let mut phases = Vec::with_capacity(phase_count as usize);
    for interval in boundaries.windows(2) {
        let (start, end) = (interval[0], interval[1]);
        let delay = rng.range(1, delta);
        let policy = match rng.range(0, 4) {
            0 => NetworkPolicy::Fixed(fixed(rng.range(1, max_delay))),
            1 => {
                let lo = rng.range(1, max_delay);
                let hi = rng.range(lo, max_delay);
                NetworkPolicy::Uniform(uniform(lo, hi, rng.clone()))
            }
            2 => {
                let group_count = rng.range(2, u64::from(count)) as usize;
                let mut groups = vec![BTreeSet::new(); group_count];
                for (i, index) in rng.sample_exact(count, count).into_iter().enumerate() {
                    let group = if i < group_count {
                        i
                    } else {
                        rng.range(0, group_count as u64 - 1) as usize
                    };
                    groups[group].insert(replicas[index as usize]);
                }
                NetworkPolicy::Partition(Partition {
                    groups,
                    heal: rng.range(start, end - 1),
                    delay,
                })
            }
            3 => {
                let isolated_count = rng.range(1, u64::from(count - 1)) as u32;
                let isolated = rng
                    .sample_exact(count, isolated_count)
                    .into_iter()
                    .map(|index| replicas[index as usize])
                    .collect();
                NetworkPolicy::Partition(Partition {
                    groups: vec![isolated],
                    heal: rng.range(start, end - 1),
                    delay,
                })
            }
            _ => NetworkPolicy::HoldUntil(hold_until(rng.range(start, end - 1), delay)),
        };
        phases.push(NetworkPhase { start, end, policy });
    }
    Chaos { phases }
}

impl NetworkPhase {
    pub fn label(&self) -> String {
        let nodes = |ids: &BTreeSet<ReplicaID>| {
            ids.iter()
                .map(|id| replica(*id))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let policy = match &self.policy {
            NetworkPolicy::Fixed(policy) => format!("fixed delay = {}", policy.delay),
            NetworkPolicy::Uniform(policy) => format!("uniform {}..={}", policy.lo, policy.hi),
            NetworkPolicy::Partition(policy) => {
                let groups = if policy.groups.len() == 1 {
                    format!("isolate [{}]", nodes(&policy.groups[0]))
                } else {
                    format!(
                        "partition {}",
                        policy
                            .groups
                            .iter()
                            .map(|group| format!("[{}]", nodes(group)))
                            .collect::<Vec<_>>()
                            .join(" | ")
                    )
                };
                format!("{groups}, heal = {}, delay = {}", policy.heal, policy.delay)
            }
            NetworkPolicy::HoldUntil(policy) => {
                format!("hold until {}, delay = {}", policy.until, policy.delay)
            }
        };
        format!("network {policy}, t{}..t{}", self.start, self.end)
    }
}

impl Chaos {
    pub fn phases(&self) -> &[NetworkPhase] {
        &self.phases
    }
}

impl<S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<VirtualClock, S, C, M> for Chaos {
    fn route(
        &mut self,
        context: &Ctx<S, C, M>,
        packet: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<VirtualClock>> {
        let index = self
            .phases
            .partition_point(|phase| phase.start <= context.now)
            - 1;
        match &mut self.phases[index].policy {
            NetworkPolicy::Fixed(policy) => policy.route(context, packet),
            NetworkPolicy::Uniform(policy) => policy.route(context, packet),
            NetworkPolicy::Partition(policy) => policy.route(context, packet),
            NetworkPolicy::HoldUntil(policy) => policy.route(context, packet),
        }
    }
}

pub struct Partition {
    groups: Vec<BTreeSet<ReplicaID>>,
    heal: u64,
    delay: u64,
}

pub fn partition<const N: usize>(groups: [&[ReplicaID]; N], heal: u64, delay: u64) -> Partition {
    Partition {
        groups: groups
            .iter()
            .map(|group| group.iter().copied().collect())
            .collect(),
        heal,
        delay,
    }
}

pub fn isolate_node_from_all(node: u32, heal: u64, delay: u64) -> Partition {
    partition([&[ReplicaID::from(NodeID(node))]], heal, delay)
}

impl Partition {
    fn group_of(&self, id: ReplicaID) -> Option<usize> {
        self.groups.iter().position(|group| group.contains(&id))
    }
}

impl<S: Scheme, C: Command, M: Mempool<C>> DeliveryPolicy<VirtualClock, S, C, M> for Partition {
    fn route(
        &mut self,
        context: &Ctx<S, C, M>,
        packet: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<VirtualClock>> {
        let split = packet
            .from()
            .is_some_and(|from| self.group_of(from) != self.group_of(packet.to));
        if split && context.now < self.heal {
            DeliveryDecision::Delay(self.heal - context.now + self.delay)
        } else {
            DeliveryDecision::Delay(self.delay)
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
    fn route(
        &mut self,
        context: &Ctx<S, C, M>,
        packet: &Packet<S, C>,
    ) -> DeliveryDecision<Duration<VirtualClock>> {
        if (self.pred)(context, packet) {
            self.then.route(context, packet)
        } else {
            self.otherwise.route(context, packet)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::Setup;
    use hotstuff_consensus::mocks::genesis::genesis_config;
    use hotstuff_consensus::types::message::Message;

    #[test]
    fn lossy_is_seeded_and_respects_probability_bounds() -> anyhow::Result<()> {
        let sim = Setup::new(4).build()?;
        let context = DeliveryContext {
            now: 0,
            state: sim.state(),
        };
        let genesis = genesis_config::<_, TestCommand>(TestScheme { n: 4, id: None });
        let msg = Message::QCMsg(genesis.qc);
        let packet = Packet {
            to: ReplicaID::from(NodeID(1)),
            payload: Payload::Message {
                from: ReplicaID::from(NodeID(0)),
                msg: &msg,
            },
        };
        assert_eq!(
            lossy(0, fixed(7), Randomness::new(1)).route(&context, &packet),
            DeliveryDecision::Delay(7)
        );
        assert_eq!(
            lossy(100, fixed(7), Randomness::new(1)).route(&context, &packet),
            DeliveryDecision::Drop
        );

        let mut first = lossy(30, fixed(7), Randomness::new(42));
        let mut second = lossy(30, fixed(7), Randomness::new(42));
        let decisions: Vec<_> = (0..100).map(|_| first.route(&context, &packet)).collect();
        let replay: Vec<_> = (0..100).map(|_| second.route(&context, &packet)).collect();
        assert_eq!(decisions, replay);
        assert!(decisions.contains(&DeliveryDecision::Drop));
        assert!(decisions.contains(&DeliveryDecision::Delay(7)));
        Ok(())
    }

    #[test]
    fn until_gst_preserves_losses_before_gst_and_delivers_after() -> anyhow::Result<()> {
        let sim = Setup::new(4).build()?;
        let mut context = DeliveryContext {
            now: 99,
            state: sim.state(),
        };
        let genesis = genesis_config::<_, TestCommand>(TestScheme { n: 4, id: None });
        let digest = genesis.qc.block();
        let msg = Message::QCMsg(genesis.qc);
        let packet = Packet {
            to: ReplicaID::from(NodeID(1)),
            payload: Payload::Message {
                from: ReplicaID::from(NodeID(0)),
                msg: &msg,
            },
        };
        let sync = Packet {
            to: packet.to,
            payload: Payload::Sync { digest: &digest },
        };
        let mut delivery = until_gst(
            100,
            10,
            lossy(100, fixed(1_000), Randomness::new(1)),
            Randomness::new(2),
        );
        assert_eq!(delivery.route(&context, &packet), DeliveryDecision::Drop);
        assert_eq!(delivery.route(&context, &sync), DeliveryDecision::Delay(11));
        let mut reliable = until_gst(100, 10, fixed(1_000), Randomness::new(2));
        assert_eq!(
            reliable.route(&context, &packet),
            DeliveryDecision::Delay(11)
        );

        for now in 100..200 {
            context.now = now;
            for packet in [&packet, &sync] {
                assert!(matches!(
                    delivery.route(&context, packet),
                    DeliveryDecision::Delay(1..=10)
                ));
            }
        }
        Ok(())
    }
}
