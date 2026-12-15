use crate::delivery::{DeliveryPolicy, StableDelay};
use crate::dsl::NodeSelector;
use crate::rng::Randomness;
use crate::types::{Context, GlobalState, NodeEffects, Replica, ReplicaID, no_effects};
use anyhow::{Result, ensure};
use hotstuff_consensus::executor::Effects;
use hotstuff_consensus::mocks::kv::MemoryKV;
use hotstuff_consensus::mocks::mempool::TestMempool;
use hotstuff_consensus::mocks::scheme::{TestCommand, TestScheme};
use hotstuff_consensus::protocol::sm::{StateMachine, StateMachineInput};
use hotstuff_consensus::protocol::traits;
use hotstuff_consensus::storage::kv_storage::KVStorage;
use hotstuff_consensus::types::block::Command;
use hotstuff_consensus::types::clock::ClockSource;
use hotstuff_consensus::types::mempool::Mempool;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

pub struct Adversary<
    CS: ClockSource,
    D: DeliveryPolicy<CS, S, C, M>,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    pub delivery: D,
    pub byzantine_nodes: BTreeSet<NodeID>,
    pub behaviors: BTreeMap<ReplicaID, Vec<ByzantineProxy<'static, CS, S, C, M>>>,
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
            behaviors: BTreeMap::new(),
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
            behaviors: self.behaviors,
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

    pub fn prepare_behaviors(
        &mut self,
        committee_size: u32,
        replica_ids: impl IntoIterator<Item = ReplicaID>,
        rng: &Randomness,
    ) -> Result<()> {
        if self.factories.is_empty() {
            return Ok(());
        }
        let replica_ids: Vec<_> = replica_ids.into_iter().collect();
        let byzantines: Vec<_> = self.byzantine_nodes.iter().copied().collect();
        let honest: Vec<_> = (0..committee_size)
            .map(NodeID::from)
            .filter(|id| !self.byzantine_nodes.contains(id))
            .collect();
        for mut factory in self.factories.drain(..) {
            let (candidates, method) = match factory.kind {
                BehaviorKind::Byzantine => (&byzantines, "byzantine_node"),
                BehaviorKind::Mutated => (&honest, "mutate_node"),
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
                for replica_id in replica_ids
                    .iter()
                    .copied()
                    .filter(|replica| replica.node_id == id)
                {
                    self.behaviors
                        .entry(replica_id)
                        .or_default()
                        .push((factory.constructor)());
                }
            }
        }
        Ok(())
    }
}

pub type Input<S = TestScheme, C = TestCommand> = StateMachineInput<S, C>;
pub type Behavior<'a, CS, S = TestScheme, C = TestCommand, M = TestMempool> = Box<
    dyn FnMut(&mut ByzantineContext<'_, CS, S, C, M>, Input<S, C>) -> Result<NodeEffects<CS, S, C>>
        + 'a,
>;

pub struct ByzantineProxy<
    'a,
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    pub name: &'static str,
    pub activate_when: Box<dyn FnMut(&Context<'_, CS, S, C, M>) -> bool + 'a>,
    pub behavior: Behavior<'a, CS, S, C, M>,
}

impl<'a, CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> ByzantineProxy<'a, CS, S, C, M> {
    pub fn new(
        name: &'static str,
        activate_when: impl FnMut(&Context<'_, CS, S, C, M>) -> bool + 'a,
        behavior: impl FnMut(
            &mut ByzantineContext<'_, CS, S, C, M>,
            Input<S, C>,
        ) -> Result<NodeEffects<CS, S, C>>
        + 'a,
    ) -> Self {
        Self {
            name,
            activate_when: Box::new(activate_when),
            behavior: Box::new(behavior),
        }
    }
}

pub fn chained_proxy<'a, CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>>(
    byzantines: Vec<&'a mut ByzantineProxy<'_, CS, S, C, M>>,
    mut on_behavior: impl FnMut(&'static str) + 'a,
) -> ByzantineProxy<'a, CS, S, C, M> {
    let mut activations = Vec::new();
    let mut behaviors = Vec::new();
    for node in byzantines {
        activations.push(&mut node.activate_when);
        behaviors.push((node.name, &mut node.behavior));
    }

    // Remember each predicate's result so stateful predicates run once per event.
    let active: Rc<Vec<Cell<bool>>> =
        Rc::new((0..activations.len()).map(|_| Cell::new(false)).collect());
    let activation_flags = Rc::clone(&active);
    let activate_when = move |cx: &Context<'_, CS, S, C, M>| -> bool {
        let mut any_active = false;
        for (activate, flag) in activations.iter_mut().zip(activation_flags.iter()) {
            let enabled = activate(cx);
            flag.set(enabled);
            any_active |= enabled;
        }
        any_active
    };

    let behavior = move |cx: &mut ByzantineContext<'_, CS, S, C, M>,
                         input: Input<S, C>|
          -> Result<NodeEffects<CS, S, C>> {
        let mut effects = Effects::new();
        for ((name, behavior), flag) in behaviors.iter_mut().zip(active.iter()) {
            if !flag.get() {
                continue;
            }
            on_behavior(name);
            let node_effects = behavior(cx, input.clone())?;
            effects.merge(node_effects);
        }
        Ok(effects)
    };

    ByzantineProxy::new("chained", activate_when, behavior)
}

pub struct ByzantineContext<
    'a,
    CS: ClockSource,
    S: Scheme = TestScheme,
    C: Command = TestCommand,
    M: Mempool<C> = TestMempool,
> {
    id: ReplicaID,
    replica: &'a mut Replica<CS, S, C, M>,
    state: &'a GlobalState<CS, S, C, M>,
    pub randomness: Randomness,
}

impl<'a, CS: ClockSource, S: Scheme, C: Command, M: Mempool<C>> ByzantineContext<'a, CS, S, C, M> {
    pub fn new(
        id: ReplicaID,
        replica: &'a mut Replica<CS, S, C, M>,
        state: &'a GlobalState<CS, S, C, M>,
        randomness: Randomness,
    ) -> Self {
        Self {
            id,
            replica,
            state,
            randomness,
        }
    }

    pub fn id(&self) -> NodeID {
        self.id.node_id
    }

    pub fn replica_id(&self) -> ReplicaID {
        self.id
    }

    pub fn state(&self) -> &'a GlobalState<CS, S, C, M> {
        self.state
    }

    pub fn storage(&self) -> &KVStorage<MemoryKV<Vec<u8>, Vec<u8>>> {
        self.replica.storage()
    }

    pub fn apply_as_honest(&mut self, input: Input<S, C>) -> Result<NodeEffects<CS, S, C>> {
        self.replica.push_front_input(input);
        Ok(self.replica.apply_next()?.unwrap_or_else(no_effects))
    }

    pub fn force_apply<
        CO: traits::Consensus<S>,
        PM: traits::Pacemaker<S, Clock = CS::Clock>,
        CL: traits::Collector<S>,
    >(
        &mut self,
        input: Input<S, C>,
        sm: &mut StateMachine<S, C, CO, PM, CL>,
    ) -> Result<NodeEffects<CS, S, C>> {
        Ok(self.replica.force_apply(input, sm)?)
    }
}
