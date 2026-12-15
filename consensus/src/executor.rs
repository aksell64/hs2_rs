use crate::protocol::collector::Collector;
use crate::protocol::consensus::Consensus;
use crate::protocol::leaders::LeaderPolicy;
use crate::protocol::pacemaker::Pacemaker;
use crate::protocol::sm::{StateMachine, StateMachineInput};
use crate::protocol::timeouts::TimeoutPolicy;
use crate::protocol::traits;
use crate::storage::staged::StagedStorage;
use crate::storage::{KVError, LastEffects, Storage, WriteStorage};
use crate::timer::service::TimerCommand;
use crate::timer::service::TimerCommand::SetEpochTimers;
use crate::types::block::{Block, Command};
use crate::types::clock::{Clock, ClockSource};
use crate::types::crypto::Notary;
use crate::types::genesis::{GenesisConfig, genesis_block};
use crate::types::mempool::Mempool;
use crate::types::message::Envelope;
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::collections::VecDeque;
use std::fmt::{self, Display};

#[derive(Debug)]
pub enum ExecutorError {
    Storage(KVError),
    InvalidGenesis,
    GenesisMismatch,
}

impl Display for ExecutorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(err) => write!(f, "storage failed: {err}"),
            Self::InvalidGenesis => {
                f.write_str("genesis config does not form a valid genesis block")
            }
            Self::GenesisMismatch => {
                f.write_str("the store belongs to another chain: genesis block is missing")
            }
        }
    }
}

impl std::error::Error for ExecutorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(err) => Some(err),
            Self::InvalidGenesis | Self::GenesisMismatch => None,
        }
    }
}

impl From<KVError> for ExecutorError {
    fn from(err: KVError) -> Self {
        Self::Storage(err)
    }
}

pub struct Effects<S: Scheme, C: Command, CL: Clock> {
    pub net: Vec<Envelope<S, C>>,
    pub timers: Vec<TimerCommand<CL>>,
    pub sync: Vec<S::Digest>,
    pub committed: Vec<Block<S, C>>,
}

impl<S: Scheme, C: Command, CL: Clock> From<&Effects<S, C, CL>> for LastEffects<S, C> {
    fn from(effects: &Effects<S, C, CL>) -> Self {
        Self {
            net: effects.net.clone(),
            sync: effects.sync.clone(),
            committed: effects.committed.clone(),
        }
    }
}

impl<S: Scheme, C: Command, CL: Clock> From<LastEffects<S, C>> for Effects<S, C, CL> {
    fn from(effects: LastEffects<S, C>) -> Self {
        Self {
            net: effects.net,
            timers: Vec::new(),
            sync: effects.sync,
            committed: effects.committed,
        }
    }
}

impl<S: Scheme, C: Command, CL: Clock> Effects<S, C, CL> {
    pub fn new() -> Self {
        Self {
            net: Vec::default(),
            timers: Vec::default(),
            sync: Vec::default(),
            committed: Vec::default(),
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.net.extend(other.net);
        self.timers.extend(other.timers);
        self.sync.extend(other.sync);
        self.committed.extend(other.committed);
    }
}

pub struct Executor<
    S: Scheme,
    C: Command,
    DB: Storage<S, C>,
    M: Mempool<C>,
    TP: TimeoutPolicy<CS::Clock>,
    CS: ClockSource,
    LP: LeaderPolicy,
> {
    sm: StateMachine<S, C, Consensus<S>, Pacemaker<S, TP, CS::Clock, LP>, Collector<S>>,
    queue: VecDeque<StateMachineInput<S, C>>,
    db: DB,
    mempool: M,
    source: CS,
}

impl<
    S: Scheme,
    C: Command,
    DB: Storage<S, C>,
    M: Mempool<C>,
    TP: TimeoutPolicy<CS::Clock>,
    CS: ClockSource,
    LP: LeaderPolicy,
> Executor<S, C, DB, M, TP, CS, LP>
{
    pub fn new(
        notary: Notary<S>,
        mut db: DB,
        mempool: M,
        node_id: NodeID,
        source: CS,
        timeouts: TP,
        leaders: LP,
        genesis: GenesisConfig<S, C>,
    ) -> Result<(Self, Effects<S, C, CS::Clock>), ExecutorError> {
        let genesis_block = genesis_block(&notary, genesis).ok_or(ExecutorError::InvalidGenesis)?;
        let has_genesis = match db.get_high_qc() {
            Ok(_) if db.get_block_by_hash(&genesis_block.hash)?.is_some() => Ok(true),
            Ok(_) => Err(ExecutorError::GenesisMismatch),
            Err(KVError::Missing { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }?;

        if has_genesis {
            return Self::recovery(notary, db, mempool, node_id, source, timeouts, leaders);
        }

        Self::write_genesis(&mut db, genesis_block, &leaders)?;

        let sm = StateMachine::new(notary, node_id, timeouts, leaders);
        Ok((
            Self {
                sm,
                queue: VecDeque::from([StateMachineInput::ViewTimerFired(0)]),
                db,
                mempool,
                source,
            },
            Effects::new(),
        ))
    }

    pub fn recovery(
        notary: Notary<S>,
        db: DB,
        mut mempool: M,
        node_id: NodeID,
        source: CS,
        timeouts: TP,
        leaders: LP,
    ) -> Result<(Self, Effects<S, C, CS::Clock>), ExecutorError> {
        let mut effects = match db.get_last_effects()? {
            Some(last_effects) => last_effects.into(),
            None => Effects::new(),
        };

        let cur_view = db.get_cur_view()?;
        let cur_epoch_timeouts = timeouts.epoch_deadlines(
            leaders.epoch_start(cur_view),
            cur_view..=leaders.epoch_end(cur_view),
            source.now(),
        );

        effects.timers.push(SetEpochTimers(cur_epoch_timeouts));

        let mut queue = VecDeque::new();
        if let Some(view) = db.get_pending_proposal_view()? {
            queue.push_back(StateMachineInput::NewCmd {
                view,
                cmd: mempool.next_command(),
            });
        }
        let sm = StateMachine::new(notary, node_id, timeouts, leaders);
        Ok((
            Self {
                sm,
                queue,
                db,
                mempool,
                source,
            },
            effects,
        ))
    }

    pub fn add_command(&mut self, cmd: C) {
        self.mempool.add_command(cmd);
    }

    pub fn add_input_to_queue(&mut self, input: StateMachineInput<S, C>) {
        self.queue.push_back(input);
    }

    pub fn apply(&mut self) -> Result<Effects<S, C, CS::Clock>, ExecutorError> {
        if self.queue.is_empty() {
            return Ok(Effects::new());
        }

        let mut staged = StagedStorage::new(&self.db);
        let effects = Self::apply_state(
            &mut self.sm,
            &mut self.queue,
            &mut staged,
            &mut self.mempool,
            &self.source,
        )?;
        staged.update_last_effects(&LastEffects::from(&effects))?;
        let batch = staged.into_batch();
        self.db.commit_write_batch(batch)?;
        self.mempool
            .on_commands_commit(effects.committed.iter().map(|block| &block.cmd));
        Ok(effects)
    }

    fn apply_state<
        CO: traits::Consensus<S>,
        PM: traits::Pacemaker<S, Clock = CS::Clock>,
        CL: traits::Collector<S>,
    >(
        sm: &mut StateMachine<S, C, CO, PM, CL>,
        queue: &mut VecDeque<StateMachineInput<S, C>>,
        db: &mut StagedStorage<'_, S, C, DB>,
        mempool: &mut M,
        source: &CS,
    ) -> Result<Effects<S, C, CS::Clock>, ExecutorError> {
        let mut effects = Effects::new();
        while let Some(new_effects) = Self::process_next_input(sm, queue, db, mempool, source)? {
            effects.merge(new_effects);
        }
        Ok(effects)
    }

    fn process_next_input<
        CO: traits::Consensus<S>,
        PM: traits::Pacemaker<S, Clock = CS::Clock>,
        CL: traits::Collector<S>,
    >(
        sm: &mut StateMachine<S, C, CO, PM, CL>,
        queue: &mut VecDeque<StateMachineInput<S, C>>,
        db: &mut StagedStorage<'_, S, C, DB>,
        mempool: &mut M,
        source: &CS,
    ) -> Result<Option<Effects<S, C, CS::Clock>>, KVError> {
        let Some(input) = queue.pop_front() else {
            return Ok(None);
        };

        let result = sm.apply(db, source.now(), input)?;

        for input in result.replay {
            queue.push_front(input);
        }
        if let Some(view) = result.request_cmd {
            queue.push_front(StateMachineInput::NewCmd {
                view,
                cmd: mempool.next_command(),
            });
        }

        Ok(Some(Effects {
            net: result.net,
            timers: result.timers,
            sync: result.sync,
            committed: result.committed,
        }))
    }

    fn write_genesis(db: &mut DB, genesis: Block<S, C>, leaders: &LP) -> Result<(), KVError> {
        let mut batch = db.new_write_batch();
        batch.insert_block(&genesis)?;
        batch.commit_block(&genesis)?;
        batch.update_high_qc(genesis.justify.clone())?;
        batch.update_locked_qc(genesis.justify)?;
        batch.update_voted_view(0)?;
        batch.update_exec_height(genesis.height)?;
        batch.update_exec_hash(genesis.hash)?;
        batch.update_cur_view(0)?;
        batch.update_cur_leader(leaders.leader(0))?;
        batch.update_proposed_view(0)?;
        db.commit_write_batch(batch)
    }
}

#[cfg(any(test, feature = "testing"))]
impl<
    S: Scheme,
    C: Command,
    DB: Storage<S, C>,
    M: Mempool<C>,
    TP: TimeoutPolicy<CS::Clock>,
    CS: ClockSource,
    LP: LeaderPolicy,
> Executor<S, C, DB, M, TP, CS, LP>
{
    pub fn storage(&self) -> &DB {
        &self.db
    }

    pub fn storage_mut(&mut self) -> &mut DB {
        &mut self.db
    }

    pub fn into_storage(self) -> DB {
        self.db
    }

    pub fn pop_input(&mut self) -> Option<StateMachineInput<S, C>> {
        self.queue.pop_front()
    }

    pub fn push_front_input(&mut self, input: StateMachineInput<S, C>) {
        self.queue.push_front(input);
    }

    pub fn force_apply<
        CO: traits::Consensus<S>,
        PM: traits::Pacemaker<S, Clock = CS::Clock>,
        CL: traits::Collector<S>,
    >(
        &mut self,
        input: StateMachineInput<S, C>,
        sm: &mut StateMachine<S, C, CO, PM, CL>,
    ) -> Result<Effects<S, C, CS::Clock>, KVError> {
        self.queue.push_front(input);
        let mut staged = StagedStorage::new(&self.db);
        let effects = Self::process_next_input(
            sm,
            &mut self.queue,
            &mut staged,
            &mut self.mempool,
            &self.source,
        )?
        .unwrap_or_else(Effects::new);
        staged.update_last_effects(&LastEffects::from(&effects))?;
        let batch = staged.into_batch();
        self.db.commit_write_batch(batch)?;
        self.mempool
            .on_commands_commit(effects.committed.iter().map(|block| &block.cmd));
        Ok(effects)
    }

    pub fn apply_next(&mut self) -> Result<Option<Effects<S, C, CS::Clock>>, KVError> {
        let mut staged = StagedStorage::new(&self.db);
        let Some(effects) = Self::process_next_input(
            &mut self.sm,
            &mut self.queue,
            &mut staged,
            &mut self.mempool,
            &self.source,
        )?
        else {
            return Ok(None);
        };
        staged.update_last_effects(&LastEffects::from(&effects))?;
        let batch = staged.into_batch();
        self.db.commit_write_batch(batch)?;
        self.mempool
            .on_commands_commit(effects.committed.iter().map(|block| &block.cmd));
        Ok(Some(effects))
    }
}
