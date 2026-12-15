use crate::blocksync::service::BlockSyncService;
use crate::network::network::{Network, NetworkEvent, Packet, SendError};
use crate::protocol::sm::StateMachineInput;
use crate::protocol::sm::StateMachineInput::BlockSynced;
use crate::protocol::leaders::LeaderPolicy;
use crate::protocol::timeouts::TimeoutPolicy;
use crate::executor::{Effects, Executor, ExecutorError};
use crate::storage::Storage;
use crate::timer::service::{TimerCommand, TimerEvent, TimerService};
use crate::types::block::Command;
use crate::types::clock::ClockSource;
use crate::types::crypto::Notary;
use crate::types::genesis::GenesisConfig;
use crate::types::mempool::Mempool;
use crate::types::message::{Envelope, Message, Recipient};
use crate::types::output::Output;
use codec::{DecodeAll, Encode};
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct Client<C> {
    tx: mpsc::UnboundedSender<C>,
}

impl<C> Client<C> {
    pub fn propose(&self, cmd: C) {
        let _ = self.tx.send(cmd);
    }
}

pub struct Node<
    S: Scheme,
    C: Command,
    N: Network,
    B: BlockSyncService<S, C>,
    T: TimerService<CS::Clock>,
    DB: Storage<S, C>,
    M: Mempool<C>,
    TP: TimeoutPolicy<CS::Clock>,
    CS: ClockSource,
    LP: LeaderPolicy,
    O: Output<S, C>,
> {
    network: N,
    blocksync: B,
    timers: T,
    executor: Executor<S, C, DB, M, TP, CS, LP>,
    out: O,
    cmd_ch: mpsc::UnboundedReceiver<C>,
}

impl<
    S: Scheme,
    C: Command,
    N: Network,
    B: BlockSyncService<S, C>,
    T: TimerService<CS::Clock>,
    DB: Storage<S, C>,
    M: Mempool<C>,
    TP: TimeoutPolicy<CS::Clock>,
    CS: ClockSource,
    LP: LeaderPolicy,
    O: Output<S, C>,
> Node<S, C, N, B, T, DB, M, TP, CS, LP, O>
{
    pub fn new(
        scheme: S,
        network: N,
        blocksync: B,
        timers: T,
        db: DB,
        mempool: M,
        timeouts: TP,
        source: CS,
        leaders: LP,
        out: O,
        genesis: GenesisConfig<S, C>,
        node_id: NodeID,
    ) -> Result<(Self, Client<C>), ExecutorError> {
        let notary = Notary::new(Arc::new(scheme));
        let (executor, effects) = Executor::new(
            notary, db, mempool, node_id, source, timeouts, leaders, genesis,
        )?;
        let (cmd_tx, cmd_rc) = mpsc::unbounded_channel();

        let mut node = Node {
            network,
            blocksync,
            timers,
            executor,
            out,
            cmd_ch: cmd_rc,
        };

        node.execute_effects(effects);

        Ok((node, Client { tx: cmd_tx }))
    }

    pub async fn run(mut self) -> Result<(), ExecutorError> {
        loop {
            let effects = self.executor.apply()?;
            self.execute_effects(effects);

            tokio::select! {
                Some(cmd) = self.cmd_ch.recv() => {
                   self.executor.add_command(cmd);
                }

                branch = self.blocksync.next_branch() => {
                    for block in branch {
                        self.executor.add_input_to_queue(BlockSynced(block))
                    }
                },

                Some(event) = self.network.next() => match event {
                    NetworkEvent::Packet(Packet { from, bytes, .. }) => {
                        if let Ok(msg) = Message::<S, C>::decode_all(&mut &bytes[..]) {
                            self.executor.add_input_to_queue(msg.into_input(from));
                        }
                    }
                },

                event = self.timers.next_event() => match event {
                    TimerEvent::LockTimeout(view) => {
                        self.executor.add_input_to_queue(StateMachineInput::LockTimerFired(view));
                    },
                    TimerEvent::ViewTimeout(view) => {
                        self.executor.add_input_to_queue(StateMachineInput::ViewTimerFired(view));
                    }
                }
            }
        }
    }

    fn execute_effects(&mut self, effects: Effects<S, C, CS::Clock>) {
        for envelope in effects.net {
            let _ = send_envelope(envelope, &mut self.network);
        }
        for command in effects.timers {
            self.process_timer_command(command);
        }
        for missing in effects.sync {
            self.blocksync.request_block(missing);
        }
        for block in effects.committed {
            self.out.on_committed(block);
        }
    }

    fn process_timer_command(&mut self, command: TimerCommand<CS::Clock>) {
        match command {
            TimerCommand::SetEpochTimers(epoch) => self.timers.set_epoch_timers(epoch),
            TimerCommand::SetLockTimer(lock) => self.timers.set_lock_timer(lock),
            TimerCommand::ClearLockTimer(view) => self.timers.stop_lock_timer(view),
            TimerCommand::ClearViewTimersBelow(view) => self.timers.stop_view_timers_below(view),
        }
    }
}

fn send_envelope<S: Scheme, C: Command, N: Network>(
    env: Envelope<S, C>,
    net: &mut N,
) -> Result<(), SendError> {
    match env.to {
        Recipient::All => net.broadcast(env.msg.encode().into()),
        Recipient::Node(node_id) => net.send(env.msg.encode().into(), node_id),
    }
}
