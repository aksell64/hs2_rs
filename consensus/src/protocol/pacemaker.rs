use crate::protocol::effects::{Effect, send_to, send_to_each};
use crate::protocol::leaders::LeaderPolicy;
use crate::protocol::timeouts::TimeoutPolicy;
use crate::storage::{KVError, ReadStorage, ReadWriteStorage};
use crate::timer::service::TimerCommand;
use crate::types::View;
use crate::types::block::Command;
use crate::types::certificate::{BlockQC, TimeoutQC};
use crate::types::clock::Clock;
use crate::types::crypto::Notary;
use crate::types::message::{Message, Recipient};
use crate::types::wish::Wish;
use codec::{Decode, Encode};
use hotstuff_crypto::sign::Scheme;
use hotstuff_types::node::NodeID;
use std::marker::PhantomData;

pub enum PacemakerInput<S: Scheme> {
    ReceivedQC(BlockQC<S>),
    ViewTimerExpired(View),
    LockTimerExpired(View),
    ReceivedTC(TimeoutQC<S>),
    ReceivedStatus(Status<S>),
}

#[derive(Encode, Decode)]
pub struct Status<S: Scheme> {
    pub sender: NodeID,
    pub qc: BlockQC<S>,
    pub view: View,
}

impl<S: Scheme> Clone for Status<S> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender,
            qc: self.qc.clone(),
            view: self.view,
        }
    }
}

pub enum PacemakerOutput {
    NoPacemakerOutput,
    ProposeNow(View),
    ViewAdvanced(View),
}

pub struct PacemakerResult<S: Scheme, C: Command, CL: Clock> {
    pub effects: Vec<Effect<S, C, CL>>,
    pub out: PacemakerOutput,
}

impl<S: Scheme, C: Command, CL: Clock> PacemakerResult<S, C, CL> {
    fn new(out: PacemakerOutput) -> Self {
        Self {
            effects: Vec::new(),
            out,
        }
    }

    fn with_effects(mut self, mut effects: Vec<Effect<S, C, CL>>) -> Self {
        effects.append(&mut self.effects);
        self.effects = effects;
        self
    }
}

pub struct Pacemaker<S: Scheme, TP: TimeoutPolicy<CL>, CL: Clock, LP: LeaderPolicy> {
    notary: Notary<S>,
    id: NodeID,
    _clock: PhantomData<CL>,
    policy: TP,
    leaders: LP,
}

type PacemakerApply<S, C, CL> = Result<PacemakerResult<S, C, CL>, KVError>;

impl<S: Scheme, TP: TimeoutPolicy<CL>, CL: Clock, LP: LeaderPolicy> Pacemaker<S, TP, CL, LP> {
    pub fn new(notary: Notary<S>, id: NodeID, policy: TP, leaders: LP) -> Self {
        Self {
            notary,
            id,
            _clock: PhantomData,
            policy,
            leaders,
        }
    }

    pub fn apply<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        event: PacemakerInput<S>,
    ) -> PacemakerApply<S, C, CL> {
        match event {
            PacemakerInput::ReceivedQC(qc) => self.process_qc(storage, now, qc),
            PacemakerInput::ViewTimerExpired(view) => self.on_timer_expired(storage, now, view),
            PacemakerInput::LockTimerExpired(view) => self.on_lock_timer_expired(storage, view),
            PacemakerInput::ReceivedTC(tc) => self.on_receive_tc(storage, now, tc),
            PacemakerInput::ReceivedStatus(status) => self.on_receive_status(storage, now, status),
        }
    }

    pub fn leader(&self, view: View) -> NodeID {
        self.leaders.leader(view)
    }

    pub fn is_leader(&self, view: View) -> bool {
        self.id == self.leader(view)
    }

    pub fn is_epoch_leader(&self, view: View) -> bool {
        self.leaders.epoch_leaders(view).contains(&self.id)
    }

    fn process_qc<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        qc: BlockQC<S>,
    ) -> PacemakerApply<S, C, CL> {
        if !self.notary.verify_qc(&qc) || qc.view() <= storage.get_high_qc()?.view() {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        storage.update_high_qc(qc.clone())?;
        if qc.view() >= storage.get_cur_view()? {
            let next_view = qc.view() + 1;
            let advanced = self.advance_view(storage, now, next_view)?;
            if self.leaders.is_epoch_start(next_view) {
                Ok(advanced.with_effects(vec![send_to(Recipient::All, Message::QCMsg(qc))]))
            } else {
                Ok(advanced)
            }
        } else {
            Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput))
        }
    }

    fn advance_view<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        view: View,
    ) -> PacemakerApply<S, C, CL> {
        let previous = storage.get_cur_view()?;
        if view <= previous {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        storage.update_cur_view(view)?;
        storage.update_cur_leader(self.leader(view))?;
        storage.clear_statuses(previous)?;
        let mut timers = vec![
            Effect::Timer(TimerCommand::ClearLockTimer(previous)),
            Effect::Timer(TimerCommand::ClearViewTimersBelow(view)),
        ];
        let epoch = self.leaders.epoch_of(view);
        if storage.get_scheduled_epoch()? < Some(epoch) {
            storage.update_scheduled_epoch(epoch)?;
            let deadlines = self.policy.epoch_deadlines(
                self.leaders.epoch_start(view),
                view..=self.leaders.epoch_end(view),
                now,
            );
            timers.push(Effect::Timer(TimerCommand::SetEpochTimers(deadlines)));
        }
        let entered = self.enter_view(storage, view, now)?;
        Ok(entered.with_effects(timers))
    }

    fn enter_view<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        view: View,
        now: CL,
    ) -> PacemakerApply<S, C, CL> {
        if view != storage.get_cur_view()? {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        let high_qc = storage.get_high_qc()?;
        let has_previous_qc = high_qc.view() + 1 == view;
        if self.is_leader(view) {
            if self.can_propose(storage, view)? {
                return Ok(PacemakerResult::new(PacemakerOutput::ProposeNow(view)));
            }
            storage.insert_status(self.id, view)?;
            let lock = self.policy.lock_deadline(view, now);
            let lock_timer = Effect::Timer(TimerCommand::SetLockTimer(lock));
            return Ok(PacemakerResult::new(PacemakerOutput::ViewAdvanced(view))
                .with_effects(vec![lock_timer]));
        }
        if has_previous_qc {
            return Ok(PacemakerResult::new(PacemakerOutput::ViewAdvanced(view)));
        }
        let status = send_to(
            Recipient::Node(self.leader(view)),
            Message::StatusMsg { qc: high_qc, view },
        );
        Ok(PacemakerResult::new(PacemakerOutput::ViewAdvanced(view)).with_effects(vec![status]))
    }

    pub fn can_propose<C: Command, DB: ReadStorage<S, C>>(
        &self,
        storage: &DB,
        view: View,
    ) -> Result<bool, KVError> {
        Ok(view == storage.get_cur_view()?
            && self.is_leader(view)
            && (storage.get_high_qc()?.view() + 1 == view || storage.get_lock_expired()? == view))
    }

    fn on_lock_timer_expired<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        view: View,
    ) -> PacemakerApply<S, C, CL> {
        if view != storage.get_cur_view()? || !self.is_leader(view) {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        storage.update_lock_expired(view)?;
        Ok(PacemakerResult::new(PacemakerOutput::ProposeNow(view)))
    }

    fn on_timer_expired<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        view: View,
    ) -> PacemakerApply<S, C, CL> {
        if view != storage.get_cur_view()? {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        let next = view + 1;
        if !self.leaders.is_epoch_start(next) {
            return self.advance_view(storage, now, next);
        }
        if storage.exists_wish(next)? {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        storage.insert_wish(next)?;
        let Some(wish) = self.notary.sign(Wish { view: next }) else {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        };

        let wishes = send_to_each(self.leaders.epoch_leaders(next), || {
            Message::WishMsg(wish.clone())
        });
        Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput).with_effects(wishes))
    }

    fn on_receive_tc<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        tc: TimeoutQC<S>,
    ) -> PacemakerApply<S, C, CL> {
        if !self.notary.verify_qc(&tc) || storage.exists_relayed_tc(tc.view())? {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        storage.insert_relayed_tc(tc.view())?;
        let leaders = self.leaders.epoch_leaders(tc.view());
        let relay = if leaders.contains(&self.id) {
            vec![send_to(Recipient::All, Message::TCMsg(tc.clone()))]
        } else {
            send_to_each(leaders, || Message::TCMsg(tc.clone()))
        };
        let advanced = self.advance_view(storage, now, tc.view())?;
        Ok(advanced.with_effects(relay))
    }

    fn on_receive_status<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        status: Status<S>,
    ) -> PacemakerApply<S, C, CL> {
        if !self.is_leader(status.view) || !self.notary.verify_qc(&status.qc) {
            return Ok(PacemakerResult::new(PacemakerOutput::NoPacemakerOutput));
        }
        let result = self.process_qc(storage, now, status.qc)?;
        if status.view == storage.get_cur_view()? {
            storage.insert_status(status.sender, status.view)?;
        }
        Ok(result)
    }
}

impl<S: Scheme, TP: TimeoutPolicy<CL>, CL: Clock, LP: LeaderPolicy>
    crate::protocol::traits::Pacemaker<S> for Pacemaker<S, TP, CL, LP>
{
    type Clock = CL;

    fn apply<C: Command, DB: ReadWriteStorage<S, C>>(
        &mut self,
        storage: &mut DB,
        now: CL,
        event: PacemakerInput<S>,
    ) -> PacemakerApply<S, C, Self::Clock> {
        Pacemaker::apply(self, storage, now, event)
    }

    fn leader(&self, view: View) -> NodeID {
        Pacemaker::leader(self, view)
    }

    fn is_leader(&self, view: View) -> bool {
        Pacemaker::is_leader(self, view)
    }

    fn is_epoch_leader(&self, view: View) -> bool {
        Pacemaker::is_epoch_leader(self, view)
    }
}
