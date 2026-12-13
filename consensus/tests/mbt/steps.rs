use crate::adapter::Adapter;
use crate::projection::{Spec, SpecPacket};
use hotstuff_types::node::NodeID;
use quint_connect::{Driver, Result, Step, switch};

pub struct StepRun {
    adapter: Adapter,
}

impl StepRun {
    pub fn new(committee_size: u32, faulty: impl IntoIterator<Item = u32>) -> Self {
        Self {
            adapter: Adapter::new(committee_size, faulty.into_iter().map(NodeID).collect()),
        }
    }
}

impl AsRef<Adapter> for StepRun {
    fn as_ref(&self) -> &Adapter {
        &self.adapter
    }
}

impl Driver for StepRun {
    type State = Spec;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => self.adapter.init()?,
            apply_step(id: u32, packet_index: usize) => self.adapter.apply_step(id, packet_index)?,
            fire_view_timer(id: u32) => self.adapter.fire_view_timer(id)?,
            fire_lock_timer(id: u32) => self.adapter.fire_lock_timer(id)?,
            deliver_faulty(id: u32, packet: SpecPacket) => self.adapter.deliver_faulty(id, packet)?,
            synchronize_node(id: u32) => self.adapter.synchronize_node(id)?,
        })
    }
}

pub struct StepStabilizedRun {
    adapter: Adapter,
}

impl StepStabilizedRun {
    pub fn new(committee_size: u32, faulty: impl IntoIterator<Item = u32>) -> Self {
        Self {
            adapter: Adapter::new(committee_size, faulty.into_iter().map(NodeID).collect()),
        }
    }
}

impl AsRef<Adapter> for StepStabilizedRun {
    fn as_ref(&self) -> &Adapter {
        &self.adapter
    }
}

impl Driver for StepStabilizedRun {
    type State = Spec;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => self.adapter.init()?,
            apply_step(id: u32, packet_index: usize) => self.adapter.apply_step(id, packet_index)?,
            fire_view_timer(id: u32) => self.adapter.fire_view_timer(id)?,
            fire_lock_timer(id: u32) => self.adapter.fire_lock_timer(id)?,
            deliver_faulty(id: u32, packet: SpecPacket) => self.adapter.deliver_faulty(id, packet)?,
            synchronize_node(id: u32) => self.adapter.synchronize_node(id)?,
        })
    }
}

pub struct StepStabilizedHonestRun {
    adapter: Adapter,
}

impl StepStabilizedHonestRun {
    pub fn new(committee_size: u32, faulty: impl IntoIterator<Item = u32>) -> Self {
        Self {
            adapter: Adapter::new(committee_size, faulty.into_iter().map(NodeID).collect()),
        }
    }
}

impl AsRef<Adapter> for StepStabilizedHonestRun {
    fn as_ref(&self) -> &Adapter {
        &self.adapter
    }
}

impl Driver for StepStabilizedHonestRun {
    type State = Spec;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => self.adapter.init()?,
            apply_step(id: u32, packet_index: usize) => self.adapter.apply_step(id, packet_index)?,
            synchronize_node(id: u32) => self.adapter.synchronize_node(id)?,
        })
    }
}
