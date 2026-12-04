use crate::simulator::simulator::{Event, ManualClock};
use hotstuff_consensus::types::clock::ClockSource;
use hotstuff_types::node::NodeID;
use std::collections::{BTreeMap, VecDeque};

pub struct Timeline<CS: ClockSource> {
    queue: BTreeMap<CS::Clock, VecDeque<Event>>,
    clock: CS,
}

impl<CS: ClockSource> Timeline<CS> {
    pub fn new(clock: CS) -> Self {
        Self {
            queue: BTreeMap::new(),
            clock,
        }
    }

    pub fn clock(&self) -> &CS {
        &self.clock
    }

    pub fn now(&self) -> CS::Clock {
        self.clock.now()
    }

    pub fn add_event(&mut self, event: Event, fired_at: CS::Clock) {
        self.queue.entry(fired_at).or_default().push_back(event);
    }

    pub fn cancel_sync(&mut self, id: NodeID) {
        self.queue.retain(|_, events| {
            events
                .retain(|event| !matches!(event, Event::Synced { node_id, .. } if *node_id == id));
            !events.is_empty()
        });
    }

    pub fn next_time(&self) -> Option<CS::Clock> {
        self.queue.first_key_value().map(|(at, _)| *at)
    }

    pub fn pending(&self, at: CS::Clock) -> usize {
        self.queue.get(&at).map_or(0, VecDeque::len)
    }

    pub fn take(&mut self, at: CS::Clock, index: usize) -> Option<Event> {
        let bucket = self.queue.get_mut(&at)?;
        let event = bucket.remove(index);
        if bucket.is_empty() {
            self.queue.remove(&at);
        }
        event
    }
}

impl<CS: ManualClock> Timeline<CS> {
    pub fn advance_to(&mut self, time: CS::Clock) {
        assert!(time >= self.clock.now(), "time moved backwards");
        self.clock.set(time);
    }
}
