use crate::types::{Event, ManualClock, NetworkPacket, ReplicaID};
use hotstuff_consensus::types::clock::ClockSource;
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

    pub fn iter_packets_to(&self, replica_id: ReplicaID) -> impl Iterator<Item = &NetworkPacket> {
        self.queue
            .values()
            .flatten()
            .filter_map(move |event| match event {
                Event::Deliver { packet, .. } if packet.to == replica_id => Some(packet),
                _ => None,
            })
    }

    pub fn take_packet_to_by_index(
        &mut self,
        replica_id: ReplicaID,
        index: usize,
    ) -> Option<NetworkPacket> {
        let (at, event_index) = self
            .queue
            .iter()
            .flat_map(|(&at, events)| {
                events
                    .iter()
                    .enumerate()
                    .filter_map(move |(index, event)| match event {
                        Event::Deliver { packet, .. } if packet.to == replica_id => {
                            Some((at, index))
                        }
                        _ => None,
                    })
            })
            .nth(index)?;

        match self.take(at, event_index)? {
            Event::Deliver { packet, .. } => Some(packet),
            _ => None,
        }
    }

    pub fn start_time(&self, replica_id: ReplicaID) -> Option<CS::Clock> {
        self.queue.iter().find_map(|(&at, events)| {
            events
                .iter()
                .any(|event| matches!(event, Event::Start { replica_id: id } if *id == replica_id))
                .then_some(at)
        })
    }

    pub fn take_start(&mut self, replica_id: ReplicaID) -> Option<Event> {
        let mut starts = self.queue.iter().flat_map(|(&at, events)| {
            events
                .iter()
                .enumerate()
                .filter_map(move |(index, event)| match event {
                    Event::Start { replica_id: id } => (*id == replica_id).then_some((at, index)),
                    _ => None,
                })
        });

        let first = starts.next()?;
        assert!(
            starts.next().is_none(),
            "multiple Start events for {replica_id:?}"
        );

        let (at, event_index) = first;
        self.take(at, event_index)
    }

    pub fn cancel_sync(&mut self, id: ReplicaID) {
        self.queue.retain(|_, events| {
            events.retain(
                |event| !matches!(event, Event::Synced { replica_id, .. } if *replica_id == id),
            );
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
