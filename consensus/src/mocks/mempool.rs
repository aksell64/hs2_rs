use crate::mocks::scheme::TestCommand;
use crate::types::mempool::Mempool;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

pub struct TestMempool {
    next: u64,
    pending: VecDeque<TestCommand>,
}

impl TestMempool {
    pub fn new(first: u64) -> Self {
        Self {
            next: first,
            pending: VecDeque::new(),
        }
    }
}

impl Mempool<TestCommand> for TestMempool {
    fn add_command(&mut self, cmd: TestCommand) {
        self.pending.push_back(cmd);
    }

    fn next_command(&mut self) -> TestCommand {
        self.pending.pop_front().unwrap_or_else(|| {
            let cmd = TestCommand(self.next);
            self.next += 1;
            cmd
        })
    }

    fn on_commands_commit<'a>(&mut self, _: impl IntoIterator<Item = &'a TestCommand>)
    where
        TestCommand: 'a,
    {
    }
}

pub struct IncrementalMempool {
    next: Arc<Mutex<u64>>,
    pending: VecDeque<TestCommand>,
}

impl IncrementalMempool {
    pub fn shared(first: u64) -> Self {
        Self {
            next: Arc::new(Mutex::new(first)),
            pending: VecDeque::new(),
        }
    }

    pub fn for_node(&self) -> Self {
        Self {
            next: Arc::clone(&self.next),
            pending: VecDeque::new(),
        }
    }

    pub fn next_cmd(&self) -> u64 {
        *self
            .next
            .lock()
            .expect("incremental mempool counter poisoned")
    }
}

impl Mempool<TestCommand> for IncrementalMempool {
    fn add_command(&mut self, cmd: TestCommand) {
        self.pending.push_back(cmd);
    }

    fn next_command(&mut self) -> TestCommand {
        self.pending.pop_front().unwrap_or_else(|| {
            let mut next = self
                .next
                .lock()
                .expect("incremental mempool counter poisoned");
            let cmd = TestCommand(*next);
            *next = next.checked_add(1).expect("command space exhausted");
            cmd
        })
    }

    fn on_commands_commit<'a>(&mut self, _: impl IntoIterator<Item = &'a TestCommand>)
    where
        TestCommand: 'a,
    {
    }
}
