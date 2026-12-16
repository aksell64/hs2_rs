use crate::types::ReplicaID;
use crate::viewer::{self, ViewerTrace};
use hotstuff_consensus::executor::Effects;
use hotstuff_consensus::mocks::scheme::TestDigest;
use hotstuff_consensus::timer::service::TimerCommand;
use hotstuff_consensus::types::EpochTimeouts;
use hotstuff_consensus::types::View;
use hotstuff_consensus::types::block::Command;
use hotstuff_consensus::types::clock::Clock;
use hotstuff_consensus::types::message::{Message as ProtocolMessage, Recipient};
use hotstuff_crypto::sign::{Digest, Scheme};
use hotstuff_types::node::NodeID;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

const TRACE_DIR: &str = concat!(env!("CARGO_TARGET_TMPDIR"), "/traces");
const LANES_HEADER: &str = "## Lanes";

thread_local! {
    static NAME: Cell<Option<&'static str>> = const { Cell::new(None) };
    static RUNS: RefCell<BTreeMap<String, usize>> = const { RefCell::new(BTreeMap::new()) };
    static LAST: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

pub fn with_name<T>(name: &'static str, run: impl FnOnce() -> T) -> T {
    struct RestoreName(Option<&'static str>);

    impl Drop for RestoreName {
        fn drop(&mut self) {
            NAME.set(self.0);
        }
    }

    let _restore = RestoreName(NAME.replace(Some(name)));
    run()
}

pub struct Trace<D: Digest = TestDigest> {
    path: PathBuf,
    head: String,
    notes: Vec<String>,
    lanes: Lanes<D>,
    pub viewer: ViewerTrace<D>,
}

#[derive(PartialEq)]
pub struct Snapshot {
    pub view: View,
    pub high_qc: View,
    pub locked: View,
    pub exec: u64,
    pub proposed: bool,
    pub missing_high_qc_block: bool,
}

impl Snapshot {
    fn describe(&self, prev: Option<&Snapshot>) -> String {
        let was = |prefix: &str, new: u64, get: fn(&Snapshot) -> u64| match prev.map(get) {
            Some(old) if old != new => format!(" (old {prefix}{old})"),
            _ => String::new(),
        };
        let mut line = format!(
            "v{}{} · hqc {}{} · lock {}{} · exec {}{}",
            self.view,
            was("v", self.view, |s| s.view),
            self.high_qc,
            was("", self.high_qc, |s| s.high_qc),
            self.locked,
            was("", self.locked, |s| s.locked),
            self.exec,
            was("", self.exec, |s| s.exec),
        );
        if self.proposed {
            line.push_str(" · proposed");
        }
        if self.missing_high_qc_block {
            line.push_str(" · ⚠ hqc block missing");
        } else if prev.is_some_and(|s| s.missing_high_qc_block) {
            line.push_str(" · hqc block present");
        }
        line
    }
}

impl<D: Digest> Trace<D> {
    pub fn create(
        setup: &str,
        n: u32,
        seed: u64,
        crashed: &BTreeSet<ReplicaID>,
    ) -> io::Result<Self> {
        let thread = std::thread::current();
        let test = NAME
            .get()
            .or_else(|| thread.name())
            .and_then(|name| name.rsplit("::").next())
            .unwrap_or("trace");
        let name = format!("{test}-{seed}");
        let run = RUNS.with_borrow_mut(|runs| {
            let count = runs.entry(name.clone()).or_insert(0);
            *count += 1;
            *count - 1
        });
        let title = match run {
            0 => name,
            run => format!("{name}-{run}"),
        };
        fs::create_dir_all(TRACE_DIR)?;
        let path = PathBuf::from(TRACE_DIR).join(format!("{title}.md"));
        eprintln!("trace: {}", path.display());
        LAST.set(Some(path.clone()));
        Ok(Self {
            path,
            head: format!("# {title}\n\n{setup}\n\n"),
            notes: Vec::new(),
            lanes: Lanes::new(n),
            viewer: ViewerTrace::new(&title, setup, n, crashed),
        })
    }

    pub fn register_replicas(&mut self, replicas: impl IntoIterator<Item = ReplicaID>) {
        let replicas: Vec<_> = replicas.into_iter().collect();
        self.lanes.ids.extend(replicas.iter().copied());
        self.viewer.register_replicas(replicas);
    }

    pub fn note(&mut self, note: String) {
        if !self.notes.contains(&note) {
            self.notes.push(note);
        }
    }

    pub fn mark<CL: Debug>(&mut self, at: CL, label: &str) {
        self.viewer.mark(&at, label);
        self.lanes.mark(at, label);
    }

    pub fn step<S: Scheme<Digest = D>, C: Command, CL: Clock + Debug>(
        &mut self,
        now: CL,
        node_id: ReplicaID,
        event: &str,
        effects: &Effects<S, C, CL>,
        snapshot: Option<Snapshot>,
    ) {
        self.lanes.record(now, node_id, event, effects, snapshot);
    }

    pub fn dropped<S: Scheme<Digest = D>, C: Command, CL: Debug>(
        &mut self,
        id: u64,
        now: CL,
        from: ReplicaID,
        to: ReplicaID,
        msg: &ProtocolMessage<S, C>,
    ) {
        self.viewer.dropped(id);
        self.lanes.rows.push((
            format!("{now:?}"),
            Some(from),
            format!("↳ dropped {} → {}", describe(msg), replica(to)),
        ));
    }

    fn write(&self) -> io::Result<()> {
        let mut out = BufWriter::new(File::create(&self.path)?);
        write!(out, "{}", self.head)?;
        for note in &self.notes {
            writeln!(out, "{note}\n")?;
        }
        self.lanes.write(&mut out)?;
        out.flush()?;
        self.viewer
            .write(&self.path.with_extension("json"), &self.notes)
    }
}

impl<D: Digest> Drop for Trace<D> {
    fn drop(&mut self) {
        if let Err(err) = self.write() {
            eprintln!("trace: failed to write {}: {err}", self.path.display());
            return;
        }
        let quote =
            |path: &Path| format!("'{}'", path.display().to_string().replace('\'', "'\\''"));
        let viz = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/spec/quint/tools/viz.py");
        let json = self.path.with_extension("json");
        eprintln!(
            "Open trace:\npython3 {} {} --serve",
            quote(&viz),
            quote(&json),
        );
    }
}

struct Lanes<D> {
    ids: BTreeSet<ReplicaID>,
    rows: Vec<(String, Option<ReplicaID>, String)>,
    states: BTreeMap<ReplicaID, Snapshot>,
    block_views: HashMap<D, View>,
}

impl<D: Digest> Lanes<D> {
    fn new(n: u32) -> Self {
        Self {
            ids: (0..n).map(|id| ReplicaID::from(NodeID(id))).collect(),
            rows: Vec::new(),
            states: BTreeMap::new(),
            block_views: HashMap::new(),
        }
    }

    fn mark<CL: Debug>(&mut self, at: CL, label: &str) {
        self.rows
            .push((format!("{at:?}"), None, format!("**── {label} ──**")));
    }

    fn record<S: Scheme<Digest = D>, C: Command, CL: Clock + Debug>(
        &mut self,
        now: CL,
        node_id: ReplicaID,
        event: &str,
        effects: &Effects<S, C, CL>,
        snapshot: Option<Snapshot>,
    ) {
        let at = format!("{now:?}");
        let mut lines = vec![event.to_owned()];
        for envelope in &effects.net {
            lines.push(format!(
                "↳ send {} → {}",
                describe(&envelope.msg),
                recipient(&envelope.to)
            ));
            if let ProtocolMessage::ProposalMsg(proposal) = &envelope.msg {
                self.block_views.insert(proposal.block.hash, proposal.view);
            }
        }
        for command in &effects.timers {
            match command {
                TimerCommand::SetEpochTimers(epoch) => {
                    lines.push(format!("↳ view timers {}", epoch_timers(epoch)));
                }
                TimerCommand::SetLockTimer(timer) => {
                    lines.push(format!("↳ lock timer v{}@{:?}", timer.view, timer.deadline));
                }
                TimerCommand::ClearLockTimer(_) | TimerCommand::ClearViewTimersBelow(_) => {}
            }
        }
        for _ in &effects.sync {
            lines.push("↳ sync request".to_owned());
        }
        for block in &effects.committed {
            let view = self
                .block_views
                .get(&block.hash)
                .map_or(String::new(), |view| format!(" (v{view})"));
            lines.push(format!("↳ **commit h{}{view}**", block.height));
        }
        if let Some(snapshot) = snapshot {
            let prev = self.states.get(&node_id);
            if prev != Some(&snapshot) {
                lines.push(format!("`{}`", snapshot.describe(prev)));
                self.states.insert(node_id, snapshot);
            }
        }
        self.ids.insert(node_id);
        self.rows.push((at, Some(node_id), lines.join("<br>")));
    }

    fn write(&self, out: &mut impl Write) -> io::Result<()> {
        let nodes: Vec<String> = self.ids.iter().copied().map(replica).collect();
        writeln!(out, "{LANES_HEADER}\n")?;
        writeln!(out, "| t | {} |", nodes.join(" | "))?;
        writeln!(out, "|---:|{}", "---|".repeat(nodes.len()))?;
        for (at, actor, text) in &self.rows {
            let cells: Vec<_> = self
                .ids
                .iter()
                .map(|id| {
                    if actor.is_none_or(|actor| actor == *id) {
                        text.as_str()
                    } else {
                        ""
                    }
                })
                .collect();
            writeln!(out, "| {at} | {} |", cells.join(" | "))?;
        }
        Ok(())
    }
}

fn recipient(to: &Recipient) -> String {
    match to {
        Recipient::All => "all".to_owned(),
        Recipient::Node(to) => node(*to),
    }
}

fn epoch_timers<CL: Clock + Debug>(epoch: &EpochTimeouts<CL>) -> String {
    let timers: Vec<String> = epoch
        .timeouts
        .iter()
        .map(|timer| format!("v{}@{:?}", timer.view, timer.deadline))
        .collect();
    timers.join(", ")
}

pub fn record_violation(violation: &str) -> io::Result<()> {
    let Some(path) = LAST.take() else {
        return Ok(());
    };
    let trace = fs::read_to_string(&path)?;
    let header = format!("**Violation:** {violation}\n\n{LANES_HEADER}");
    fs::write(&path, trace.replacen(LANES_HEADER, &header, 1))?;
    viewer::record_violation(&path.with_extension("json"), violation)
}

pub fn replica(id: ReplicaID) -> String {
    if id.instance == 0 {
        node(id.node_id)
    } else {
        format!("{}.{}", node(id.node_id), id.instance)
    }
}

pub fn node(id: NodeID) -> String {
    format!("n{}", u32::from(id))
}

pub fn describe<S: Scheme, C: Command>(msg: &ProtocolMessage<S, C>) -> String {
    match msg {
        ProtocolMessage::ProposalMsg(proposal) => {
            format!("Proposal(v{}, h{})", proposal.view, proposal.block.height)
        }
        ProtocolMessage::VoteMsg(vote) => format!("Vote(v{})", vote.view()),
        ProtocolMessage::WishMsg(wish) => format!("Wish(v{})", wish.view()),
        ProtocolMessage::StatusMsg { view, .. } => format!("Status(v{view})"),
        ProtocolMessage::TCMsg(tc) => format!("TC(v{})", tc.view()),
        ProtocolMessage::QCMsg(qc) => format!("QC(v{})", qc.view()),
    }
}
