#![expect(
    dead_code,
    reason = "Shared test helpers need not all be used by each test target"
)]

include!("../support/mod.rs");

mod adapter;
mod projection;

use adapter::Adapter;
use hotstuff_types::node::NodeID;
use quint_connect::*;

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f0",
    step = "step_stabilized",
    max_samples = 50,
    max_steps = 300
)]
fn stabilized_n4f0() -> impl Driver {
    Adapter::new(4, vec![])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f1",
    step = "step_stabilized",
    max_samples = 50,
    max_steps = 300
)]
fn stabilized_n4f1() -> impl Driver {
    Adapter::new(4, vec![NodeID(3)])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n7f2",
    step = "step_stabilized",
    max_samples = 50,
    max_steps = 300
)]
fn stabilized_n7f2() -> impl Driver {
    Adapter::new(7, vec![NodeID(5), NodeID(6)])
}
