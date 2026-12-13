#![expect(
    dead_code,
    reason = "Shared test helpers need not all be used by each test target"
)]

include!("../support/mod.rs");

mod adapter;
mod projection;
mod steps;

use quint_connect::*;
use steps::{StepRun, StepStabilizedHonestRun, StepStabilizedRun};

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f0",
    step = "step",
    max_samples = 5,
    max_steps = 300
)]
fn step_n4f0() -> impl Driver {
    StepRun::new(4, [])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f1",
    step = "step",
    max_samples = 10,
    max_steps = 500
)]
fn step_n4f1() -> impl Driver {
    StepRun::new(4, [3])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n7f2",
    step = "step",
    max_samples = 10,
    max_steps = 500
)]
fn step_n7f2() -> impl Driver {
    StepRun::new(7, [5, 6])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f0",
    step = "step_stabilized",
    max_samples = 5,
    max_steps = 300
)]
fn stabilized_n4f0() -> impl Driver {
    StepStabilizedRun::new(4, [])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f1",
    step = "step_stabilized",
    max_samples = 10,
    max_steps = 500
)]
fn stabilized_n4f1() -> impl Driver {
    StepStabilizedRun::new(4, [3])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n7f2",
    step = "step_stabilized",
    max_samples = 10,
    max_steps = 500
)]
fn stabilized_n7f2() -> impl Driver {
    StepStabilizedRun::new(7, [5, 6])
}

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f0",
    step = "step_stabilized_honest",
    max_samples = 5,
    max_steps = 300
)]
fn stabilized_honest_n4f0() -> impl Driver {
    StepStabilizedHonestRun::new(4, [])
}
