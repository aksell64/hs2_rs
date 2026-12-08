mod spec;
mod world;

use quint_connect::*;
use world::World;

#[quint_run(
    spec = "../docs/spec/quint/models.qnt",
    main = "n4f0",
    step = "step_stabilized_honest",
    max_samples = 5,
    max_steps = 200
)]
fn stabilized_honest() -> impl Driver {
    World::new(4, [])
}
