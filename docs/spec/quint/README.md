# Quint specification

Install Quint with `npm install -g @informalsystems/quint`, then run randomized simulations from the repository root:

```bash
quint run docs/spec/quint/models.qnt --main=n4f1 \
  --step=step --invariant=safety_inv \
  --max-samples=10000 --max-steps=1000
```

This checks `safety_inv` on up to 10,000 traces of up to 1,000 steps each. Add `--seed=500` to use a fixed seed.

`--main` selects a model configuration from `models.qnt`. Available configurations:

- `n4f1`: 4 nodes, 1 faulty node.
- `n7f2`: 7 nodes, 2 faulty nodes.
- `n4f0`: 4 honest nodes.

Generated faulty votes and proposals use views from `0` through `max_view + VIEW_WINDOW`, inclusive. `max_view` is the highest current view among running replicas, and `VIEW_WINDOW = 2` allows messages from two future views. The range grows as replicas advance.

`--step` selects the action executed at each simulation step:

- `step`: explores message reordering, timer expirations, block synchronization, and generated faulty messages. Each step may change the state of a selected node or leave it unchanged.
- `step_stabilized`: similar to `step`, but uses scheduling assumptions for execution after the Global Stabilization Time (GST), aiming to reduce steps that leave the node's state unchanged.
- `step_stabilized_honest`: processes inputs and synchronizes blocks without firing timers or injecting faulty messages. Use with `--main=n4f0` for an entirely honest committee.

`--invariant=safety_inv` checks the combined safety invariant in every reached state. All of the following checks must hold; node-local checks apply to honest replicas, and certificate checks use the QCs recorded by the model:

- `agreement_inv`: for any two honest replicas, one committed chain is a prefix of the other, so their commits do not conflict.
- `lock_monotonic_inv`: the view of a replica's locked QC never decreases.
- `voted_view_monotonic_inv`: a replica's recorded last voted view never decreases.
- `high_qc_monotonic_inv`: the view of a replica's high QC never decreases.
- `exec_monotonic_inv`: a replica's executed block height never decreases.
- `once_qc_in_view_inv`: QCs in the same view certify at most one distinct block.
- `lock_protection_inv`: if a block `b` and its direct child have QCs in consecutive views `v` and `v + 1`, every certified block at view `v` or higher is `b` or a descendant of `b`.
- `ancestry_inv`: every certified block is stored, and its ancestry includes the block referenced by its justify.
- `block_dependencies_inv`: the high QC's block is stored; every stored non-genesis block has a stored parent matching its justify block and a height exactly one greater than its parent's.

## Mutants

Mutants introduce protocol bugs or specific Byzantine behaviors through patches defined in `tools/mutants/*.md`. The runner applies each patch to a temporary copy of the specification and runs its configured scenario test or simulation.

Run all mutants sequentially from the repository root:

```bash
python3 docs/spec/quint/tools/mutants.py --samples=300 --max-steps=300
```

To run a specific mutant, pass its name, for example `tail_fork`. Add `--seed` for reproducibility and `--verbose` to show Quint output:

```bash
python3 docs/spec/quint/tools/mutants.py tail_fork --samples=300 --max-steps=300 --seed=500 --verbose
```

### Mutant structure

For example, [tail_fork](tools/mutants/tail_fork.md) makes a Byzantine leader propose on its locked QC instead of its high QC. Its configuration is:

```yaml
expect: safe
byzantine: 3
committee_size: 4
invariant: safety_inv
step: step
witnesses: tail_fork_witness
```

- `expect: safe`: the simulation is expected to find no violation of the selected invariant.
- `byzantine: 3`: node with ID `3` runs the Byzantine behavior; the other nodes remain honest.
- `committee_size: 4`: the committee contains four nodes in total, including node `3`.
- `invariant: safety_inv`: checks the combined safety invariant described above.
- `step: step`: uses the regular simulation step, including message reordering and timer expirations.
- `witnesses: tail_fork_witness`: reports how many traces contain certified blocks in consecutive views where the later block is not a direct child of the earlier one.

The file's `diff` changes `consensus.qnt`. For example, parent selection becomes:

```diff
-      val parent = kv.block_by_hash.get(high_qc.block)
+      val qc = if (is_byzantine(c.id)) c.qc_lock else high_qc
+      val parent = kv.block_by_hash.get(qc.block)
```

Node `3` selects the block under its locked QC as the parent, while honest nodes still use the high QC. The rest of the patch uses the selected QC as the new block's justify and increments `deviations` when it is older than the high QC, recording that the behavior actually deviated from the normal proposal rule.
