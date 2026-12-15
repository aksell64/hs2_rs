# no_direct_link_tail_fork

```yaml
expect: safe
byzantine: 3
committee_size: 4
invariant: safety_inv
step: step
witnesses: tail_fork_witness, direct_link_mattered_witness
```

`tail_fork` plus the same removal of the direct-link check as in `no_direct_link_equivocate`.

Status: success: `safety_inv` holds, `direct_link_mattered_witness` in 0 of 300 traces.

```diff
--- consensus.qnt
-  val parent = kv.block_by_hash.get(high_qc.block)
+  val qc = if (is_byzantine(c.id)) c.qc_lock else high_qc
+  val parent = kv.block_by_hash.get(qc.block)
-  val new_block = generate_block(generator, cmd, parent.hash, high_qc, parent.height + 1)
+  val new_block = generate_block(generator, cmd, parent.hash, qc, parent.height + 1)
   {
-    consensus: c.with("proposed_view", view),
+    consensus: c.with("proposed_view", view).with("deviations", c.deviations + (if (qc.view < high_qc.view) 1 else 0)),

--- consensus.qnt
-  if (b_prime.parent == b.hash
-  and new_block.justify.view == b_prime.justify.view + 1
+  if (new_block.justify.view == b_prime.justify.view + 1

--- consensus.qnt
-commit_up_to(locked, b, kv, generator)
+commit_up_to(locked.with("deviations", locked.deviations + (if (b_prime.parent != b.hash) 1 else 0)), b, kv, generator)

--- main.qnt
+  val direct_link_mattered_witness = CORRECT.exists(id => nodes_states.get(id).sm.consensus.deviations > 0)
+
   val safety_inv = and {
```
