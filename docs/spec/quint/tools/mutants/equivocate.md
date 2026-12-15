# equivocate

```yaml
expect: safe
byzantine: 3
committee_size: 4
invariant: safety_inv
step: step
```

`sm.qnt`, `on_propose_request`: a Byzantine leader sends every node two blocks of its view with distinct commands and hashes instead of one broadcast; even nodes get the original block first, odd nodes get the second block first.

Status: success; deviates in almost every trace.

```diff
--- sm.qnt
       | Propose(proposal) =>
         val result = state_machine_no_change(proposed.sm, kv, proposed.generator)
-        add_net_msg(All, ProposalMsg(proposal), result)
+        if (is_byzantine(d.pacemaker.id))
+          val generated = generate_next_block(result.generator, proposal.block.parent, proposal.block.justify, proposal.block.height)
+          val other = proposal.with("block", generated.block)
+          val consensus = result.sm.consensus
+          val counted = result.with("generator", generated.generator)
+            .with("sm", result.sm.with("consensus", consensus.with("deviations", consensus.deviations + 1)))
+          0.to(committee_size - 1).fold(counted, (r, n) =>
+            val first = if (n % 2 == 0) proposal else other
+            val second = if (n % 2 == 0) other else proposal
+            add_net_msg(Node(n), ProposalMsg(second), add_net_msg(Node(n), ProposalMsg(first), r)))
+        else
+          add_net_msg(All, ProposalMsg(proposal), result)
```
