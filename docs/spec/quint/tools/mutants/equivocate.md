# equivocate

```yaml
expect: safe
byzantine: 3
committee_size: 4
invariant: safety_inv
step: step
```

`driver.qnt`, `on_propose_request`: a Byzantine leader sends every node two blocks of its view with distinct commands and hashes instead of one broadcast; even nodes get the original block first, odd nodes get the second block first.

Status: success; deviates in almost every trace.

```diff
--- driver.qnt
       | Propose(proposal) =>
         val result = driver_no_change(proposed.driver, kv, proposed.generator)
-        add_net_msg(All, ProposalMsg(proposal), result)
+        if (is_byzantine(d.pacemaker.id))
+          val generated = generate_block(result.generator, proposal.block.parent, proposal.block.justify, proposal.block.height)
+          val other = proposal.with("block", generated.block)
+          val consensus = result.driver.consensus
+          val counted = result.with("generator", generated.generator)
+            .with("driver", result.driver.with("consensus", consensus.with("deviations", consensus.deviations + 1)))
+          0.to(committee_size - 1).fold(counted, (r, n) =>
+            val first = if (n % 2 == 0) proposal else other
+            val second = if (n % 2 == 0) other else proposal
+            add_net_msg(Node(n), ProposalMsg(second), add_net_msg(Node(n), ProposalMsg(first), r)))
+        else
+          add_net_msg(All, ProposalMsg(proposal), result)
```
