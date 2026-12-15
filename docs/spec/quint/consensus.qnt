module consensus {
  import types.* from "./types"
  import storage.* from "./storage"

  type ConsensusInput =
  | ReceivedProposal(Proposal)
  | Update(Block)
  | MakeProposal({ view: View, cmd: int })

  type ConsensusOutput =
  | NoOutput
  | ConfirmVote(GenericVote)
  | RejectVote(Block)
  | Commit(List[Block])
  | Propose(Proposal)

  type Consensus = {
    qc_lock: CertifiedBlock,
    voted_view: View,
    proposed_view: View,
    exec_hash: Hash,
    exec_height: Height,

    // used only by Byzantine strategies in tools/mutants.py.
    id: NodeID,
  }

  type ConsensusResult = {
    consensus: Consensus,
    out: ConsensusOutput,
    generator: BlockGenerator,
  }

  pure def init_consensus(id: NodeID, genesis: Block, genesis_qc: CertifiedBlock): Consensus =
  {
    id: id,
    qc_lock: genesis_qc,
    voted_view: 0,
    proposed_view: 0,
    exec_hash: genesis.hash,
    exec_height: genesis.height,
  }

  pure def apply_consensus(
      c: Consensus,
      kv: KVStorage,
      cur_view: View,
      high_qc: CertifiedBlock,
      input: ConsensusInput,
      generator: BlockGenerator): ConsensusResult =
  match input {
    | ReceivedProposal(proposal) => on_receive_proposal(c, kv, cur_view, proposal, generator)
    | Update(block) => update(c, block, kv, generator)
    | MakeProposal(request) => on_propose(c, kv, high_qc, cur_view, request.view, request.cmd, generator)
  }

  pure def no_change(c: Consensus, generator: BlockGenerator): ConsensusResult =
  { consensus: c, out: NoOutput, generator: generator }

  pure def on_receive_proposal(
      c: Consensus,
      kv: KVStorage,
      cur_view: View,
      proposal: Proposal,
      generator: BlockGenerator): ConsensusResult =
  val block = proposal.block
  if (proposal.view != cur_view or not(extends_justify(block, kv)))
  no_change(c, generator)
  else if (can_vote(c, block, cur_view))
  {
    consensus: c.with("voted_view", cur_view),
    out: ConfirmVote({ view: cur_view, block: block.hash }),
    generator: generator,
  }
  else
  { consensus: c, out: RejectVote(block), generator: generator }

  pure def extends_justify(block: Block, kv: KVStorage): bool =
  block.parent == block.justify.block
  and match get_block_by_hash(kv, block.parent) {
    | Some(parent) => block.height == parent.height + 1
    | None => false
  }

  pure def can_vote(c: Consensus, block: Block, view: View): bool =
  c.voted_view < view and block.justify.view >= c.qc_lock.view

  pure def update(c: Consensus, new_block: Block, kv: KVStorage, generator: BlockGenerator): ConsensusResult =
  val locked =
  if (new_block.justify.view > c.qc_lock.view)
  c.with("qc_lock", new_block.justify)
  else
  c

  match get_block_by_hash(kv, new_block.justify.block) {
    | None => no_change(locked, generator)
    | Some(b_prime) =>
  match get_block_by_hash(kv, b_prime.justify.block) {
    | None => no_change(locked, generator)
    | Some(b) =>
  if (b_prime.parent == b.hash
  and new_block.justify.view == b_prime.justify.view + 1
  and b.height > locked.exec_height)
  commit_up_to(locked, b, kv, generator)
  else
  no_change(locked, generator)
  }
  }

  pure def commit_up_to(c: Consensus, target: Block, kv: KVStorage, generator: BlockGenerator): ConsensusResult =
  val depth = target.height - c.exec_height
  val branch = get_block_branch(target, kv, depth)
  if (branch.length() != depth or branch[depth - 1].parent != c.exec_hash)
  no_change(c, generator)
  else
  {
    consensus: c.with("exec_hash", target.hash).with("exec_height", target.height),
    out: Commit(range(0, depth).foldl([], (acc, i) => acc.append(branch[depth - 1 - i]))),
    generator: generator,
  }

  pure def on_propose(
      c: Consensus,
      kv: KVStorage,
      high_qc: CertifiedBlock,
      cur_view: View,
      view: View,
      cmd: int,
      generator: BlockGenerator): ConsensusResult =
  if (view != cur_view or view <= c.proposed_view)
  no_change(c, generator)
  else
  // The state machine adopts high_qc only after its block and ancestors are processed.
  val parent = kv.block_by_hash.get(high_qc.block)
  val new_block = generate_block(generator, cmd, parent.hash, high_qc, parent.height + 1)
  {
    consensus: c.with("proposed_view", view),
    out: Propose({ block: new_block.block, view: view }),
    generator: new_block.generator,
  }
}
