module sm {
  import types.* from "./types"
  import storage.* from "./storage"
  import consensus.* from "./consensus"
  import pacemaker.* from "./pacemaker"
  import collector.* from "./collector"
  import effects.* from "./effects"
  import keeper.* from "./keeper"

  type StateMachineInput =
  | NewProposal({ sender: NodeID, proposal: Proposal })
  | NewVote({ sender: NodeID, vote: GenericVote })
  | NewWish({ sender: NodeID, view: View })
  | NewStatus({ sender: NodeID, qc: CertifiedBlock, view: View })
  | NewTC(CertifiedView)
  | NewQC(CertifiedBlock)
  | ViewTimerFired(View)
  | LockTimerFired(View)
  | BlockSynced(Block)
  | NewCmd({ view: View, cmd: int })

  type StateMachine = {
    consensus: Consensus,
    pacemaker: Pacemaker,
    collector: Collector,
    keeper: InputKeeper[StateMachineInput],
    pending_proposal_view: Option[View],
  }

  type StateMachineResult = {
    sm: StateMachine,
    kv: KVStorage,
    net: List[Envelope],
    timers: List[TimerCommand],
    replay: List[StateMachineInput],
    sync: List[Hash],
    request_cmd: Option[View],
    generator: BlockGenerator,
  }

  pure def init_state_machine(id: NodeID, genesis: Block, genesis_qc: CertifiedBlock): StateMachine =
    {
      consensus: init_consensus(id, genesis, genesis_qc),
      pacemaker: init_pacemaker(id, genesis_qc),
      collector: init_collector,
      keeper: init_keeper,
      pending_proposal_view: None,
    }

  pure def apply_state_machine(d: StateMachine, kv: KVStorage, input: StateMachineInput, generator: BlockGenerator): StateMachineResult =
    match input {
      | NewProposal(signed) => handle_proposal(d, kv, signed, generator)
      | NewVote(signed) => on_vote(d, kv, signed, generator)
      | NewWish(wish) => on_wish(d, kv, wish, generator)
      | NewStatus(status) => handle_status(d, kv, status, generator)
      | NewTC(tc) => on_timeout_certificate(d, kv, tc, generator)
      | NewQC(qc) => handle_quorum_certificate(d, kv, qc, generator)
      | ViewTimerFired(v) => on_view_timer_fired(d, kv, v, generator)
      | LockTimerFired(v) => on_lock_timer_fired(d, kv, v, generator)
      | BlockSynced(block) => handle_block_synced(d, kv, block, generator)
      | NewCmd(request) => on_command(d, kv, request.view, request.cmd, generator)
    }

  pure def state_machine_no_change(d: StateMachine, kv: KVStorage, generator: BlockGenerator): StateMachineResult =
    { sm: d, kv: kv, net: [], timers: [], replay: [], sync: [], request_cmd: None, generator: generator }

  pure def merge_results(first: StateMachineResult, second: StateMachineResult): StateMachineResult =
    {
      sm: second.sm,
      kv: second.kv,
      net: first.net.concat(second.net),
      timers: first.timers.concat(second.timers),
      replay: first.replay.concat(second.replay),
      sync: first.sync.concat(second.sync),
      request_cmd: match second.request_cmd {
        | Some(view) => Some(view)
        | None => if (second.sm.pending_proposal_view == first.request_cmd) first.request_cmd else None
      },
      generator: second.generator,
    }

  pure def add_net_msg(receiver: Recipient, msg: Message, res: StateMachineResult): StateMachineResult =
    res.with("net", res.net.append({ to: receiver, msg: msg }))

  pure def call_consensus(d: StateMachine, kv: KVStorage, input: ConsensusInput, generator: BlockGenerator): { sm: StateMachine, out: ConsensusOutput, generator: BlockGenerator } =
    val r = apply_consensus(d.consensus, kv, d.pacemaker.get_current_view(), d.pacemaker.get_high_qc(), input, generator)
    { sm: d.with("consensus", r.consensus), out: r.out, generator: r.generator }

  pure def add_effect(res: StateMachineResult, e: Effect): StateMachineResult =
    match e {
      | Send(env) => add_net_msg(env.to, env.msg, res)
      | Timer(t) => res.with("timers", res.timers.append(t))
    }

  pure def release_view_inputs(res: StateMachineResult, view: View): StateMachineResult =
    val released = release_view(res.sm.keeper, view)
    res.with("sm", res.sm.with("keeper", released.keeper))
      .with("replay", res.replay.concat(released.inputs))

  pure def call_pacemaker(d: StateMachine, input: PacemakerInput): { sm: StateMachine, effects: List[Effect], out: PacemakerOutput } =
    val r = apply_pacemaker(d.pacemaker, input)
    val pending = match d.pending_proposal_view {
      | Some(view) => if (view == r.pacemaker.cur_view) Some(view) else None
      | None => None
    }
    { sm: d.with("pacemaker", r.pacemaker).with("pending_proposal_view", pending), effects: r.effects, out: r.out }

  pure def handle_pacemaker_result(
      kv: KVStorage,
      called: { sm: StateMachine, effects: List[Effect], out: PacemakerOutput },
      generator: BlockGenerator): StateMachineResult =
    val base = state_machine_no_change(called.sm, kv, generator)
    val applied = called.effects.foldl(base, add_effect)
    match called.out {
      | ProposeNow(view) =>
        val released = release_view_inputs(applied, view)
        if (view == released.sm.pacemaker.cur_view
            and view > released.sm.consensus.proposed_view
            and released.sm.pending_proposal_view != Some(view))
          released.with("sm", released.sm.with("pending_proposal_view", Some(view)))
            .with("request_cmd", Some(view))
        else
          released
      | ViewAdvanced(view) => release_view_inputs(applied, view)
      | NoPacemakerOutput => applied
    }

  pure def check_missing_parent(kv: KVStorage, hash: Hash): Option[Hash] =
    match get_block_by_hash(kv, hash) {
      | None => Some(hash)
      | Some(_) => None
    }

  pure def handle_proposal(d: StateMachine, kv: KVStorage, signed: { sender: NodeID, proposal: Proposal }, generator: BlockGenerator): StateMachineResult =
    val proposal = signed.proposal
    if (signed.sender != d.pacemaker.get_leader_by_view(proposal.view)
        or not(is_valid_qc(proposal.block.justify))
        or proposal.block.parent != proposal.block.justify.block
        or proposal.block.justify.view > proposal.view)
      state_machine_no_change(d, kv, generator)
    else
      match check_missing_parent(kv, proposal.block.parent) {
        | Some(missing) => buffer_input(d, kv, missing, NewProposal(signed), generator)
        | None =>
          if (proposal.view != proposal.block.justify.view + 1 and proposal.view > d.pacemaker.get_current_view())
            val parked = d.with("keeper", buffer_for_view(d.keeper, proposal.view, NewProposal(signed)))
            on_quorum_certificate(parked, kv, proposal.block.justify, generator)
          else
            on_proposal(d, kv, signed, generator)
      }

  pure def handle_status(d: StateMachine, kv: KVStorage, status: { sender: NodeID, qc: CertifiedBlock, view: View }, generator: BlockGenerator): StateMachineResult =
    if (not(d.pacemaker.is_leader(status.view)) or not(is_valid_qc(status.qc)))
      state_machine_no_change(d, kv, generator)
    else
      match check_missing_parent(kv, status.qc.block) {
        | Some(missing) => buffer_input(d, kv, missing, NewStatus(status), generator)
        | None =>
          if (status.view > d.pacemaker.get_current_view())
            val parked = d.with("keeper", buffer_for_view(d.keeper, status.view, NewStatus(status)))
            on_quorum_certificate(parked, kv, status.qc, generator)
          else
            on_status(d, kv, status, generator)
      }

  pure def handle_quorum_certificate(d: StateMachine, kv: KVStorage, qc: CertifiedBlock, generator: BlockGenerator): StateMachineResult =
    if (not(is_valid_qc(qc)))
      state_machine_no_change(d, kv, generator)
    else
      match check_missing_parent(kv, qc.block) {
        | Some(missing) => buffer_input(d, kv, missing, NewQC(qc), generator)
        | None => on_quorum_certificate(d, kv, qc, generator)
      }

  // Blocksync delivers ancestors before descendants. Stored blocks have already passed Update.
  pure def handle_block_synced(d: StateMachine, kv: KVStorage, block: Block, generator: BlockGenerator): StateMachineResult =
    if (not(is_valid_qc(block.justify)) or not(extends_justify(block, kv)))
      state_machine_no_change(d, kv, generator)
    else
      on_block_synced(d, kv, block, generator)

  pure def on_proposal(d: StateMachine, kv: KVStorage, signed: { sender: NodeID, proposal: Proposal }, generator: BlockGenerator): StateMachineResult =
    val processed = on_quorum_certificate(d, kv, signed.proposal.block.justify, generator)
    val handled = call_proposal_qc_processed(processed.sm, processed.kv, signed.proposal, processed.generator)
    merge_results(processed, handled)

  pure def on_block_synced(d: StateMachine, kv: KVStorage, block: Block, generator: BlockGenerator): StateMachineResult =
    val released = release_block_inputs(state_machine_no_change(d, kv, generator), block.hash)
    val updated = call_update_locked(released.sm, released.kv, block, released.generator)
    val processed = on_quorum_certificate(updated.sm, updated.kv, block.justify, updated.generator)
    merge_results(released, processed)

  pure def buffer_input(d: StateMachine, kv: KVStorage, missing: Hash, input: StateMachineInput, generator: BlockGenerator): StateMachineResult =
    val parked = d.with("keeper", buffer_for_block(d.keeper, missing, input))
    state_machine_no_change(parked, kv, generator).with("sync", [missing])

  pure def release_block_inputs(res: StateMachineResult, hash: Hash): StateMachineResult =
    val released = release_block(res.sm.keeper, hash)
    res.with("sm", res.sm.with("keeper", released.keeper))
      .with("replay", res.replay.concat(released.inputs))

  pure def call_proposal_qc_processed(d: StateMachine, kv: KVStorage, proposal: Proposal, generator: BlockGenerator): StateMachineResult =
    val processed = call_consensus(d, kv, ReceivedProposal(proposal), generator)
    match processed.out {
      | ConfirmVote(vote) =>
        val updated = call_update_locked(processed.sm, kv, proposal.block, processed.generator)
        val result = state_machine_no_change(updated.sm, updated.kv, updated.generator)
        val voted = add_net_msg(Node(updated.sm.pacemaker.get_leader_by_view(vote.view + 1)), VoteMsg(vote), result)
        release_block_inputs(voted, proposal.block.hash)
      | RejectVote(block) =>
        val updated = call_update_locked(processed.sm, kv, block, processed.generator)
        release_block_inputs(state_machine_no_change(updated.sm, updated.kv, updated.generator), block.hash)
      | _ => state_machine_no_change(processed.sm, kv, processed.generator)
    }

  pure def call_update_locked(d: StateMachine, kv: KVStorage, block: Block, generator: BlockGenerator): { sm: StateMachine, kv: KVStorage, generator: BlockGenerator } =
    val stored = insert_block(kv, block)
    val updated = call_consensus(d, stored, Update(block), generator)
    match updated.out {
      | Commit(blocks) => { sm: updated.sm, kv: on_commit(stored, blocks), generator: updated.generator }
      | _ => { sm: updated.sm, kv: stored, generator: updated.generator }
    }

  pure def on_commit(kv: KVStorage, blocks: List[Block]): KVStorage =
    blocks.foldl(kv, (acc, b) => commit_block(acc, b))

  pure def on_vote(d: StateMachine, kv: KVStorage, signed: { sender: NodeID, vote: GenericVote }, generator: BlockGenerator): StateMachineResult =
    if (not(d.pacemaker.is_leader(signed.vote.view + 1)))
      state_machine_no_change(d, kv, generator)
    else if (signed.vote.view > d.pacemaker.get_current_view())
      val parked = d.with("keeper", buffer_for_view(d.keeper, signed.vote.view, NewVote(signed)))
      state_machine_no_change(parked, kv, generator)
    else
      val r = apply_collector(d.collector, GenericVoteInput(signed))
      val collected = d.with("collector", r.new_collector)
      match r.out {
        | GenericOutput(generic) =>
          match generic {
            | Ready(qc) => state_machine_no_change(collected, kv, generator).with("replay", [NewQC(qc)])
            | _ => state_machine_no_change(collected, kv, generator)
          }
        | _ => state_machine_no_change(collected, kv, generator)
      }

  pure def on_command(d: StateMachine, kv: KVStorage, view: View, cmd: int, generator: BlockGenerator): StateMachineResult =
    if (d.pending_proposal_view != Some(view))
      state_machine_no_change(d, kv, generator)
    else
      val cleared = d.with("pending_proposal_view", None)
      if (view != d.pacemaker.cur_view or view <= d.consensus.proposed_view or not(d.pacemaker.is_leader(view)))
        state_machine_no_change(cleared, kv, generator)
      else
        on_propose_request(cleared, kv, view, cmd, generator)

  pure def on_propose_request(d: StateMachine, kv: KVStorage, view: View, cmd: int, generator: BlockGenerator): StateMachineResult =
    val proposed = call_consensus(d, kv, MakeProposal({ view: view, cmd: cmd }), generator)
    match proposed.out {
      | Propose(proposal) =>
        val result = state_machine_no_change(proposed.sm, kv, proposed.generator)
        add_net_msg(All, ProposalMsg(proposal), result)
      | _ => state_machine_no_change(proposed.sm, kv, proposed.generator)
    }

  pure def on_view_timer_fired(d: StateMachine, kv: KVStorage, v: View, generator: BlockGenerator): StateMachineResult =
    val called = call_pacemaker(d, ViewTimerExpired(v))
    handle_pacemaker_result(kv, called, generator)

  pure def on_lock_timer_fired(d: StateMachine, kv: KVStorage, v: View, generator: BlockGenerator): StateMachineResult =
    val called = call_pacemaker(d, LockTimerExpired(v))
    handle_pacemaker_result(kv, called, generator)

  pure def on_status(d: StateMachine, kv: KVStorage, status: { sender: NodeID, qc: CertifiedBlock, view: View }, generator: BlockGenerator): StateMachineResult =
    val called = call_pacemaker(d, ReceivedStatus(status))
    handle_pacemaker_result(kv, called, generator)

  pure def on_timeout_certificate(d: StateMachine, kv: KVStorage, tc: CertifiedView, generator: BlockGenerator): StateMachineResult =
    val called = call_pacemaker(d, ReceivedTC(tc))
    handle_pacemaker_result(kv, called, generator)

  pure def on_quorum_certificate(d: StateMachine, kv: KVStorage, qc: CertifiedBlock, generator: BlockGenerator): StateMachineResult =
    val called = call_pacemaker(d, ReceivedQC(qc))
    handle_pacemaker_result(kv, called, generator)

  pure def on_wish(d: StateMachine, kv: KVStorage, wish: { sender: NodeID, view: View }, generator: BlockGenerator): StateMachineResult =
    if (epoch_leaders(wish.view).contains(d.pacemaker.id))
      call_wish_collector(d, kv, wish, generator)
    else
      state_machine_no_change(d, kv, generator)

  pure def call_wish_collector(d: StateMachine, kv: KVStorage, wish: { sender: NodeID, view: View }, generator: BlockGenerator): StateMachineResult =
    val r = apply_collector(d.collector, WishInput(wish))
    val collected = d.with("collector", r.new_collector)
    match r.out {
      | TimeoutOutput(timeout) =>
        match timeout {
          | TimeoutReady(tc) => on_timeout_certificate(collected, kv, tc, generator)
          | _ => state_machine_no_change(collected, kv, generator)
        }
      | _ => state_machine_no_change(collected, kv, generator)
    }

}
