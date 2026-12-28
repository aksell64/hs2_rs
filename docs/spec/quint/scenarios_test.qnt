module scenariosTest {
  import types.* from "./types"
  import sm.* from "./sm"
  import effects.* from "./effects"
  import network.* from "./network"
  import executor.* from "./executor"
  import pacemaker.* from "./pacemaker"
  import invariants.* from "./invariants"
  import blocksync.* from "./blocksync"
  import main(committee_size = 4, FAULTY = Set(0), BYZANTINE = Set(), FAULTY_PERCENT = 0, TIMER_PERCENT = 0).* from "./main"

  action unchanged: bool = all {
    nodes_states' = nodes_states,
    prev_nodes_states' = prev_states_of(nodes_states),
    net' = net,
    qc_views' = qc_views,
    all_qcs' = all_qcs,
    blocksyncs' = blocksyncs,
    block_generator' = block_generator,
  }

  action inject(receiver: NodeID, packet: Packet): bool = all {
    nodes_states' = nodes_states.put(receiver, push_to_queue(nodes_states.get(receiver), packet_to_input(packet))),
    prev_nodes_states' = prev_states_of(nodes_states),
    net' = net,
    qc_views' = qc_views,
    all_qcs' = all_qcs,
    blocksyncs' = blocksyncs,
    block_generator' = block_generator,
  }

  action clear_inbox(id: NodeID): bool = all {
    nodes_states' = nodes_states,
    prev_nodes_states' = prev_states_of(nodes_states),
    net' = net.with("inbox", net.inbox.put(id, [])),
    qc_views' = qc_views,
    all_qcs' = all_qcs,
    blocksyncs' = blocksyncs,
    block_generator' = block_generator,
  }

  def view_of(id: NodeID): View = nodes_states.get(id).sm.pacemaker.cur_view
  def voted_of(id: NodeID): View = nodes_states.get(id).sm.consensus.voted_view
  def high_qc_of(id: NodeID): CertifiedBlock = nodes_states.get(id).sm.pacemaker.get_high_qc()
  def lock_of(id: NodeID): CertifiedBlock = nodes_states.get(id).sm.consensus.qc_lock

  // safety_inv contains transition invariants that compare with prev_nodes_states, i.e. only with
  // the previous state, so it is checked after every step.
  run checked_step(id: NodeID): bool =
    apply_step(id, false).expect(safety_inv)

  // A step of `id` that turns into a no-op once the leader of view v has proposed.
  action step_until_proposed(id: NodeID, v: View): bool =
    if (leader_finished(v)) unchanged else apply_step(id, false)

  run round_until_proposed(v: View): bool =
    step_until_proposed(1, v).expect(safety_inv)
      .then(step_until_proposed(2, v)).expect(safety_inv)
      .then(step_until_proposed(3, v)).expect(safety_inv)

  // Upper bound on rounds for one view on the happy path. The busiest node is the next leader:
  // it handles the proposal, at most committee_size votes and the resulting NewQC, one event per step,
  // and may lag one round behind each sender. Rounds after the stop condition are no-ops,
  // so the bound only has to be large enough.
  pure val MAX_ROUNDS_PER_VIEW = 2 * committee_size + 3

  // Runs the correct nodes until the leader of view v + 1 has built QC(v) and proposed in v + 1.
  // Expects the leader of v + 1 to be correct; checks that every correct node voted in v
  // and that safety holds.
  run happy_view(v: View): bool =
    MAX_ROUNDS_PER_VIEW.reps(_ => round_until_proposed(v + 1))
      .expect(CORRECT.contains(leader(v + 1)))
      .expect(leader_finished(v + 1))
      .expect(high_qc_of(leader(v + 1)).view == v)
      .expect(view_of(leader(v + 1)) == v + 1)
      .expect(CORRECT.forall(id => voted_of(id) == v))

  // From the initial state, runs happy_view(1), ..., happy_view(v - 1): views 1, ..., v - 1 are
  // completed, view v is only started. Expects the leaders of views 2, ..., v to be correct.
  //
  // Stops right after the leader of v has proposed in v. At that point:
  //   - QC(1), ..., QC(v - 1) exist; QC(v - 1) is known only to the leader of v, which built it
  //     from the votes;
  //   - the leader of v is in view v and has broadcast Proposal(v) with justify = QC(v - 1),
  //     it has not handled its own proposal yet;
  //   - every other correct node is in view v - 1, has voted in v - 1 and has Proposal(v)
  //     unhandled in its inbox;
  //   - nobody has voted in v, so QC(v) does not exist.
  run happy_until(v: View): bool =
    (v - 1).reps(i => happy_view(i + 1))

  // n0 is faulty and silent; views 1, 2 and 3 have correct leaders n1, n2 and n3.
  run happyPathTest =
    init.then(happy_until(3))

  run epochBoundaryWaitsForTcTest =
    val initial = init_pacemaker(1, GENESIS_QC)
    val at1 = apply_pacemaker(initial, ViewTimerExpired(0))
    val at2 = apply_pacemaker(at1.pacemaker, ViewTimerExpired(1))
    val at3 = apply_pacemaker(at2.pacemaker, ViewTimerExpired(2))
    val waiting = apply_pacemaker(at3.pacemaker, ViewTimerExpired(3))
    val repeated = apply_pacemaker(waiting.pacemaker, ViewTimerExpired(3))
    val tc = { certificate: { signature: QuorumCert(CORRECT) }, view: 4 }
    val entered = apply_pacemaker(waiting.pacemaker, ReceivedTC(tc))
    all {
      at1.pacemaker.cur_view == 1,
      1.to(3).forall(v => at1.effects.select(effect => effect == Timer(SetViewTimer(v))).length() == 1),
      at2.pacemaker.cur_view == 2,
      at2.pacemaker.sent_wish == Set(),
      at3.pacemaker.cur_view == 3,
      at3.pacemaker.sent_wish == Set(),
      waiting.pacemaker.cur_view == 3,
      waiting.pacemaker.sent_wish == Set(4),
      waiting.effects == send_to_each(NODES, WishMsg(4)),
      repeated.effects == [],
      entered.pacemaker.cur_view == 4,
      entered.pacemaker.scheduled_epoch == Some(1),
      entered.effects.select(effect => effect == send_to(All, TCMsg(tc))).length() == 1,
      4.to(7).forall(v => entered.effects.select(effect => effect == Timer(SetViewTimer(v))).length() == 1),
    }

  pure val EPOCH_BOUNDARY_QC: CertifiedBlock = {
    certificate: { signature: QuorumCert(CORRECT) },
    block: 3,
    view: 3,
  }

  run epochQcRelayedOnceTest =
    val qc2 = EPOCH_BOUNDARY_QC.with("view", 2).with("block", 2)
    val at3 = apply_pacemaker(init_pacemaker(1, GENESIS_QC), ReceivedQC(qc2))
    val entered = apply_pacemaker(at3.pacemaker, ReceivedQC(EPOCH_BOUNDARY_QC))
    val repeated = apply_pacemaker(entered.pacemaker, ReceivedQC(EPOCH_BOUNDARY_QC))
    all {
      at3.pacemaker.cur_view == 3,
      entered.pacemaker.cur_view == 4,
      entered.pacemaker.high_qc == EPOCH_BOUNDARY_QC,
      entered.pacemaker.scheduled_epoch == Some(1),
      entered.effects.head() == send_to(All, QCMsg(EPOCH_BOUNDARY_QC)),
      entered.effects.select(effect => effect == send_to(All, QCMsg(EPOCH_BOUNDARY_QC))).length() == 1,
      4.to(7).forall(v => entered.effects.select(effect => effect == Timer(SetViewTimer(v))).length() == 1),
      repeated == pacemaker_no_change(entered.pacemaker),
    }

  run qcInsideEpochIsNotRelayedTest =
    val qc2 = EPOCH_BOUNDARY_QC.with("view", 2).with("block", 2)
    val qc5 = EPOCH_BOUNDARY_QC.with("view", 5).with("block", 5)
    val at3 = apply_pacemaker(init_pacemaker(1, GENESIS_QC), ReceivedQC(qc2))
    val at6 = apply_pacemaker(at3.pacemaker, ReceivedQC(qc5))
    all {
      at3.pacemaker.cur_view == 3,
      at3.effects.select(effect => effect == send_to(All, QCMsg(qc2))).length() == 0,
      at6.pacemaker.cur_view == 6,
      at6.pacemaker.scheduled_epoch == Some(1),
      at6.effects.select(effect => effect == send_to(All, QCMsg(qc5))).length() == 0,
    }

  run epochQcAfterTcIsNotRelayedTest =
    val tc = { certificate: { signature: QuorumCert(CORRECT) }, view: 4 }
    val entered = apply_pacemaker(init_pacemaker(1, GENESIS_QC), ReceivedTC(tc))
    val received = apply_pacemaker(entered.pacemaker, ReceivedQC(EPOCH_BOUNDARY_QC))
    all {
      received.pacemaker.cur_view == 4,
      received.pacemaker.high_qc == EPOCH_BOUNDARY_QC,
      received.effects == [],
      received.out == NoPacemakerOutput,
    }

  run invalidEpochQcIsIgnoredTest =
    val initial = init_pacemaker(1, GENESIS_QC)
    Set(InvalidCert, QuorumCert(Set(1, 2))).forall(signature =>
      val invalid = EPOCH_BOUNDARY_QC.with("certificate", { signature: signature })
      apply_pacemaker(initial, ReceivedQC(invalid)) == pacemaker_no_change(initial))

  // The faulty collector n0 reveals QC(3) only to n1 after receiving all honest votes.
  // Honest nodes relay the QC and enter view 4 through message delivery alone.
  run epochQcReachesAllHonestNodesTest =
    val vote = VoteMsg({ view: EPOCH_BOUNDARY_QC.view, block: EPOCH_BOUNDARY_QC.block })
    val message = QCMsg(EPOCH_BOUNDARY_QC)
    init
      .then(happy_until(3))
      .then(checked_step(1))
      .then(checked_step(2))
      .then(checked_step(3))
      .expect(CORRECT.forall(id => view_of(id) == 3 and voted_of(id) == 3))
      .expect(CORRECT.forall(id => net.inbox.get(0).select(packet => packet == { sender: id, msg: vote }).length() == 1))
      .then(inject(1, { sender: 0, msg: message }))
      .then(checked_step(1))
      .expect(view_of(1) == 4 and view_of(2) == 3 and view_of(3) == 3)
      .expect(Set(2, 3).forall(id => net.inbox.get(id).select(packet => packet == { sender: 1, msg: message }).length() == 1))
      .then(checked_step(2))
      .then(checked_step(3))
      .expect(CORRECT.forall(id => view_of(id) == 4 and high_qc_of(id) == EPOCH_BOUNDARY_QC))
      // Drain self-delivery and duplicates to check that rebroadcasting terminates.
      .then(CORRECT.size().reps(_ => checked_step(1).then(checked_step(2)).then(checked_step(3))))
      .expect(CORRECT.forall(id => not(has_pending_inputs(id)) and view_of(id) == 4))

  def proposal(hash: Hash, view: View, justify: CertifiedBlock): Proposal =
    {
      block: create_leaf(hash, justify.block, justify, all_blocks(nodes_states).get(justify.block).height + 1),
      view: view,
    }

  // A rejected proposal is still stored and passed to update, so update alone must keep the lock
  // from going down. After view 2 n1 is locked on QC(1) and has Proposal(v3) of n3 in its inbox.
  // n1 also gets a second proposal of n3 for view 3 built on the genesis QC (equivocation; n3 is
  // correct in this module, the test only exercises the replica). The fake one is buffered until
  // view 3, the real one moves n1 to view 3 with a vote and the lock QC(2), then the fake one is
  // replayed, rejected (already voted in view 3) and passed to update, which must keep QC(2).
  run lockNeverDecreasesTest =
    init
      .then(happy_until(3))
      .expect(lock_of(1).view == 1)
      .then(inject(1, { sender: 3, msg: ProposalMsg(proposal(100, 3, GENESIS_QC)) }))
      .then(6.reps(_ => checked_step(1)))
      .expect(view_of(1) == 3)
      .expect(voted_of(1) == 3)
      .expect(lock_of(1).view == 2)
      // The fake block reached update: blocks are stored only together with update.
      .expect(nodes_states.get(1).kv.block_by_hash.keys().contains(100))

  // After view 1 n2 holds QC(1) and has broadcast Proposal(v2). The faulty n0 sends n1 its own
  // proposal for view 2 built on the same QC(1), although the leader of view 2 is n2. n1 handles
  // the fake one first (it is at the queue head), drops it without processing its QC, and then
  // votes for the real proposal of n2.
  run proposalFromNonLeaderIsIgnoredTest =
    init
      .then(happy_view(1))
      .then(inject(1, { sender: 0, msg: ProposalMsg(proposal(100, 2, high_qc_of(2))) }))
      .then(apply_step(1, false))
      .expect(voted_of(1) == 1)
      .expect(view_of(1) == 1)
      .expect(high_qc_of(1).view == 0)
      .then(apply_step(1, false))
      .expect(voted_of(1) == 2)
      .expect(view_of(1) == 2)

  // A replica does not vote for a block whose justify is below its lock. After view 2 n1 is locked
  // on QC(1) and has Proposal(v3) of n3 in its inbox. n1 also gets a second proposal of n3 for view 3
  // built on the genesis QC (equivocation; n3 is correct in this module). Its view timer moves it to
  // view 3 before it handles the real proposal: the fake one is buffered, n1 times out of view 2,
  // enters view 3, the fake one is replayed and must be rejected; then n1 votes for the real one.
  run voteRespectsLockTest =
    init
      .then(happy_until(3))
      .expect(lock_of(1).view == 1)
      .then(inject(1, { sender: 3, msg: ProposalMsg(proposal(100, 3, GENESIS_QC)) }))
      .then(fire_view_timer(1))
      .then(3.reps(_ => checked_step(1)))
      // The fake block was handled in view 3: it is stored, and n1 did not vote for it.
      .expect(view_of(1) == 3)
      .expect(nodes_states.get(1).kv.block_by_hash.keys().contains(100))
      .expect(voted_of(1) == 2)
      .then(checked_step(1))
      .expect(voted_of(1) == 3)
      .expect(lock_of(1).view == 2)

  def vote_packet(sender: NodeID, view: View, block: Hash): Packet =
    { sender: sender, msg: VoteMsg({ view: view, block: block }) }

  def stored(id: NodeID, hash: Hash): bool =
    nodes_states.get(id).kv.block_by_hash.keys().contains(hash)

  pure val SYNC_FIRST = generate_next_block(init_block_generator(GENESIS), GENESIS.hash, GENESIS_QC, 1)
  pure val SYNC_BLOCK_1 = SYNC_FIRST.block
  pure val SYNC_QC_1: CertifiedBlock = {
    certificate: { signature: QuorumCert(CORRECT) }, block: SYNC_BLOCK_1.hash, view: 1
  }
  pure val SYNC_SECOND = generate_next_block(SYNC_FIRST.generator, SYNC_BLOCK_1.hash, SYNC_QC_1, 2)
  pure val SYNC_BLOCK_2 = SYNC_SECOND.block
  pure val SYNC_QC_2: CertifiedBlock = {
    certificate: { signature: QuorumCert(CORRECT) }, block: SYNC_BLOCK_2.hash, view: 2
  }
  pure val SYNC_THIRD = generate_next_block(SYNC_SECOND.generator, SYNC_BLOCK_2.hash, SYNC_QC_2, 3)
  pure val SYNC_BLOCK_3 = SYNC_THIRD.block
  pure val SYNC_GENERATOR = SYNC_THIRD.generator
  pure val SYNC_SOURCE = Map(
    GENESIS.hash -> GENESIS,
    SYNC_BLOCK_1.hash -> SYNC_BLOCK_1,
    SYNC_BLOCK_2.hash -> SYNC_BLOCK_2,
    SYNC_BLOCK_3.hash -> SYNC_BLOCK_3
  )

  // QC(3) must wait for the full chain, including when a TC already moved us to view 8.
  run qcChainIsProcessedBeforeAdvanceTest =
    Set(0, 8).forall(view =>
      val initial = init_executor(1)
      val started =
        if (view == 0) state_machine_no_change(initial.sm, initial.kv, SYNC_GENERATOR)
        else apply_state_machine(initial.sm, initial.kv, NewTC({
          certificate: { signature: QuorumCert(CORRECT) }, view: view
        }), SYNC_GENERATOR)
      val input = NewQC(EPOCH_BOUNDARY_QC)
      val waiting = apply_state_machine(started.sm, started.kv, input, started.generator)
      val fetched = process_blocksync({ requested: Set(SYNC_BLOCK_3.hash) }, waiting.kv, SYNC_SOURCE)
      val processed = fetched.inputs.foldl(waiting, (acc, event) => apply_state_machine(acc.sm, acc.kv, event, acc.generator))
      val resumed = apply_state_machine(processed.sm, processed.kv, input, processed.generator)
      all {
        waiting.sm.pacemaker.cur_view == view,
        waiting.sm.pacemaker.high_qc == GENESIS_QC,
        waiting.sm.consensus.exec_height == 0,
        waiting.sync == [SYNC_BLOCK_3.hash],
        waiting.sm.keeper.by_block.get(SYNC_BLOCK_3.hash) == [input],
        fetched.inputs == [BlockSynced(SYNC_BLOCK_1), BlockSynced(SYNC_BLOCK_2), BlockSynced(SYNC_BLOCK_3)],
        processed.sm.pacemaker.cur_view == (if (view == 0) 3 else view),
        processed.sm.pacemaker.high_qc == SYNC_QC_2,
        processed.sm.consensus.exec_hash == SYNC_BLOCK_1.hash,
        processed.kv.committed_branch == [SYNC_BLOCK_1.hash],
        processed.replay == [input],
        processed.sm.keeper.by_block.keys() == Set(),
        resumed.sm.pacemaker.cur_view == (if (view == 0) 4 else view),
        resumed.sm.pacemaker.high_qc == EPOCH_BOUNDARY_QC,
        resumed.kv.committed_branch == [SYNC_BLOCK_1.hash],
        apply_state_machine(resumed.sm, resumed.kv, input, resumed.generator) == state_machine_no_change(resumed.sm, resumed.kv, resumed.generator),
      })

  run statusWaitsForBlockTest =
    val initial = init_executor(0)
    val started = apply_state_machine(initial.sm, initial.kv, NewTC({
      certificate: { signature: QuorumCert(CORRECT) }, view: 4
    }), SYNC_GENERATOR)
    val input = NewStatus({ sender: 2, qc: SYNC_QC_2, view: 4 })
    val waiting = apply_state_machine(started.sm, started.kv, input, started.generator)
    val fetched = process_blocksync({ requested: Set(SYNC_BLOCK_2.hash) }, waiting.kv, SYNC_SOURCE)
    val processed = fetched.inputs.foldl(waiting, (acc, event) => apply_state_machine(acc.sm, acc.kv, event, acc.generator))
    val resumed = apply_state_machine(processed.sm, processed.kv, input, processed.generator)
    all {
      waiting.sm.pacemaker.cur_view == 4,
      waiting.sm.pacemaker.high_qc == GENESIS_QC,
      waiting.sync == [SYNC_BLOCK_2.hash],
      waiting.sm.keeper.by_block.get(SYNC_BLOCK_2.hash) == [input],
      processed.replay == [input],
      processed.sm.keeper.by_block.keys() == Set(),
      resumed.sm.pacemaker.cur_view == 4,
      resumed.sm.pacemaker.high_qc == SYNC_QC_2,
      resumed.kv.block_by_hash.get(SYNC_BLOCK_2.hash) == SYNC_BLOCK_2,
    }

  // The new QC can certify another branch rooted at an already processed ancestor.
  run qcOnAnotherBranchUsesStoredAncestorTest =
    val initial = init_executor(1)
    val first = apply_state_machine(initial.sm, initial.kv, BlockSynced(SYNC_BLOCK_1), SYNC_GENERATOR)
    val second = apply_state_machine(first.sm, first.kv, BlockSynced(SYNC_BLOCK_2), first.generator)
    val known = apply_state_machine(second.sm, second.kv, NewQC(SYNC_QC_2), second.generator)
    val generated = generate_next_block(known.generator, SYNC_BLOCK_1.hash, SYNC_QC_1, 2)
    val fork = generated.block
    val qc = EPOCH_BOUNDARY_QC.with("block", fork.hash)
    val waiting = apply_state_machine(known.sm, known.kv, NewQC(qc), generated.generator)
    val fetched = process_blocksync({ requested: Set(fork.hash) }, waiting.kv, SYNC_SOURCE.put(fork.hash, fork))
    val processed = apply_state_machine(waiting.sm, waiting.kv, BlockSynced(fork), waiting.generator)
    val resumed = apply_state_machine(processed.sm, processed.kv, NewQC(qc), processed.generator)
    all {
      waiting.sm.pacemaker.high_qc == SYNC_QC_2,
      waiting.sync == [fork.hash],
      fetched.inputs == [BlockSynced(fork)],
      processed.replay == [NewQC(qc)],
      resumed.sm.pacemaker.high_qc == qc,
      resumed.sm.pacemaker.cur_view == 4,
      resumed.kv.block_by_hash.keys().contains(SYNC_BLOCK_2.hash),
      resumed.kv.block_by_hash.keys().contains(fork.hash),
    }

  // A proposal can supply a block while the QC is waiting for blocksync.
  run proposalReleasesBufferedQcTest =
    val initial = init_executor(3)
    val started = apply_state_machine(initial.sm, initial.kv, ViewTimerFired(0), SYNC_GENERATOR)
    val input = NewQC(SYNC_QC_1)
    val waiting = apply_state_machine(started.sm, started.kv, input, started.generator)
    val received = apply_state_machine(waiting.sm, waiting.kv, NewProposal({
      sender: 1, proposal: { block: SYNC_BLOCK_1, view: 1 }
    }), waiting.generator)
    val resumed = apply_state_machine(received.sm, received.kv, input, received.generator)
    all {
      waiting.sync == [SYNC_BLOCK_1.hash],
      received.sm.consensus.voted_view == 1,
      received.kv.block_by_hash.get(SYNC_BLOCK_1.hash) == SYNC_BLOCK_1,
      received.sm.keeper.by_block.keys() == Set(),
      received.replay == [input],
      resumed.sm.pacemaker.cur_view == 2,
      resumed.sm.pacemaker.high_qc == SYNC_QC_1,
    }

  run invalidInputsDoNotRequestBlocksTest =
    val initial = init_executor(0)
    val invalid = SYNC_QC_1.with("certificate", { signature: InvalidCert })
    Set(
      NewQC(invalid),
      NewStatus({ sender: 1, qc: invalid, view: 4 }),
      NewStatus({ sender: 1, qc: SYNC_QC_1, view: 3 }),
      NewProposal({ sender: 0, proposal: { block: SYNC_BLOCK_2, view: 2 } }),
      NewProposal({ sender: 2, proposal: { block: SYNC_BLOCK_2.with("justify", invalid), view: 2 } }),
      NewProposal({ sender: 2, proposal: { block: SYNC_BLOCK_2.with("parent", 999), view: 2 } }),
      BlockSynced(SYNC_BLOCK_2),
      BlockSynced(SYNC_BLOCK_1.with("height", 2))
    ).forall(input => apply_state_machine(initial.sm, initial.kv, input, SYNC_GENERATOR) == state_machine_no_change(initial.sm, initial.kv, SYNC_GENERATOR))


  run leaderProposesAfterSyncTest =
    val h1 = SYNC_BLOCK_1.hash
    val qc: CertifiedBlock = {
      certificate: { signature: QuorumCert(Set(0, 1, 3)) }, block: h1, view: 1
    }
    val duplicate_vote = vote_packet(1, 1, h1)
    init
      .then(3.reps(_ => checked_step(1)))
      .expect(stored(1, h1))
      .then(clear_inbox(2))
      .then(inject(2, vote_packet(0, 1, h1)))
      .then(inject(2, vote_packet(1, 1, h1)))
      .then(inject(2, vote_packet(3, 1, h1)))
      .then(5.reps(_ => checked_step(2)))
      .expect(nodes_states.get(2).sm.keeper.by_block.get(h1) == [NewQC(qc)])
      .expect(view_of(2) == 1)
      .expect(high_qc_of(2) == GENESIS_QC)
      .expect(not(stored(2, h1)))
      .expect(not(leader_finished(2)))
      .expect(has_sync_requests(2))
      .expect(nodes_states.get(2).sm.keeper.by_block.keys() == Set(h1))
      .expect(nodes_states.get(2).queue == [] and net.inbox.get(2) == [])
      .then(inject(2, duplicate_vote))
      .then(synchronize_node(2)).expect(safety_inv)
      .expect(nodes_states.get(2).queue == [packet_to_input(duplicate_vote), BlockSynced(SYNC_BLOCK_1)])
      .expect(not(has_sync_requests(2)))
      .then(checked_step(2))
      .expect(not(stored(2, h1)))
      .expect(nodes_states.get(2).queue == [BlockSynced(SYNC_BLOCK_1)])
      .then(checked_step(2))
      .expect(stored(2, h1))
      .expect(nodes_states.get(2).queue == [NewQC(qc)])
      .expect(nodes_states.get(2).sm.keeper.by_block.keys() == Set())
      .expect(not(leader_finished(2)))
      .then(checked_step(2))
      .expect(view_of(2) == 2)
      .expect(high_qc_of(2) == qc)
      .expect(not(leader_finished(2)))
      .expect(nodes_states.get(2).sm.pending_proposal_view == Some(2))
      .then(checked_step(2))
      .expect(leader_finished(2))
      .expect(nodes_states.get(2).sm.pending_proposal_view == None)
      .expect(nodes_states.get(2).sm.keeper.by_block.keys() == Set())
      .expect(net.inbox.get(3).select(p => p.msg == ProposalMsg(proposal(2, 2, high_qc_of(2)))).length() == 1)
  run proposalWaitsForCommandTest =
    val initial = init_executor(1)
    val generator = init_block_generator(GENESIS)
    val requested = apply_state_machine(initial.sm, initial.kv, ViewTimerFired(0), generator)
    val repeated = apply_state_machine(requested.sm, requested.kv, LockTimerFired(1), generator)
    val command = generate_command(generator)
    val proposed = apply_state_machine(repeated.sm, repeated.kv, NewCmd({ view: 1, cmd: command.cmd }), command.generator)
    val duplicate = apply_state_machine(proposed.sm, proposed.kv, NewCmd({ view: 1, cmd: command.cmd }), proposed.generator)
    all {
      requested.request_cmd == Some(1),
      requested.net == [],
      requested.sm.pending_proposal_view == Some(1),
      repeated.request_cmd == None,
      proposed.sm.pending_proposal_view == None,
      proposed.sm.consensus.proposed_view == 1,
      proposed.net.length() == 1,
      proposed.generator.blocks.get(1).cmd == command.cmd,
      duplicate == state_machine_no_change(proposed.sm, proposed.kv, proposed.generator),
    }

  run staleCommandDoesNotProposeTest =
    val initial = init_executor(1)
    val generator = init_block_generator(GENESIS)
    val requested = apply_state_machine(initial.sm, initial.kv, ViewTimerFired(0), generator)
    val stale = apply_state_machine(requested.sm, requested.kv, NewCmd({ view: 0, cmd: 99 }), generator)
    val advanced = apply_state_machine(stale.sm, stale.kv, ViewTimerFired(1), generator)
    val late = apply_state_machine(advanced.sm, advanced.kv, NewCmd({ view: 1, cmd: 1 }), generator)
    all {
      stale == state_machine_no_change(requested.sm, requested.kv, generator),
      advanced.sm.pending_proposal_view == None,
      late.net == [],
      late.sm.consensus.proposed_view == 0,
      late.generator == generator,
    }

  run commandAllocationPrecedesBlockGenerationTest =
    val initial = init_executor(1)
    val generator = init_block_generator(GENESIS)
    val network = { inbox: Set(0, 1, 2, 3).mapBy(_ => []) }
    val requested = apply_state(initial, network, generator)
    val proposed = apply_state(requested.state, requested.net, requested.generator)
    all {
      requested.generator.next_cmd == generator.next_cmd + 1,
      requested.generator.next_hash == generator.next_hash,
      requested.state.queue == [NewCmd({ view: 1, cmd: generator.next_cmd })],
      proposed.generator.next_cmd == requested.generator.next_cmd,
      proposed.generator.next_hash == generator.next_hash + 1,
      proposed.generator.blocks.get(generator.next_hash).cmd == generator.next_cmd,
    }

}
