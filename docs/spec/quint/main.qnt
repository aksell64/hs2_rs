module main {
  import types.* from "./types"
  import storage.* from "./storage"
  import driver.* from "./driver"
  import effects.* from "./effects"
  import network.* from "./network"
  import pacemaker.* from "./pacemaker"
  import state_machine.* from "./sm"
  import invariants.* from "./invariants"
  import blocksync.* from "./blocksync"

  pure val NODES: Set[NodeID] = 0.to(committee_size - 1)
  const FAULTY: Set[NodeID]

  // Mutants only (tools/mutants.py): nodes that run the protocol with a Byzantine strategy
  // applied to their code and are excluded from the invariants. Set() in every model;
  // a strategy run sets it together with FAULTY = Set().
  const BYZANTINE: Set[NodeID]

  pure val RUNNING: Set[NodeID] = NODES.exclude(FAULTY)
  pure val CORRECT: Set[NodeID] = RUNNING.exclude(BYZANTINE)
  // Allow generated faulty votes and proposals this many views ahead of the highest current view.
  pure val VIEW_WINDOW: View = 2
  pure val HASH_WINDOW: int = 2
  const FAULTY_PERCENT: int
  const TIMER_PERCENT: int

  pure val GENESIS_QC: CertifiedBlock = {
    certificate: { signature: QuorumCert(NODES) },
    block: 0,
    view: 0,
  }

  pure val GENESIS: Block = { hash: 0, cmd: 0, parent: -1, height: 0, justify: GENESIS_QC }

  var nodes_states: NodeID -> NodeState

  // Fields of each node before the last model step, used by monotonicity checks.
  var prev_nodes_states: NodeID -> StateSnapshot
  var net: Network
  var blocksyncs: NodeID -> BlockSync
  var block_generator: BlockGenerator

  var qc_views: QCViewCollector
  var all_qcs: Set[CertifiedBlock]

  val max_view: View =
    nodes_states.keys().fold(0, (highest, id) =>
      val view = nodes_states.get(id).driver.pacemaker.cur_view
      if (view > highest) view else highest
    )

  val VIEWS: Set[View] = 0.to(max_view + VIEW_WINDOW)

  pure def init_node(id: NodeID): NodeState =
    {
      node_id: id,
      driver: init_driver(id, GENESIS, GENESIS_QC),
      kv: insert_block(init_storage, GENESIS),
      queue: [ViewTimerFired(0)],
      view_timers: Set(),
      lock_timer: None,
    }

  action init = all {
    nodes_states' = RUNNING.mapBy(id => init_node(id)),
    prev_nodes_states' = RUNNING.mapBy(id => prev_state_of(init_node(id))),
    net' = { inbox: RUNNING.mapBy(_ => []) },
    qc_views' = record_qc(Map(), GENESIS_QC),
    all_qcs' = Set(GENESIS_QC),
    blocksyncs' = RUNNING.mapBy(_ => init_blocksync),
    block_generator' = init_block_generator(GENESIS),
  }

  action apply_step(id: NodeID, fifo_net: bool): bool = {
    val node = nodes_states.get(id)
    val inbox = net.inbox.get(id)
    val packet_indices =
      if (inbox.length() == 0) Set(0)
      else if (fifo_net) Set(inbox.length() - 1)
      else inbox.indices()
    nondet packet_index = packet_indices.oneOf()
    val received = pop_from_network_by_index(node, net, packet_index)
    val queued =
      match received.input {
        | Some(input) => push_to_queue(node, input)
        | None => node
      }
    val result = apply_state(queued, received.net, block_generator)
    all {
      nodes_states' = nodes_states.put(id, result.state),
      prev_nodes_states' = prev_states_of(nodes_states),
      net' = result.net,
      qc_views' = record_qcs_of(qc_views, result.state),
      all_qcs' = all_qcs.union(qcs_of(result.state)),
      blocksyncs' = blocksyncs.put(id, result.sync.foldl(blocksyncs.get(id), request_block)),
      block_generator' = result.generator,
    }
  }

  action synchronize_node(id: NodeID): bool =
    val node = nodes_states.get(id)
    val res = process_blocksync(blocksyncs.get(id), node.kv, all_blocks(nodes_states))
    all {
      // Skip this step if there is no work to do.
      res.blocksync != blocksyncs.get(id),
      nodes_states' = nodes_states.put(id, node.with("queue", node.queue.concat(res.inputs))),
      prev_nodes_states' = prev_states_of(nodes_states),
      net' = net,
      qc_views' = qc_views,
      all_qcs' = all_qcs,
      blocksyncs' = blocksyncs.put(id, res.blocksync),
      block_generator' = block_generator,
    }


  pure def min_view_timer(timers: Set[View]): View =
    timers.fold(-1, (m, w) => if (m == -1 or w < m) w else m)

  action fire_view_timer(id: NodeID): bool =
    val node = nodes_states.get(id)
    val v = min_view_timer(node.view_timers)
    all {
      node.view_timers.size() > 0,
      // Enforce local timer ordering: a view timer cannot fire while the lock timer is armed.
      node.lock_timer == None,
      enqueue_input(id, node.with("view_timers", node.view_timers.exclude(Set(v))), ViewTimerFired(v)),
    }

  action fire_lock_timer(id: NodeID): bool =
    val node = nodes_states.get(id)
    all {
      node.lock_timer != None,
      enqueue_input(id, node.with("lock_timer", None), LockTimerFired(node.lock_timer.unwrap())),
    }

  action fire_timer(id: NodeID): bool = any {
    fire_view_timer(id),
    fire_lock_timer(id),
  }

  def faulty_votes(generator: BlockGenerator): Set[Packet] =
    val hashes = 1.to(generator.next_hash - 1 + HASH_WINDOW)
    tuples(FAULTY, VIEWS, hashes).map(t => { sender: t._1, msg: VoteMsg({ view: t._2, block: t._3 }) })

  def faulty_proposals(qcs: Set[CertifiedBlock], generator: BlockGenerator): Set[Packet] =
    val blocks = generator.blocks
    val existing = tuples(FAULTY, VIEWS, blocks.keys().exclude(Set(GENESIS.hash)))
      .filter(t => leader(t._2) == t._1)
      .map(t => {
        sender: t._1,
        msg: ProposalMsg({ block: blocks.get(t._3), view: t._2 }),
      })
    val fresh = tuples(FAULTY, VIEWS, qcs)
      .filter(t => leader(t._2) == t._1 and blocks.keys().contains(t._3.block))
      .map(t => {
        sender: t._1,
        msg: ProposalMsg({
          block: {
            hash: generator.next_hash,
            cmd: generator.next_cmd,
            parent: t._3.block,
            height: blocks.get(t._3.block).height + 1,
            justify: t._3,
          },
          view: t._2,
        }),
      })
    existing.union(fresh)

  pure def faulty_qcs(qcs: Set[CertifiedBlock]): Set[Packet] =
    tuples(FAULTY, qcs).map(t => { sender: t._1, msg: QCMsg(t._2) })

  action deliver_faulty(id: NodeID): bool = {
    val packets = faulty_votes(block_generator)
      .union(faulty_proposals(all_qcs, block_generator))
      .union(faulty_qcs(all_qcs))
    nondet packet = packets.oneOf()
    val updated_generator = match packet.msg {
      | ProposalMsg(proposal) =>
        if (proposal.block.hash == block_generator.next_hash)
          generate_block(block_generator, proposal.block.parent, proposal.block.justify, proposal.block.height).generator
        else
          block_generator
      | _ => block_generator
    }
    all {
      nodes_states' = nodes_states.put(id, push_to_queue(nodes_states.get(id), packet_to_input(packet))),
      prev_nodes_states' = prev_states_of(nodes_states),
      net' = net,
      qc_views' = qc_views,
      all_qcs' = all_qcs,
      blocksyncs' = blocksyncs,
      block_generator' = updated_generator,
    }
  }

  def has_pending_inputs(id: NodeID): bool =
    nodes_states.get(id).queue.length() > 0 or net.inbox.get(id).length() > 0

  def has_sync_requests(id: NodeID): bool =
    blocksyncs.get(id).requested.size() > 0

  def has_active_timer(id: NodeID): bool =
    nodes_states.get(id).view_timers.size() > 0 or nodes_states.get(id).lock_timer != None

  // Select nodes with potential work for this step.
  def candidate_nodes(dice: int): Set[NodeID] =
    RUNNING.filter(id => or {
      has_pending_inputs(id),
      has_sync_requests(id),
      dice < TIMER_PERCENT and has_active_timer(id),
      dice < FAULTY_PERCENT,
    })

  action step = {
    nondet dice = 0.to(99).oneOf()
    val candidates = candidate_nodes(dice)
    nondet id = (if (candidates.size() > 0) candidates else RUNNING).oneOf()
    any {
      all { has_pending_inputs(id) or candidates.size() == 0, apply_step(id, false) },
      all { dice < FAULTY_PERCENT, deliver_faulty(id) },
      all { dice < TIMER_PERCENT, fire_timer(id) },
      synchronize_node(id),
    }
  }

  def leader_finished(v: View): bool =
    val l = leader(v)
    if (FAULTY.contains(l))
      true
    else
      val driver = nodes_states.get(l).driver
      driver.pacemaker.cur_view > v or driver.consensus.proposed_view >= v


  def view_timer_ready_stabilized(id: NodeID): bool =
    val node = nodes_states.get(id)
    and {
      // The node is in some view v and its slot for v is running.
      node.view_timers.size() > 0,
      // Enforce local timer ordering: a view timer cannot fire while the lock timer is armed.
      node.lock_timer == None,
      // Process all pending inputs before the timer fires to avoid losing useful work.
      not(has_pending_inputs(id)),
      // In the first epoch after GST, an honest leader's proposal reaches the node
      // before its view timer fires.
      leader_finished(min_view_timer(node.view_timers)),
    }

  def candidate_nodes_fair(dice: int): Set[NodeID] =
    RUNNING.filter(id => or {
      has_pending_inputs(id),
      has_sync_requests(id),
      view_timer_ready_stabilized(id),
      nodes_states.get(id).lock_timer != None,
      dice < FAULTY_PERCENT,
    })

  // Model a step as if the network were stable, after GST.
  action step_stabilized = {
    nondet dice = 0.to(99).oneOf()
    val candidates = candidate_nodes_fair(dice)
    nondet id = (if (candidates.size() > 0) candidates else RUNNING).oneOf()
    any {
      all { has_pending_inputs(id) or candidates.size() == 0, apply_step(id, true) },
      all { dice < FAULTY_PERCENT, deliver_faulty(id) },
      all { view_timer_ready_stabilized(id), fire_view_timer(id) },
      fire_lock_timer(id),
      synchronize_node(id),
    }
  }

  action step_stabilized_honest = {
    val candidates = RUNNING.filter(id => has_pending_inputs(id) or has_sync_requests(id))
    nondet id = (if (candidates.size() > 0) candidates else RUNNING).oneOf()
    any {
      apply_step(id, false),
      synchronize_node(id),
    }
  }

  action enqueue_input(id: NodeID, node: NodeState, input: DriverInput): bool = all {
    nodes_states' = nodes_states.put(id, push_to_queue(node, input)),
    prev_nodes_states' = prev_states_of(nodes_states),
    net' = net,
    qc_views' = qc_views,
    all_qcs' = all_qcs,
    blocksyncs' = blocksyncs,
    block_generator' = block_generator,
  }

  val agreement_inv = agreement(CORRECT.mapBy(id => nodes_states.get(id)))

  val lock_monotonic_inv = CORRECT.forall(id => monotony_of_lock(nodes_states.get(id), prev_nodes_states.get(id)))

  val voted_view_monotonic_inv = CORRECT.forall(id => monotony_of_voted_view(nodes_states.get(id), prev_nodes_states.get(id)))

  val high_qc_monotonic_inv = CORRECT.forall(id => monotony_of_high_qc(nodes_states.get(id), prev_nodes_states.get(id)))

  val exec_monotonic_inv = CORRECT.forall(id => monotony_of_executed_blocks(nodes_states.get(id), prev_nodes_states.get(id)))

  val once_qc_in_view_inv = once_qc_in_view(qc_views)

  val lock_protection_inv = lock_protection(qc_views, all_blocks(nodes_states))

  val ancestry_inv = certified_extends_justify(qc_views, all_blocks(nodes_states))

  val block_dependencies_inv = CORRECT.forall(id => block_dependencies_ready(nodes_states.get(id)))

  val safety_inv = and {
    agreement_inv,
    lock_monotonic_inv,
    voted_view_monotonic_inv,
    high_qc_monotonic_inv,
    exec_monotonic_inv,
    once_qc_in_view_inv,
    lock_protection_inv,
    ancestry_inv,
    block_dependencies_inv,
  }

  val no_commit_witness = CORRECT.forall(id => nodes_states.get(id).kv.committed_branch.length() == 0)

  val blocksync_requested_witness = CORRECT.exists(id => has_sync_requests(id))

  val epoch_qc_relay_witness =
    net.inbox.keys().exists(id => net.inbox.get(id).indices().exists(index =>
      val packet = net.inbox.get(id)[index]
      CORRECT.contains(packet.sender) and match packet.msg {
        | QCMsg(qc) => (qc.view + 1) % epoch_length == 0
        | _ => false
      }))

  // Tail-forking: the block certified in view v is dropped by the certified block of view v + 1.
  val tail_fork_witness =
    val blocks = all_blocks(nodes_states)
    qc_views.keys().exists(v => qc_views.keys().contains(v + 1) and
      qc_views.get(v).exists(b => qc_views.get(v + 1).exists(c =>
        blocks.keys().contains(c) and blocks.get(c).parent != b)))
}
