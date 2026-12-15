module executor {
  import types.* from "./types"
  import storage.* from "./storage"
  import consensus.* from "./consensus"
  import pacemaker.* from "./pacemaker"
  import collector.* from "./collector"
  import sm.* from "./sm"
  import network.* from "./network"
  import effects.* from "./effects"

  type Executor = {
    node_id: NodeID,
    sm: StateMachine,
    kv: KVStorage,
    queue: List[StateMachineInput],
    view_timers: Set[View],
    lock_timer: Option[View],
  }

  type StepResult = {
    state: Executor,
    net: Network,
    sync: List[Hash],
    generator: BlockGenerator,
  }

  pure def packet_to_input(packet: Packet): StateMachineInput =
    match packet.msg {
      | ProposalMsg(proposal) => NewProposal({ sender: packet.sender, proposal: proposal })
      | VoteMsg(vote) => NewVote({ sender: packet.sender, vote: vote })
      | WishMsg(view) => NewWish({ sender: packet.sender, view: view })
      | StatusMsg(status) => NewStatus({ sender: packet.sender, qc: status.qc, view: status.view })
      | TCMsg(tc) => NewTC(tc)
      | QCMsg(qc) => NewQC(qc)
    }

  pure def pop_from_network(state: Executor, net: Network): { input: Option[StateMachineInput], net: Network } =
    val inbox = if (net.inbox.keys().contains(state.node_id)) net.inbox.get(state.node_id) else []
    if (inbox.length() == 0)
      { input: None, net: net }
    else
      {
        input: Some(packet_to_input(inbox.head())),
        net: net.with("inbox", net.inbox.put(state.node_id, inbox.tail())),
      }

  pure def pop_from_network_by_index(
    state: Executor,
    net: Network,
    index: int
  ): { input: Option[StateMachineInput], net: Network } =
    val inbox = if (net.inbox.keys().contains(state.node_id)) net.inbox.get(state.node_id) else []
    if (inbox.length() == 0)
      { input: None, net: net }
    else
      val remaining = inbox.slice(0, index).concat(inbox.slice(index + 1, inbox.length()))
      {
        input: Some(packet_to_input(inbox.nth(index))),
        net: net.with("inbox", net.inbox.put(state.node_id, remaining)),
      }

  pure def push_to_queue(state: Executor, input: StateMachineInput): Executor =
    state.with("queue", state.queue.append(input))

  pure def push_to_queue_front(state: Executor, input: StateMachineInput): Executor =
    state.with("queue", [input].concat(state.queue))

  pure def pop_from_queue(state: Executor): { input: Option[StateMachineInput], state: Executor } =
    if (state.queue.length() == 0)
      { input: None, state: state }
    else
      { input: Some(state.queue.head()), state: state.with("queue", state.queue.tail()) }

  pure def apply_timer(state: Executor, t: TimerCommand): Executor =
    match t {
      | SetViewTimer(v) => state.with("view_timers", state.view_timers.union(Set(v)))
      | SetLockTimer(v) => state.with("lock_timer", Some(v))
      | ClearLockTimer(v) => if (state.lock_timer == Some(v)) state.with("lock_timer", None) else state
      | ClearViewTimersBelow(v) => state.with("view_timers", state.view_timers.filter(w => w >= v))
    }

  pure def apply_state(state: Executor, net: Network, generator: BlockGenerator): StepResult =
    val popped = pop_from_queue(state)
    match popped.input {
      | Some(input) =>
        val res = apply_state_machine(popped.state.sm, popped.state.kv, input, generator)
        val updated = popped.state.with("sm", res.sm).with("kv", res.kv)
        val replayed = res.replay.foldl(updated, push_to_queue_front)
        val requested = match res.request_cmd {
          | None => { state: replayed, generator: res.generator }
          | Some(view) =>
            val command = generate_command(res.generator)
            {
              state: push_to_queue_front(replayed, NewCmd({ view: view, cmd: command.cmd })),
              generator: command.generator,
            }
        }
        val applied_state = res.timers.foldl(requested.state, apply_timer)
        val applied_network = res.net.foldl(net, (acc_net, env) => send(acc_net, state.node_id, env.to, env.msg))
        {
          state: applied_state,
          net: applied_network,
          sync: res.sync,
          generator: requested.generator,
        }
      | None => { state: popped.state, net: net, sync: [], generator: generator }
    }
}
