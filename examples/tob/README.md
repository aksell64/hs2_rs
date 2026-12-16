# Total-order broadcast on top of HotStuff-2

The total-order broadcast abstraction from *Introduction to Reliable and Secure
Distributed Programming* (Cachin, Guerraoui, Rodrigues), built on consensus nodes.
A cluster of four nodes runs in a single process.

| Module interface          | Implementation                          |
|---------------------------|-----------------------------------------|
| `⟨tob, Broadcast \| m⟩`   | `Tob::broadcast` → `Client::propose`    |
| `⟨tob, Deliver \| p, m⟩`  | `Output::on_committed` → `Tob::deliver` |

## Project layout

```
src/lib.rs    Message, Batch (command), BatchMempool, Deliveries (Output), Tob, spawn_cluster
src/main.rs   each node broadcasts 5 messages, and all nodes print their delivery order
```

A consensus command is a batch of messages (`Batch`). Empty batches are valid,
so the leader always has something to propose, even when its mempool is empty.

## Running

```bash
cargo run -p tob
```

```
node 0: 2/m0 2/m1 ... 1/m4
...
all 4 nodes delivered 20 messages in the same order
```

## Limitations

- Signatures are mocks (`TestScheme`), and the network uses `MemoryNetwork`
  within a single process.
- A message enters only its originating node's mempool and is proposed when
  that node becomes the leader.
- The mempool removes messages when they are proposed and does not requeue them:
  if the leader's block is not committed (for example, because the next leader
  crashes), its messages are lost, violating validity.
- While mempools are empty, leaders continuously propose empty batches.
