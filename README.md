# HotStuff-2 in Rust: Research Implementation

[![CI](https://github.com/aksell64/hs2_rs/actions/workflows/ci.yml/badge.svg)](https://github.com/aksell64/hs2_rs/actions/workflows/ci.yml)

> [!IMPORTANT]
> This is a research implementation. It is not production-ready and must not be used in production systems.

A Rust implementation of chained HotStuff-2 Byzantine fault tolerant consensus. The project combines a Quint specification, safety and liveness proofs, and deterministic simulation testing with Byzantine behaviors and reproducible traces.

- [Protocol pseudocode](docs/spec/protocol.md)
- [Quint specification](docs/spec/quint/README.md)
- [Quint MBT](consensus/tests/mbt/main.rs)
- [Rust implementation](consensus/src/lib.rs)
- [Deterministic simulation testing (DST)](consensus/tests/simulator/README.md)
- [Safety and liveness proofs](docs/spec/proofs.md)

## Overview

This project optimizes HotStuff-2 [[1]](https://eprint.iacr.org/2023/397) into a chained variant using the pipelining approach introduced in the original HotStuff paper [[2]](https://arxiv.org/abs/1803.05069). Voting phases are spread across successive views, so proposals for new blocks also advance the certification and commitment of earlier blocks.

In the original HotStuff-2 [[1]](https://eprint.iacr.org/2023/397), each block goes through two voting phases within a view. The current leader proposes a block `B`, collects a quorum of votes, and broadcasts `QC_v(B)`. Replicas lock on `B` and send second-phase votes to the next leader, which aggregates them into the double certificate `QC_v(QC_v(B))`. The next proposal carries this certificate, allowing replicas to commit `B`. The diagram shows this happy path for four replicas (`f = 1`, quorum = 3).

```mermaid
sequenceDiagram
    participant L1 as Leader L(v)
    participant A as Replica A
    participant L2 as Leader L(v+1)
    participant B as Replica B

    Note over L1,B: View v, phase 1
    L1->>A: Propose B
    L1->>L2: Propose B
    L1->>B: Propose B
    A->>L1: Vote for B
    L2->>L1: Vote for B
    B->>L1: Vote for B
    Note over L1: 3 votes form QC_v(B)

    Note over L1,B: View v, phase 2
    L1->>A: Prepare QC_v(B)
    L1->>L2: Prepare QC_v(B)
    L1->>B: Prepare QC_v(B)
    Note over L1,B: Lock on B
    L1->>L2: Vote2 for QC_v(B)
    A->>L2: Vote2 for QC_v(B)
    B->>L2: Vote2 for QC_v(B)
    Note over L2: 3 votes form QC_v(QC_v(B))

    Note over L1,B: View v+1
    L2->>L1: Propose B_next + double certificate
    L2->>A: Propose B_next + double certificate
    L2->>B: Propose B_next + double certificate
    Note over L1,B: Commit B
```

In the chained version, the second voting phase for one block is combined with the first phase for its child. Votes go to the next leader, which uses the resulting QC to propose a new block extending the certified parent. A proposal for `B2` carries `QC_v(B1)`, so voting for `B2` also acknowledges the certificate for `B1`. When `B3` carries `QC_{v+1}(B2)`, replicas observe certificates for the parent–child pair `B1`, `B2` in consecutive views and commit `B1`. This pipelines the work into one proposal-and-vote phase per view on the happy path.

```mermaid
sequenceDiagram
    participant L1 as Leader L(v)
    participant L2 as Leader L(v+1)
    participant L3 as Leader L(v+2)
    participant R as Replica R

    Note over L1,R: View v
    L1->>L2: Propose B1
    L1->>L3: Propose B1
    L1->>R: Propose B1
    L1->>L2: Vote for B1
    L3->>L2: Vote for B1
    R->>L2: Vote for B1
    Note over L2: 3 votes form QC_v(B1)

    Note over L1,R: View v+1
    L2->>L1: Propose B2 + QC_v(B1)
    L2->>L3: Propose B2 + QC_v(B1)
    L2->>R: Propose B2 + QC_v(B1)
    Note over L1,R: B2 extends B1, lock on B1
    L1->>L3: Vote for B2
    L2->>L3: Vote for B2
    R->>L3: Vote for B2
    Note over L3: 3 votes form QC_(v+1)(B2)

    Note over L1,R: View v+2
    L3->>L1: Propose B3 + QC_(v+1)(B2)
    L3->>L2: Propose B3 + QC_(v+1)(B2)
    L3->>R: Propose B3 + QC_(v+1)(B2)
    Note over L1,R: B3 extends B2, lock on B2, commit B1
```

## References

1. Dahlia Malkhi and Kartik Nayak. [HotStuff-2: Optimal Two-Phase Responsive BFT](https://eprint.iacr.org/2023/397).
2. Maofan Yin, Dahlia Malkhi, Michael K. Reiter, Guy Golan Gueta, and Ittai Abraham. [HotStuff: BFT Consensus in the Lens of Blockchain](https://arxiv.org/abs/1803.05069).
