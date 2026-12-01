# ZeusDB design and verification plan · 2026-11-30

A transaction evaluates an ordered program against a private snapshot of its declared keys. Reads see earlier writes in the same program. A failed condition discards all writes. A successful response, including any returned read values, must fit one serial execution that respects the order of nonoverlapping calls. Missing and present-empty values are distinct. The service supports single-key operations as transactions.

## Ownership and replication

This implementation specializes §§4–5 of the accompanying [Zeus paper](zeusdb.pdf) to a replica of every object on every admitted member. A key has one writer and all members are readers. Initially the deterministic directory driver owns every key. Each member serializes its local protocol transitions. Independent owners can execute and reliably commit disjoint transactions concurrently. A local transaction that already owns its footprint bypasses the directory. A local read-only snapshot samples all its keys in one transition when their latest versions are valid.

The service sends pending replication and ownership messages as transactions and peer replies arrive. Each destination has one exchange in flight. An owner whose replication window is full waits for validation receipts to free a slot. The retry interval paces failed exchanges and retransmits outstanding work when a peer stops advancing.

One directory driver per leased view orders ownership requests FIFO. A request names its entire finite footprint, including keys used only for predicates and returned reads. There is one outstanding acquisition per origin, with a view-scoped increasing sequence. Retries keep the same sequence. Later requests join the tail. This avoids hold-and-wait on partially acquired footprints and repeated collisions under backoff (§6.2). A reader that cannot sample all requested keys immediately enters this same queue. Continually arriving writers could otherwise invalidate that reader indefinitely.

1. The directory sends O-INV for the head request. A replica freezes admission of new local transactions, continues servicing reliable commit traffic, and acknowledges the freeze after its own earlier slots have drained. Draining includes delivery of validation to every member. No frozen replica waits for another replica to thaw to process a data message.
2. After all freeze acknowledgments, the driver sends O-VAL with the complete ownership delta and new generation. Nodes install it and acknowledge. A frozen node can receive a new owner's data once it has installed the matching generation. Retransmissions handle packet reordering.
3. The requester gets a reserved turn for the operation which caused the transfer. Start it before completing the transfer or reopening admission to competing local submissions. A blocked reader samples during this reservation. Release the roster only after every member has installed the grant and the requester has consumed its turn. A subsequent migration drains this slot as usual. Directory handoffs can pause unrelated admissions. This is a cost of the all-member barrier.

## Reliable commit and visibility

Each origin has a bounded pipeline of immutable slots, identified by view, origin incarnation and a contiguous counter. The owner evaluates each program once on its speculative prefix. One atomic YogaDB update installs the slot's whole after-image. Track its complete dependency footprint. Data messages carry the materialized result, so retries cannot repeat arithmetic or re-evaluate a condition. Each slot touching a key stamps it with the slot identity. A follower accepts a contiguous prefix from that origin and acknowledges after its own atomic installation. Collect R-ACKs from the exact roster. Publish in origin order when every member has installed the slot. Publication is the ordinary modifying transaction's linearization point. Return the saved result and send R-VAL. A replica exposes a key only when its latest installed slot is validated. An old R-VAL cannot expose a younger speculative write. Repeated validation and cumulative receipts allow the owner to discard slots after all followers have caught up. Retained storage consists of the current values, per-member watermarks, bounded in-flight slots and a checkpoint. The system does not retain a receipt for every client call.

The event that samples a valid read-only footprint is its linearization point. Publication requires installation everywhere, so every valid local key agrees with the currently published state. Overlapping pending transactions belong to the same owner. Transactions in different active pipelines have disjoint footprints, so moving a publication ahead of unrelated pending slots preserves its returned values as well as the resulting store.

## Membership, crash recovery and durability

Tube RMember/czar supplies grants and roster incarnations. Compare CzarLeaseEpoch and WithinCzarVersion for identity. Renewals extend permission within one view. Bind grants and all packet/acknowledgment identities to the local incarnation and exact roster. After stalls recheck the operating lease before serving an external result. Persist Zeus data in a separately locked YogaDB directory. Before serving, durably install the view and complete checkpoint. Tube's linearizable manifest CAS selects the checkpoint only during activation. No user transaction invokes Raft on the ordinary commit path.

On reconfiguration fence the prior view, including the prescribed lease/drift interval. Each old data member retained in the new roster seals its old disk image against further changes and reports its contiguous installed prefix per origin. Snapshot an authoritative full copy as a baseline. Collect reports from every retained old member. A fresh process with exclusive access to an authorized old disk can also contribute evidence. If there are no retained members, require at least one such sealed witness to the prior manifest. An old member that never installed that manifest can attest to the prior checkpoint as baseline. A never-installed member could not have acknowledged an old transaction. An empty brand-new disk provides no such evidence.

For each origin extend the baseline to the largest contiguous prefix in the collected reports. Use the original immutable, whole-transaction R-INVs, in pipeline order. Retain applied R-INVs on disk until validation. If any baseline lacks a slot, all-member publication of that slot was impossible, so its applied R-INV is still available at the witness reporting it. At most one bounded tail per origin requires replay. A drained ownership handoff ensures outstanding writes to the same footprint belong to one pipeline. Apply complete patches before reopening reads. Copying the highest value of each key independently could split a transaction. Publish one recovered checkpoint by Tube CAS. All new members install the same checkpoint. Delayed old packets cannot contribute to a new certificate. Restart stream counters and ownership generation in the new view namespace. This preserves both acknowledged transactions and pending transactions applied by a surviving witness, including when a different witness lacks those transactions.

### Availability during a persistent partition

An old-view commit can stall awaiting an unreachable follower. Zeus §§3.1, 4.1 and 5.1 use leased membership to change the epoch, remove excluded replicas from the follower set and replay pending invalidations applied by survivors. Ownership can transfer to a new live coordinator. Implement the same availability contract on the component that can reach a Tube Raft quorum, form a stable RMember roster, communicate among its admitted data replicas and recover authoritative old data. The network split may persist indefinitely. After the old authority expires, the authorized component must complete recovered work and serve new transactions. An excluded component ceases serving after lease expiry. The paper assumes a reliable membership service. The Raft quorum is specific to our Tube implementation. [Zeus paper](zeusdb.pdf)

For example, in a split of three colocated Tube voters and data members A, B and C, A may remain isolated permanently. B and C can form a quorum. If only A and B applied an R-INV, B must contribute it to recovery even if C supplies the baseline. A subsequent transaction on B and C must finish before A reconnects. When no component can obtain membership authority, or every authoritative old copy is inaccessible, there is no safe write-progress guarantee. A data-plane-only cut that leaves both endpoints renewing membership also needs resolution: while both remain admitted, all-member commit requires connectivity between them. A data-plane timeout alone grants no power to evict a member.

A timed-out call whose execution overlapped a failure has an unknown outcome. Protocol retransmission reuses its slot. A new application invocation is a new operation. This contract needs no ever-growing history of application request IDs.

## Liveness obligations

Progress assumes a suffix with stable membership, operating leases long enough to take local steps, accessible durable storage, scheduled handlers and timers, and fair-loss communication between live members. Fair loss means a persistently retransmitted message and its response eventually get through. These assumptions apply within the authorized surviving component. Links to excluded members may stay down forever. Admission fairness also covers receipt of each origin's pending ownership request at the driver.

| Obligation | Progress argument to check |
| --- | --- |
| Reliable commit | For each outstanding sequence, fill older stream gaps first. Each missing installation and durable acknowledgment has an enabled retry. Publication consumes a ready prefix. Each missing validation receipt has an enabled retry. Later slots cannot postpone a fixed prefix. |
| Ownership transfer | Freeze eventually reaches every member. From then on there are only finitely many pre-freeze slots. Their handlers remain enabled. After drainage, collect every freeze receipt, install the full grant, consume the reservation and release the members. |
| Contended invocation and read | FIFO leaves a fixed request behind finitely many predecessors. Each predecessor leaves the queue. Neither new arrivals nor a newly issued migration can steal the reserved turn. |
| View recovery | Under eventual stability, prior authority expires. A functioning Tube majority plus reports from the retained old members (or an authorized disk witness if none remain) allow prefix replay, manifest selection and installation. A lost installation acknowledgment can be regenerated. Irrecoverable loss of all authoritative copies is outside the progress claim. |
| Composition | Check a migration during a partially installed multi-key write and a reader queued behind subsequent work. Check starvation with recurrent competing traffic. State-space termination or absence of a TLC deadlock alone does not establish eventual responses. |

## Verification and implementation gates

1. Model concrete per-member installation and validation, issuance, publication, ownership freeze/drain/grant and recovery. Check temporal leads-to properties under fairness on individual handlers. Mutate the drain and publication guards to verify the checker distinguishes a stuck execution and a fractured/stale read. Record exact finite bounds and results.
2. In Lean prove transaction evaluation is local to its footprint, disjoint transactions commute with results preserved, a replica sample refines a snapshot, publication and adoption refine serial execution, and fair transitions drain finite dependencies. State the boundary between the mathematical models, the lease assumptions and executable Go.
3. After verification, implement the transaction interpreter, single-owner event loop, atomic persistence, streamed reliable commit, ownership queue, Tube admission and rpc25519 peer/circuit transport. Keep transport and storage failure observable to callers. Check implementation actions against the model.
4. Unit-test multi-key atomicity, failed predicates, speculatively dependent transactions, delayed and duplicate packets, freeze/commit interleavings, queued reader progress, lease loss, restart and donor selection. Exercise actual YogaDB reopen. Drive actual peers with Tube-style replayable scenario seeds under simnet, partitions, delay, node replacement and crash windows. Record invocation/return histories and check whole transactions against a serial reference. Include progress deadlines after healing and on a surviving quorum while the minority remains disconnected. Save seed and event sequence on failure.

## Cross-check against the authors' specification

Reviewed commit `1dc21c5365ec44553e0aeba1a667204bdb5a3a12`. The published ownership model represents role vectors and contention, with a separate failure module for replays. The base ownership module leaves its liveness formula commented out. The reliable-commit module checks agreement of valid copies, owner exclusivity and version properties. It omits pipelining. A stuttering execution satisfies its behavior specification. Its invariant checks alone cannot establish eventual completion. [Ownership](https://github.com/ease-lab/Zeus/blob/1dc21c5365ec44553e0aeba1a667204bdb5a3a12/ownership_protocol/ZeusOwnership.tla) · [Failure recovery](https://github.com/ease-lab/Zeus/blob/1dc21c5365ec44553e0aeba1a667204bdb5a3a12/ownership_protocol/ZeusOwnershipFaults.tla) · [Reliable commit](https://github.com/ease-lab/Zeus/blob/1dc21c5365ec44553e0aeba1a667204bdb5a3a12/reliable_commit_ptrotocol/ZeusReliableCommit.tla)

| Property or protocol case | Independent check in this directory |
| --- | --- |
| At most one valid writer, stale grants, most recent data at the owner | [Ownership.tla](proof/Ownership.tla) delivers grants individually and allows already-sent packets to be selected across three handoffs. It checks exclusive issuance, freshness and completion. The full roster determines all readers in this implementation. |
| Multi-key after-images and replies, overlapping pipeline slots, delayed VAL | [Data.tla](proof/Data.tla) executes programs, compares replies at publication and checks each readable value against a serial store. [Transactions.lean](proof/Transactions.lean) derives strict serial execution for arbitrary length per-owner streams and whole-footprint snapshot reads in a fixed ownership epoch. |
| Eventual publication, validation and release during a freeze | [Progress.tla](proof/Progress.tla) permits continuously arriving work. Per-handler weak fairness and a rotating retirement bit check that each nonempty pipeline retires its head. Separate properties cover handoff and each waiting origin. [Liveness.lean](proof/Liveness.lean) establishes finite fan-in, reliable commit and FIFO service under fair dispatch. |
| Owner or directory loss | Tube fences the old directory. The replacement resets ownership only after selecting a recovered checkpoint. [Recovery.tla](proof/Recovery.tla) checks competing activators, fencing and eventual opening. [Partition.tla](proof/Partition.tla) requires a new transaction to complete while the old coordinator stays unreachable. |
| Applied R-INVs held by different survivors | Data's UnionCut and TailAvailable check dependency-preserving whole-slot replay and availability of missing R-INVs. Lean's recovered_transactions and preserves_witness show the reconstructed store has a serial history and includes every reported applied prefix. |
| Paper mechanisms specialized here | The common-case single-owner local execution and one-round reliable publication remain. Full replication removes sparse follower gaps and changes the failure domain. FIFO full-footprint migration replaces distributed per-object contention and backoff. These checks do not establish the paper's 1.5-RTT ownership cost. |

Run `TLA2TOOLS_JAR=/absolute/path/to/tla2tools.jar ./proof/check.sh` with Java and the pinned Lean toolchain installed. The script checks the Lean proofs, runs exhaustive finite TLC models and requires deliberately broken variants to fail for their intended reasons. Tube consensus, clock-drift bounds, durable atomic YogaDB updates and fair service by the surviving components are environmental assumptions. These models alone do not establish that a Go handler observes those interfaces correctly. The implementation tests must drive real grants, storage and circuits.

## Go implementation and checks

[Attach and Run](service.go) bind the service to a dedicated Tube RMember. Start membership, call `zeusdb.Attach(ctx, member, zeusdb.ConfigZeus{Retry: retryInterval})`, and run `service.Run(ctx)` in a goroutine. Once Tube grants a leased view, submit an ordered `zeusdb.Transaction` through `service.Transact`. For example, this program creates two records atomically if the first key is absent.

```go
result, err := service.Transact(ctx, zeusdb.Transaction{
    {Kind: zeusdb.Check, Key: "order/42"},
    {Kind: zeusdb.Put, Key: "order/42", Value: &zeusdb.Value{Val: []byte("paid"), Vtyp: 1}},
    {Kind: zeusdb.Put, Key: "receipt/42", Value: &zeusdb.Value{Val: []byte("issued"), Vtyp: 2}},
})
```

Check `err` before inspecting `result.Applied`. A predicate miss returns the values observed through the failed check and discards staged writes. An invocation can return `ErrUnavailable` before admission. An `ErrOutcomeUnknown` after submission can have one effect. A caller that wishes to resolve an ambiguous write can read application state. The API has no indefinite request-ID deduplication contract.

| Design action | Go entry point |
| --- | --- |
| Evaluate a private program and materialize its footprint | [Transaction, Op and evaluate](transaction.go) |
| Install, publish, validate, serve a snapshot and grant ownership | [machine.install, progress, validate and handoff](protocol.go) |
| Durable atomic acceptance, pending-slot retention, checkpoint installation | [replicaStore.accept, validate, snapshot and install](storage.go) |
| Elect the checkpoint, collect sealed prefixes, replay missing slots | [Service.reconcile and recoverCut](membership.go) |
| Exchange cumulative acknowledgments and retransmit immutable slots | [circuitPeer.dial, rpc and receive](circuit.go) |
| Check one concrete overlapping two-key pipeline execution against Data actions | [Go trace generator](trace_test.go) and [TLA+ trace matcher](proof/Trace.tla) |

A present record carries `Key string`, `Val []byte`, `Hlc tube.HLC`, and `Vtyp uint64`. The operation selects the key. A Put or Add may omit the key inside its value or supply the same key. The owner stamps all writes in one transaction with a single HLC greater than its accepted clock and the caller’s write timestamps. Replication, recovery, and local reads preserve this HLC. Check compares bytes and type. There is one disk layout, one manifest format and one circuit format. The readers for the pre-HLC layouts were removed on 1 December 2026, so a database, manifest or peer from before that is rejected. Upgrade the data roster together.

The Go window is eight slots per origin. Each outgoing Zeus circuit runs on a reusable rpc25519 client that the service can redial independently after a broken stream. Requests, replies and snapshot transfers all travel over peer circuits. The RMember service remains responsible for membership and leases. The default ZeusDB directory is a sibling of Tube’s store. `ZEUSDB_DATA_DIR` can select the dedicated directory for a member. An overlapping path is rejected.

`ConfigZeus.RAM_only` runs a replica with no YogaDB store at all. A slot is then acknowledged without being written anywhere, and a process that stops takes its copy with it. Durability rests on replication alone, as in the published Zeus evaluation: every member holds a transaction in memory before it is published. For recovery such a replica keeps the machine of its last installed view once a newer view has deposed it. Nothing drives that machine again, so it is the same sealed image a disk would hold, and it answers snapshot and report requests by the same rules (`machine.image`, checked against `replicaStore.snapshot` in `TestRAMImageMatchesDiskSnapshot`). Data is lost if every member of a view stops before the next view is activated, and the tablespace then stays closed: a new member cannot tell lost copies from unreachable ones, so it waits for a witness that will never answer. Recover by deleting the `zeusdb-view-<SHA-256 of the tablespace>` table in Tube or by using a new tablespace. The mode exists to compare throughput with memory-only systems (`BenchmarkTransactionsRAM`); the `zeus` and `tube` commands select it with `ZEUSDB_RAM_ONLY=1`. `RAM_only` is a different thing from Tube's `NoDisk`, under which ZeusDB still runs YogaDB, on an in-memory filesystem.

The independently run TLC configurations covered 283 ownership states, 3,904 data states, 9,664 recurrent one-slot progress states, 131,296 recurrent two-slot progress states, 228 recovery states and 15 states in the permanently isolated coordinator scenario. The latter starts in a specific partial-install crash window. The Lean results quantify over arbitrary finite rosters and finite prefixes under the stated assumptions. For comparison, a separate bounded run of the authors’ reliable-commit invariants explored 25,429 states. Their fault-aware ownership model explored 105,570 states with one directory, three application nodes, one ownership version and at most one failure. These reference runs check safety.

The deterministic Go regression holds a Tube voter and the original data coordinator isolated, permits only one surviving member to receive the first transaction's R-INV, then reads that recovered update and commits a fresh two-key write before healing. The subprocess restart test exits after a durable R-INV and before validation. The fault harness uses real rpc25519 simnet peers with reproducible workload and fault seeds. It checks whole transaction histories with an independent Porcupine model and reads all tested keys from every surviving member. Batches exercise dropped sends, deaf receivers, voter isolation, delayed traffic and incarnation replacement.

Run from this directory.

```sh
go test -count=1 .
SCEN_BATCH=3 go test -race -tags=synctest -count=1 .
SCEN0=5 SCEN_BATCH=1 ZEUSDB_SIMNET_STEPS=1000 go test -tags=synctest -run '^TestSimnetSchedules$' -count=1 .
```

### Verification results on November 30

All six design configurations passed before the Go implementation began. The final proof run also replayed nine observations from the Go pipeline in 13 TLC states, including the duplicate R-INV and receipt of an older R-VAL during a younger write. Six broken protocol variants and one corrupted Go observation each produced the expected counterexample. Lean 4.34.1 accepted the proofs and the axiom audit found no proof placeholders.

The package passed its unit tests, the race-enabled integration suite and Go vet. The seeded simnet harness passed scenarios 0–99 at 96 client transactions each. Additional runs of seeds 5 and 102 completed 1,000 transactions each. These runs checked 11,600 generated transaction invocations plus the final multi-key reads. The permanent-partition test separately checked that B and C recovered the partially installed transaction and committed its successor with A still disconnected.

Two integration failures changed the implementation. Manifest discovery now gives each configured Tube voter its own bounded probe after a failed read. An isolated voter could otherwise consume the discovery deadline. ZeusDB also owns the physical rpc25519 client behind each outgoing circuit so that a discarded stream can be redialed after the network recovers. Both fixes were exercised against the actual peers.
