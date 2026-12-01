# ZeusDB code review · 1 December 2026

Reviewed: every Go file in `tube/zeusdb/` (`protocol.go`, `service.go`, `membership.go`, `storage.go`, `circuit.go`, `transaction.go`, `persisted.go`, `client.go`), the tests, `ZEUSDB_2026NOV30.md`, the specs in `proof/`, and the parts of `tube/czar.go`, `tube/hlc.go` and `tube/dbclient/` it depends on. Branch `review` at `0c5c474d`, which includes the on-demand exchange and window changes from `f266be93` and `607c9907`.

Read `../hermes/REVIEW.md` first if you have not: three of its findings (H7, H8, H2) apply here unchanged and are cross-referenced below.

## Summary

I found no safety defect. Reliable commit, the ownership phases, the generation check on slots, local snapshot reads and the recovery cut all hold up under reading and under the existing Porcupine campaigns. The problems are in how often the directory is used and in the cost of each view change.

| ID | Severity | Kind | One line | Red test |
| --- | --- | --- | --- | --- |
| Z6 | High | Availability | A member's reconnect to the czar bumps the view (Hermes H7); here each bump also resets ownership and rewrites every database | `TestReviewH7_…` in `tube/` |
| Z1 | Medium | Performance | Any ownership transfer under load makes every node ticket its next call, and the cluster never returns to local execution | `TestReviewZ1_OneTransferLeavesEveryNodeTicketing`, `TestReviewZ1_ValidReadDuringUnrelatedFreezeIsTicketed`, `BenchmarkReviewPutPerReplica` |
| Z5 | Medium | Availability | After `Service.Run` returns the replica stays in the roster and blocks all writes for about 19 s (Hermes H8) | `TestReviewZ5_ExitedServiceLeavesRosterPromptly` (synctest) |
| Z3 | Medium | Liveness | One write with a huge caller HLC exhausts the write clock cluster-wide, permanently (Hermes H2) | `TestReviewZ3_CallerHLCExhaustsWriteClock` |
| Z2 | Medium | Performance | A read blocked by an in-flight write takes write ownership of its keys | `TestReviewZ2_BlockedReadTakesOwnershipFromWriter` |
| Z7 | Medium | Scalability | Recovery asks every retained member for its whole database and uses one of them | recipe below |
| Z4 | Low | Latency | The requester's reserved transaction can sit until the repair tick | `TestReviewZ4_ReservedSlotWaitsForRepairTick` |

The six red tests and the benchmark are checked in. Each test failed for the stated reason on the reviewed tree and passes now: the fixes described below have since been applied to the working tree (see **Status** next). The findings are written as found; the quoted output is from before the fixes.

```sh
cd tube/zeusdb
go test -count=1 -run '^TestReview' .                  # Z1 (two tests), Z2, Z3, Z4
go test -tags synctest -count=1 -run '^TestReview' .   # adds Z5
go test -run '^$' -bench '^BenchmarkReviewPutPerReplica$' -benchtime=4s -count=2 .
```

Baseline on this tree: the untagged suite and the `-tags synctest` suite pass apart from the new red tests. `proof/check.sh` was rerun: Lean accepted both modules with warnings as errors and the axiom audit printed only `propext`, `Quot.sound` and `Classical.choice`. TLC reproduced the design note's figures (283 ownership, 3,904 data, 13 trace, 9,664 and 131,296 progress, 228 recovery, 15 partition states) and all seven broken variants were caught.

I also checked the fixes I recommend for Z1 to Z4 before recommending them. With all four applied through a build overlay (no source change), every red test passes, the untagged suite passes, and so do `TestNoHealPartition`, `TestServiceDiskRestart`, `TestTransactionsBetweenRepairTicks` and `TestSimnetSchedules` for seeds 0 to 39 at 96 transactions each.

## Status · fixes applied

Z1 to Z7 are in commits `93aa148b` and `32c6a048`. The S1 removal came after and is in the working tree. File and line references in the findings below are to the reviewed tree, `0c5c474d`.

| ID | What changed | Where |
| --- | --- | --- |
| Z1 | Admission is its own function (`admit`). Only a call that cannot run here takes a ticket; an owned write waits for the release or a free slot; a validated read is sampled in any phase. The driver runs `admit` again after a directory step that changed its phase | `protocol.go` |
| Z2 | `Ticket.ReadOnly`; a read's grant leaves owners alone | `protocol.go`, positional literals in `protocol_test.go` |
| Z3 | `prepare` rejects a caller HLC more than `MaxCallerHLCLead` (30 days) ahead | `transaction.go` |
| Z4 | A new phase is reported to every peer | `service.go` |
| Z5 | `Run`'s cleanup requests the member to stop; a malformed upcall is recorded in `activationErr` and skipped | `service.go` |
| Z6 | Fixed at the czar, in two parts; read the note under Hermes H7, because the first part alone breaks failover | `../czar.go` |
| Z7 | `reconcile` asks for records from one witness only: none when the local disk is a witness, otherwise the first retained peer. Everyone else sends a report (`reportOp`). A full image gets `snapshotTimeout` (30 s) for the request and for sending the reply. `reconcile` has a `fetch` seam and `recoverCut` refuses a baseline without records | `membership.go`, `storage.go`, `circuit.go`, `service.go` |

| S1 | Legacy formats removed with no backwards compatibility, as you directed: `StampedValues`, `decodeLegacySlot`, the `manifestValue` indirection (the manifest is now the gob of `Checkpoint`), the opcode offset. `TestPreHLCRecords` deleted; design note updated | `persisted.go`, `storage.go`, `circuit.go` |

New tests with Z7: `TestReviewZ7_OnlyTheBaselineWitnessShipsRecords` (a retained member asks its peer for a report only; a new member asks one peer for the image and the other for a report; the recovered checkpoint is right in both). `snapshot()` callers in `protocol_test.go` and `value_test.go` now pass `true`.

Verification on the fixed tree:

- `go test -count=1 .` passes, including all `TestReview*` tests.
- `go test -tags synctest -count=1 .` passes in full with `SCEN0=0 SCEN_BATCH=30 ZEUSDB_SIMNET_STEPS=96` (20 seeds again after S1), and `SCEN_BATCH=2 go test -race -tags synctest -count=1 .` passes. Your shell exports `SCEN_BATCH=100`; override it for a short run.
- `proof/check.sh` passes again, which matters here because it replays a trace generated by the Go pipeline against `Trace.tla`.
- `BenchmarkReviewPutPerReplica` after the fix is the "With fix" column under Z1.

Not done, on purpose:

- Z7's second half: `install` still rewrites the whole database, and the witness scan still runs on the event loop.
- P1 to P5 and S2 to S6. P1 and P2 are where the throughput is; they deserve their own change with a before-and-after benchmark.
- Waiting briefly before ticketing a blocked read (end of Z2).
- Nothing here is wire-, disk- or manifest-compatible with a deployment from before these changes: `Ticket` gained a field, there is a new opcode and the opcodes were renumbered, and the manifest encoding changed.

## Findings

### Z1 · One ownership transfer switches the whole cluster to ticketed admission

**Where.** `protocol.go:345` (`if m.mark%phases != released || !canRun`), in `progress`, `:332-356`.

**What happens.** The head of a node's queue is given a ticket whenever the node is not in the released phase, whether or not the call could run locally. A ticket means a full handoff of its own: freeze every member, drain every pipeline, grant, release. While that handoff runs, every other node is not in the released phase, so the next call at each of them is ticketed too. Each of those is another handoff, during which the first node's next call is ticketed.

So under steady load, one transaction that needs a key its node does not own moves the cluster from "a local transaction that already owns its footprint bypasses the directory" to one transaction per handoff per node, and nothing moves it back. It ends only when some node's queue happens to be empty for the whole of somebody else's handoff.

The same line tickets a read-only call whose keys are all validated. That read then also takes ownership of its keys (Z2).

The on-demand exchange work removed one cause of needless handoffs (a full window, `TestOwnedWriteWaitsForWindowWithoutHandoff`). This is the other one. `BenchmarkTransactions` cannot see it because all its clients dial the driver, which owns every key from the start.

**Evidence.**

In the protocol harness (three machines, each with one closed-loop client writing a key it owns):

```
one unrelated ownership transfer left the cluster ticketing: 46 further handoffs in 200 rounds although no transaction needed new ownership; throughput fell from 397 to 93 transactions per 200 rounds
```

On the real service (`BenchmarkReviewPutPerReplica`, three disk-backed replicas over loopback TCP, one client per replica, each writing its own key):

| Case | Tree: handoffs/txn | Tree: txn/s | With fix: handoffs/txn | With fix: txn/s |
| --- | ---: | ---: | ---: | ---: |
| One client per replica | 0 | 27.9, 27.6 | 0 | 27.4, 27.5 |
| Same, plus one transfer early in the run | 0.56, 0.54 | 26.8, 26.8 | 0.008, 0 | 27.3, 27.6 |

More than half of all later transactions go through the directory after a single transfer. The throughput cost in this benchmark is only about 3%, because each transaction here spends roughly 30 ms in synchronous disk writes (see P1 and P2) and the handoffs are loopback messages. The handoff cost scales with network round trips and the commit cost with the disk, so the ratio gets worse as the disk gets faster or the network slower.

**Red tests.** `TestReviewZ1_OneTransferLeavesEveryNodeTicketing` (output above) and `TestReviewZ1_ValidReadDuringUnrelatedFreezeIsTicketed`:

```
a read of a validated key during an unrelated freeze: ticket=1, directory steps=6 (3 is the one transfer b asked for), a still owns x=false
```

**Fix.** Ticket only what needs the directory.

```go
canRun := m.readable(c.keys)
if !c.readOnly {
    canRun = m.owns(m.id, c.keys)
    if canRun && (m.mark%phases != released || len(m.slots) >= window) {
        break // runnable here once the roster is released or a slot frees up
    }
}
if !canRun {
    // assign a ticket, as today
    break
}
// issue
```

Two things make this safe and live.

- *A validated footprint can be sampled in any phase.* `readable` means no installed slot touching those keys is unvalidated. Publication needs every member's installation, so nothing newer is published anywhere. That argument does not mention the ownership phase, and neither do `Snapshot` in `proof/Data.tla` or `sample` in `proof/Transactions.lean`.
- *A waiting owned write cannot starve.* A member cannot skip the released step (`handoff` only accepts `mark+1`, and the driver does not advance until every member has reported it), and `receive` calls `progress` right after `handoff`, so the write is issued in that turn. If the grant took one of its keys away, it is ticketed then.

One detail: the driver reaches released inside `advanceDirectory`, which runs after the admission loop in the same `progress` call. Pull the admission loop into its own function and run it again when the directory step changed `mark`, or the driver's own waiting call sits until the next event.

`proof/Progress.tla` already has this shape: `Issue(i)` is enabled whenever `i` is not frozen, and requesting ownership (`Submit`) is a separate, optional action.

### Z2 · A blocked read takes ownership away from the writer

**Where.** `protocol.go:261-263` (`handoff` sets `m.owners[k] = t.Origin` for every ticket), `:362-368` (`request` does not say whether the call is read-only).

**What happens.** A read with an installed, unvalidated write on one of its keys joins the ownership queue. That is deliberate: the design note explains that continually arriving writers could otherwise starve it. But the grant then rewrites the owner of every key in the read's footprint to the reader's node. The reader needed one quiescent sample. The writer's next transaction no longer owns its key and needs a handoff to get it back. Each such read costs two cluster-wide handoffs, and a read/write mix on one key from two nodes moves its ownership back and forth.

**Red test.** `TestReviewZ2_BlockedReadTakesOwnershipFromWriter`.

```
a read at b moved write ownership of x away from its writer (a owns x=false); a's next write needs a migration (ticket=1)
```

**Fix.** Add `ReadOnly bool` to `Ticket`, set it in `request()` from `c.readOnly`, and skip the owner update in `handoff` when it is set. Everything else about the handoff stays: the freeze, the drain, the reserved turn, the release. `proof/Progress.tla`'s `Turn` already distinguishes "reader samples the drained store" from issuing a slot, and neither changes an owner. `Ticket` literals in `TestNextOwnershipTicketDuringRelease` are positional and need the extra field. `Ticket` travels in `Packet`, so upgrade the data roster together, as the design note already requires.

A further step, which I did not test: let a blocked read wait for one retry period before ticketing. The usual wait is one validation round trip; the ticket turns it into a freeze of the whole cluster.

### Z3 · A caller-supplied HLC can exhaust the write clock

**Where.** `transaction.go:94-110` (`writeVersion` folds the largest caller HLC into the clock), `:77` (only the single value `MaxInt64` is rejected), `protocol.go:171` (every member takes the slot's clock), `storage.go:219-222` and `:334` (disk header and checkpoint).

**What happens.** Same defect as Hermes H2. A `Put` or `Add` stamped `MaxInt64-1` drives the clock to `MaxInt64` at every member. After that every `Put` and `Add` fails with "ZeusDB write clock exhausted". ZeusDB at least tells the caller, where Hermes silently stalls, but the condition is permanent: the clock is in the slot, the checkpoint and the disk header.

**Red test.** `TestReviewZ3_CallerHLCExhaustsWriteClock`.

```
an ordinary write after one far-future timestamp: ZeusDB write clock exhausted (clocks a=9223372036854775807 b=9223372036854775807 c=9223372036854775807, MaxInt64=9223372036854775807)
```

**Fix.** In `prepare`, reject a caller HLC more than a configured lead ahead of `tube.PhysicalTime48()`. `TestServiceDiskRestart` and `TestTransactionRecordVersions` deliberately go 2^48 ns (about 3.3 days) ahead and expect it to be absorbed, so the lead has to exceed that; 30 days works for these and for the Hermes tests. The red test accepts either outcome for the poisoned write and requires only that later writes still work.

### Z4 · The reserved transaction can wait for the repair tick

**Where.** `service.go:219-222` (`needsExchange`), `protocol.go:400` (a slot from a generation the receiver has not installed is skipped).

**What happens.** The requester issues its reserved transaction the moment the grant reaches it and sends the R-INV at once. If that reaches a peer before the driver's grant does, the peer skips the slot and replies with an unchanged watermark. When the grant arrives at the peer a moment later, nobody has anything that counts as new work: the requester's marks are what it already delivered, and a member reports a new phase only to the driver (`to == m.driver && marks.reached > delivered.reached`). The transaction waits for the requester's repair tick.

The driver has one exchange in flight per destination, so this happens whenever the driver was mid-exchange with the third member at the moment it issued the grant. It is a delay of up to one retry period, never a hang. `TestTransactionsBetweenRepairTicks` covers the happy ordering on one simnet seed.

**Red test.** `TestReviewZ4_ReservedSlotWaitsForRepairTick` replays what `sendPending` does for the pair.

```
c can now accept b's reserved transaction, but neither b nor c will start an exchange before the repair tick
```

**Fix.** Report a new phase to every peer: drop `to == m.driver &&` from that clause. The peer's packet updates the requester's `peers[...].Reached`, its marks change, and it resends. The cost is one small exchange per member pair per phase, and only during handoffs, which Z1 makes rare. A narrower alternative is to remember which origins had a future-generation slot skipped and notify only those.

### Z5 · A replica whose `Service.Run` has returned keeps its seat in the roster

**Where.** `service.go:115-124` (deferred cleanup), `:164-167` (one malformed upcall is fatal), `:147-149` (storage and machine errors).

**What happens.** Same defect as Hermes H8. `Run`'s cleanup closes the data plane, and `Attach` refuses the same `RMember` again, but the member keeps renewing. ZeusDB publishes only when every roster member has installed a slot, so no write completes until the czar drops the dead replica, which happens only after the member's goroutine blocks on the undrained `OperatingLeaseRenewCh`.

**Red test.** `TestReviewZ5_ExitedServiceLeavesRosterPromptly` (synctest).

```
a replica whose Service.Run had returned stayed in the roster for 19s (bound 10s); no write could publish in that time
```

The Hermes control measurement applies: stopping the member removes it in 5.5 s.

**Fix.** Call `s.member.Czar.Halt.RequestStop()` first in `Run`'s deferred cleanup. Log and skip a malformed upcall rather than returning; `leased()` already refuses to serve when the grant's version differs from the installed view.

### Z6 · A reconnect by an unchanged member is a full view change

This is Hermes H7; the defect and the red test are in `tube/czar.go` and `tube/czar_hermes_review_red_test.go`. `zeusdb/membership.go:29-30` has the same comment about the czar overwriting `Det.Addr` and the same blind spot.

It costs more here than in Hermes. On every bumped version, with the member set unchanged:

1. Every in-flight and queued call is aborted (`service.go:168-176`).
2. Nothing is served until the sampled czar lease plus drift has passed (`membership.go:235`), about 6 s.
3. Every retained member scans and ships its whole database (Z7).
4. Every member deletes and rewrites its whole database (`storage.go:308-338`).
5. Ownership resets to the new driver (`newMachine`), so every other node has to take its keys back through the directory, which under load starts Z1.

Fix it at the czar as described under H7, both parts. The first part alone (no version bump for a new source address) breaks failover, because a member that loses the czar election relies on that bump to be told about the new roster; H7 explains what I found and the second test that pins it.

### Z7 · Recovery ships every retained member's database and keeps one

**Where.** `membership.go:248-263` (a snapshot from every retained member), `:132-181` (`recoverCut`), `storage.go:255-307` (`snapshot`), `circuit.go:248` and `:307-326` (one-second request, served on the event loop).

**What happens.** `recoverCut` takes its baseline from `witnesses[0]` only. From every other witness it reads `Seen` and `Pending`. But every witness is asked for, and builds, a full `Snapshot`: a scan of all its `k` rows on the service's event loop, gob-encoded into one fragment, inside the single `circuitTimeout` second that `request` allows. When the reconciling member is itself retained, its own disk is `witnesses[0]`, so every byte of `Keys` that arrives from a peer is discarded.

Two consequences. Each view change costs O(retained members × database) in scan, encode and transfer. And once a database is too large to scan, encode and send within one second, no view change that needs a remote snapshot can complete: `reconcile` fails every tick and the error goes to `activationErr`, which only tests read.

`install` then deletes and rewrites every row even when the local disk already holds the baseline.

Safety is not affected.

**Fix.** Give the snapshot request a flag for "report only" (`Seen`, `Pending`, `Clock`, no `Keys`). Ask for the full image from one witness, and only when there is no local one. Size the deadline for a full image from its length rather than from `circuitTimeout`. For a retained member, make `install` apply the difference between its sealed image and the checkpoint.

**Test to add with the change.** `reconcile` has no seam today. Give it one like Hermes' `reconcile(ctx, store, fetch)`: a `fetch(id, source, full bool)` function. Then, with a fake `fetch` that records its arguments and a local disk that is a valid witness, assert that no call asks for a full image. Add a `recoverCut` case in which every witness after the first has nil `Keys` and the result is unchanged; that one passes today and pins the property the optimization relies on.

## Performance opportunities that keep the protocol unchanged

The benchmark above runs at about 30 transactions per second with three clients. Each transaction costs two synchronous YogaDB transactions at every replica, one to accept the slot and one to validate it, each its own `db.Update`.

**P1. Do not spend a synchronous transaction on validation.** `machine.validate` calls `replicaStore.validate` (`protocol.go:180-185`, `storage.go:235-245`), whose only job is to delete journal rows. Recovery does not need that deletion to be prompt: `recoverCut` replays a journal slot only for sequence numbers above the baseline's `Seen`, and a validated slot is installed everywhere, so it is never above it. Carry the pending deletions in memory and fold them into the next `accept` for that origin, with a flush on an idle tick. The in-memory part of `validate` (clearing stamps, advancing `val`) stays immediate. This halves the synchronous transactions per commit at every replica.

**P2. Group commit.** `receive` installs each slot of a packet in its own `db.Update` (`protocol.go:399-416`), and `progress` issues each queued call in its own. One `Update` for all slots accepted from a packet, and one for all calls issued in a pass, keeps each slot atomic and the prefix contiguous (if the batch fails, none of it is acknowledged) and lets the window of eight share a sync.

**P3. Ship what changed.** `issue` puts every key of the footprint in the patch, with its value, changed or not (`protocol.go:219-221`). A transaction that checks ten large records and writes one small one sends and rewrites all eleven at every replica, and stamps the ten so that readers of them block. The slot has to exist even when nothing changed, because its reply was computed on a speculative prefix and must be ordered behind it. It does not have to carry unchanged values. The footprint is still needed for the ownership check on receipt, so keep the key list and mark unchanged entries. This one touches what `Data.tla` models as the patch, so recheck `Snapshot` and `RecoveryCut` with it.

**P4. Reads do not need to queue behind writes.** A read-only call whose footprint is validated can be answered when it is submitted, wherever it would sit in the queue. Today it waits behind a ticketed head. Ordering is not at stake: the call ahead of it has not returned.

**P5. Keep ownership across a view change.** `newMachine` gives every key to the new driver. If the checkpoint carried owners for keys whose owner is retained, a view change would not be followed by a wave of handoffs. All members install the same checkpoint with empty pipelines, so this is safe; the cost is checkpoint size.

## Simplifications

**S1. Delete the legacy formats, if no legacy data exists.** `diskView.StampedValues` and both branches on it in `snapshot`, `decodeLegacySlot`, the `manifestValue` indirection whose only purpose is the old gob field name `Bytes`, the opcode offset for "older peers used operations 1 through 4", and `TestPreHLCRecords`. With them gone `persisted.go` reduces to two short functions. As with Hermes S1, this is only safe if no disk or manifest in the old layout remains.

**S2. Share the adapter code with Hermes.** See Hermes S9. `roster()`, `ManifestStore` and `tubeStore`, the data-directory helpers, the lock-and-header part of `openStore` and most of `circuit.go` exist twice. ZeusDB has the better copy of two of them (per-voter leader probe, links that own their client and are retired with the roster). Hermes H10 is what the duplication cost.

**S3. Make the baseline explicit in `recoverCut`.** `recoverCut(base, witnesses)` treats `witnesses[0]` specially and then iterates all of them including it. `recoverCut(baseline Snapshot, reports []Snapshot, manifest map[string]*Value)` says what it does and is the signature Z7 needs.

**S4. Split `progress`.** It publishes, retires slots, admits calls and drives the directory, in an order that matters. Four named steps called in sequence read better, and the admission step is the one Z1 changes and has to call twice.

**S5. A struct for peer watermarks.** `peers map[string]Packet` stores three counters in a type with eleven fields. The comment says so. A three-field struct removes the question of which other fields are meaningful.

**S6. Fold the singleton special case into `progress`.** `Run` calls `progress` a second time for a one-member view (`service.go:184-188`). If `progress` loops until it makes no change, the case disappears.

## What I checked and found correct

- **Generations.** A slot carries the generation it was issued in and is installed only by a member in the same generation. A member reaches the granted step only after the driver has seen every pipeline drained, and a frozen member issues nothing, so slots from two generations are never outstanding together. Only the requester issues during the granted step, and only members that have installed the grant accept it.
- **Publication and stamps.** A slot is published at its owner when every member's durable watermark covers it, in owner order. A follower validates only up to what it has installed. `validate` clears a stamp only if the stamp still names that slot, so an old R-VAL cannot expose a younger write.
- **Snapshot reads.** If every key of a footprint has its latest installed slot validated, then every published transaction touching the footprint is reflected and no unpublished one is. Across owners this gives a consistent cut, by the argument in the design note; I also checked the two-reader, two-writer interleaving that would break it and it cannot occur.
- **Reads through the directory.** At the granted step every pipeline has drained and the requester has validated everything, so the reserved sample sees a quiescent store.
- **Requests.** `remember` and `afterGrant` do not lose or duplicate a request: one entry per origin, the current grantee's next request parked until release, stale sequence numbers dropped by `completed`.
- **Exchange marks.** Apart from Z4, every state change that a peer has to learn about either changes the marks or is carried by the reply to an exchange that the peer itself must start.
- **Recovery cut.** Any slot above the baseline's prefix is unvalidated at every witness, so it is still in some witness's journal. Slots outstanding at the end of a view belong to one generation and so have disjoint footprints across owners, which makes the per-owner replay order irrelevant. If the first witness never installed the source view, nothing was ever validated in it, so every slot is still in a journal.
- **Witness rules.** Same reasoning as Hermes: an incarnation is bound to one disk, the header records owner and joiners atomically, and a member that has observed a later view can never install an earlier one.
- **Abort.** A call that gets `ErrUnavailable` was never issued. A call that was issued gets `ErrOutcomeUnknown`. No call is answered twice.
- **Lease checks.** `leased()` gates admission, receipt, publication and every answer.

## Assumptions, limits and smaller notes

- **Clocks.** `leased()` and the fence read `time.Now()` directly, so the hardening in Hermes H6 cannot even be tested here. Inject the clock as Hermes does.
- **`Add` differs from Hermes.** ZeusDB's `Add` stores the operand's `Vtyp` (`transaction.go:140`); Hermes' fetch-add keeps the record's. Through the shared `dbclient` protocol, `add` on a typed record resets its type in one database and not in the other.
- **Abandoned calls run.** A call whose context has ended stays queued and is executed later, including taking ownership through the directory. That is within the contract (`ErrOutcomeUnknown`), and removing a ticketed head would strand its grant, so if this is ever changed, change both together.
- **Head-of-line blocking.** One ticketed call holds every later call at that node, including ones that own their footprint. With Z1 fixed, tickets are rare; P4 covers reads.
- **Work on the event loop.** `scan` walks every stamp and every key (`client.go:78-88`), and a witness snapshot scans the whole disk, both on the one goroutine that runs the data plane.
- **Activation errors are invisible.** `reconcile`'s error goes to `activationErr`, which nothing outside the tests reads.
- **Size.** The checkpoint is the whole database in one Tube value written through Raft at each view change.
