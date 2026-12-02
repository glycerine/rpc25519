# ZeusDB code review · 1 December 2026

Reviewed: every Go file in `tube/zeusdb/` (`protocol.go`, `service.go`, `membership.go`, `storage.go`, `circuit.go`, `transaction.go`, `persisted.go`, `client.go`), the tests, `ZEUSDB_2026NOV30.md`, the specs in `proof/`, and the parts of `tube/czar.go`, `tube/hlc.go` and `tube/dbclient/` it depends on. Branch `review` at `0c5c474d`, which includes the on-demand exchange and window changes from `f266be93` and `607c9907`.

Read `../hermes/REVIEW.md` first if you have not: three of its findings (H7, H8, H2) apply here unchanged and are cross-referenced below.

## Summary

**Correction, 2026-12-01.** The first version of this review missed the most serious defect in ZeusDB and listed it at the bottom as a size limit: the whole database went through Raft at every view change. It is Z8 below, and it is fixed. What follows is the original summary; read "I found no safety defect" with Z8 in mind.

I found no safety defect. Reliable commit, the ownership phases, the generation check on slots, local snapshot reads and the recovery cut all hold up under reading and under the existing Porcupine campaigns. The problems are in how often the directory is used and in the cost of each view change.

| ID | Severity | Kind | One line | Red test |
| --- | --- | --- | --- | --- |
| Z8 | Critical | Architecture | Every view change wrote the whole database through Raft and read it back at every member; a database of about 0.6 MB could never complete its next view change | `TestReviewZ8_ZeusDBCallsNoTubeKeyOperation`, `TestReviewZ8_LargeDatabaseSurvivesViewChangesWithoutRaft` (synctest) |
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
| Z7 | `reconcile` asks for records from one witness only: none when the local disk is a witness, otherwise the first retained peer. Everyone else sends a report (`reportOp`). A full image gets `snapshotTimeout` (30 s) for the request and for sending the reply. `reconcile` has a `fetch` seam and `recoverCut` refuses a baseline without records. **Superseded by Z8:** there is no baseline witness, no snapshot message and no `recoverCut` now | `membership.go`, `storage.go`, `circuit.go`, `service.go` |

| S1 | Legacy formats removed with no backwards compatibility, as you directed: `StampedValues`, `decodeLegacySlot`, the `manifestValue` indirection (the manifest is now the gob of `Checkpoint`), the opcode offset. `TestPreHLCRecords` deleted; design note updated | `persisted.go`, `storage.go`, `circuit.go` |

The test added with Z7, `TestReviewZ7_OnlyTheBaselineWitnessShipsRecords`, went with the code it tested when Z8 replaced that code; `TestRecovery_SurvivorsReplayWhatAnyOfThemHolds` checks the stronger property that members holding the previous view copy no records at all.

Verification on the fixed tree:

- `go test -count=1 .` passes, including all `TestReview*` tests.
- `go test -tags synctest -count=1 .` passes in full with `SCEN0=0 SCEN_BATCH=30 ZEUSDB_SIMNET_STEPS=96` (20 seeds again after S1), and `SCEN_BATCH=2 go test -race -tags synctest -count=1 .` passes. Your shell exports `SCEN_BATCH=100`; override it for a short run.
- `proof/check.sh` passes again, which matters here because it replays a trace generated by the Go pipeline against `Trace.tla`.
- `BenchmarkReviewPutPerReplica` after the fix is the "With fix" column under Z1.

Done since, in the working tree after `56869226`:

| ID | What changed | Where |
| --- | --- | --- |
| Z7, second half | `install` writes only the records that differ. With Z8 it is used only for a store that has to be replaced; a store that holds the previous view is advanced by the recovery's tail (`advance`) and touches no other record | `storage.go` |
| P1 | Validation no longer costs a synchronous transaction: retired journal rows are deleted with the next write, or on an idle tick | `storage.go`, `protocol.go` |
| P2 | Slots accepted from one packet, and calls issued in one pass, share one transaction | `protocol.go`, `storage.go`, `service.go` |
| P3, disk half | A journal row names its slot's keys and repeats no value, so it stays inline in YogaDB instead of costing a value-log flush | `storage.go` |
| Z8 | Recovery is peer to peer and ZeusDB reads and writes nothing in Tube. A store that cannot be advanced is brought up by directory sync through the jsync API. See Z8 | `membership.go`, `dirsync.go`, `service.go`, `circuit.go`, `storage.go`, `protocol.go`, `../czar.go`, `../../jsync/` |

Throughput on this machine, three replicas on disk, `BenchmarkTransactions`: Put 28 → 51 txn/s, Put8Clients 31 → 112, PutTwoKeys 24 → 40. What remains is inside YogaDB: about 5.5 ms for the two syncs of a transaction, plus a value-log flush for every value over 64 bytes. With `ConfigZeus.RAM_only` the same benchmark runs at about 1,600, 6,300 and 1,300 txn/s. Gets are about 3,100 txn/s either way. Z8 did not change these.

Not done, on purpose:

- P3 proper (ship only changed keys), P4, P5 and S2 to S6.
- Waiting briefly before ticketing a blocked read (end of Z2).
- Nothing here is wire- or disk-compatible with a deployment from before these changes: `Ticket` gained a field, the opcodes changed, the journal row format changed, and there is no manifest any more. A `zeusdb-view-…` table left in Tube by an older build is ignored.

## Findings

### Z8 · The whole database went through Raft at every view change

**Where.** `membership.go` as reviewed: `ManifestStore`, `tubeStore.Load` and `Publish`, `Checkpoint.Keys`, and `reconcile`, which read the manifest on every retry tick and wrote it at every view change. `persisted.go`. I saw this and filed it under "Assumptions, limits" as "Size". That was wrong: Raft is for membership only, and this put the data plane's recovery, and all of its data, through consensus.

**What happened.** To start a view, one member computed the recovered image and wrote it, every record, as one value under a Tube key by compare-and-swap. Every member then read that value and installed it. Measured with a counting `ManifestStore` on a join of a second member (simulated network, RAM-only replicas):

| Database | Written through Raft for one view change | Outcome |
| ---: | ---: | --- |
| 100 KB | 201 KB (two members each published; one lost the CAS) | view installed after 5.6 s |
| 500 KB | 1,004 KB | view installed after 5.6 s |
| 550 KB | 1,105 KB | view installed after 5.6 s |
| 600 KB | 417 MB attempted in 692 publications over 40 s | never installed |
| 1,500 KB | 1,042 MB attempted | never installed |

So beyond the waste there was a cliff. Once a tablespace held about 0.6 MB, its next view change (any member restart, any czar change) failed at the Tube write and was retried forever, and the tablespace never opened again. A peer snapshot for a new member was one message too, with the same kind of bound.

**Fix.** Recovery is peer to peer, as in Zeus §§3.1 and 5.1: survivors keep the R-INVs they accepted and replay what any of them lacks.

- On a new view each member seals and reports what it holds: the view its store last installed, its accepted prefix of each origin, and the accepted slots it has not seen validated.
- The image of the new view is what the newest held view started from plus the longest prefix any store holds of each origin. It is a function of the reports, so every member computes the same plan.
- A member that holds the previous view replays the slots it lacks, in one transaction that touches nothing else. No record crosses the network. A member that does not (a new one, or a node that was out of the roster) is given the image by a member that has installed the view: by directory sync through the jsync API when both have a directory, so that only what differs crosses the network, and otherwise record by record in pages of 256 KiB.
- Nothing is answered or issued in a view until every member has installed it, so the image a view starts from is durable everywhere before anyone sees it.

**What replaced the manifest's safety role.** The manifest also told a replica whether its store was stale: C is dropped, A and B commit more, A and B are lost, and C returns beside a new member. Nothing C holds says that it missed anything. You chose to have the membership service vouch for continuity. The czar now gives every member a tenure, the view since which its node name has been in the roster without a break, and carries tenure across czar elections from the list on the czar key (`../czar.go`, `tenure`; the argument for why that list is enough is in the comment on the type). A store is current if its node's tenure is no later than the view the store last installed. A view with no such store stays closed. Only the incarnation that created a tablespace's membership may start it empty. Raft is still used by the membership service only.

**Tests.**

- `TestReviewZ8_ZeusDBCallsNoTubeKeyOperation` parses the package and fails on any call to a Tube key operation.
- `TestReviewZ8_LargeDatabaseSurvivesViewChangesWithoutRaft` (synctest, real Tube membership, stores on disk) takes a 3 MiB database through two joins, the loss of the founder (which is the czar), and a restart of a survivor on its own store. The survivors of the founder's loss write no record at all.
- `recovery_test.go` has the cases one by one: survivors replay each other's pending slots and copy nothing (the Zeus case); the stale returner cannot seed a view, and is replaced when a current member is present; a joiner copies 3 MiB in pages; nothing is served behind the barrier; a restarted node resumes from its own store if and only if its tenure is unbroken; only the founder starts a tablespace; a randomized check that every store arrives at the same image.
- `../czar_tenure_test.go` pins the czar's side, including a czar failover and a restarted czar node.
- `proof/Recovery.tla` is rewritten for this protocol: fencing, acknowledged writes and everything a client was shown survive, agreement on the image, a view without a vouched store stays closed, and eventual opening, over a view change followed by the loss of a member, with a stale member in play (2,625 states). Trusting the stale store, planning without every report, and serving before every member has installed are each caught. `proof/check.sh` passes.

**What it costs, and what is not done.**

- A member that needs a copy holds up its view until the copy is complete, and the tablespace is closed meanwhile. That was true of the manifest too, but it matters more as the database grows. This is now addressed by pre-copy (`precopy.go`, `../storesync/precopy.go`): a node copies a member's store through the jsync API before it joins, while it is outside the roster. The member puts its database into YogaDB's snapshot mode, which freezes the database's files while it serves, pushes them, leaves the mode, and pushes the log of what it wrote meanwhile, which the node replays; the view change that admits the node then sends what differs. It is called pre-copy and not shadow replica because in Tube a shadow replica receives every update, and this node receives none; `PeerDetailPlus.BootstrapShadowMode` is not used. See the Pre-copy paragraphs of `ZEUSDB_2026NOV30.md` for the measurements, for why the pre-copy never becomes a store by itself, and for what is left: the push still reads the whole store on both sides, and leaving snapshot mode costs the giver a second writing of its files.
- A node whose tenure was broken (dropped for longer than its lease, or the czar's node after a takeover, whose name the new czar drops) cannot replay its way in. It is caught up by directory sync (`dirsync.go`): jsync, called through its API, pushes the giver's store directory and sends only the chunks that differ. Measured in `TestDirectorySyncSendsOnlyWhatDiffers` on a 2 MiB store: 2,088,399 bytes to an empty member, 241,615 bytes to a returning member after two 100 KiB records changed. `TestDirectorySyncByJsyncOverRealConnections` runs it on a real network. Three things to know about it:
  - *jsync's quick check is wrong for database files.* It takes a file to be unchanged when size and modification time (to the second, for a directory) agree. YogaDB rewrites files in place, and the first attempt left the taker with a store that would not open (`vlog: read at 2051489 len 626: n=0: EOF`). I added `RequestToSyncPath.IgnoreTimes` to jsync (the equivalent of rsync's `--ignore-times`; one wire field, four checks, `service_gen.go` regenerated) and ZeusDB sets it. `TestIgnoreTimesComparesContentsOfSameSizeSameTimeFiles` in `jsync/` shows the blind spot and the fix. jsync's own tests pass.
  - *The giver closes its database for the duration of the push* and keeps its lock. A directory copied while its database is open is not a consistent image. (YogaDB's snapshot mode, which pre-copy uses, freezes a database's files without closing it; here there is nothing to gain from it.) The giver can afford to close because it serves nothing until the taker has installed. A view change that arrives meanwhile waits for the push to end.
  - *jsync has no path confinement:* its taking side writes wherever the pushing side says. A member therefore admits jsync circuits only from the one member it has asked for its directory, and only while it is waiting (`storesync.Gate`). That member is one it already trusts with the whole database. If jsync grows a root restriction, use it here.
  - *A push never writes into the store.* jsync replaces a directory's files one by one, each new version written beside the old and renamed over it (its mode that builds a whole directory aside and switches is turned off, `useTempDir = false`, because the hard links it needed were slow on macOS). So a push that stops halfway leaves a mixture of two stores, and the taker's request can fail while the giver's push goes on. The taker therefore stages a directory beside its store, has the giver push into that, and exchanges the two only after the giver has said it is done (`storesync.Stage`, `Commit`, `Discard`; `Clean` at start-up recovers from a process that stopped in between). Staging does not copy: each file gets a second name, a hard link, or a copy-on-write clone on macOS (`stage_darwin.go`), and a YogaDB store is a few files whatever its size, so it is a few per take. jsync still compares against the old files, which is what keeps the transfer to the differences. What does scale with the store is local: jsync writes a new copy of every file that changed at all, and the value log is one file, so a take rewrites it on the taker's disk and needs room for two of it until the exchange.
- If every store the membership service vouches for is lost at once, the tablespace stays closed, and an intact store whose node is no longer vouched for is not reopened automatically. There is no operator override yet. One that declares a named store current would be small; I have not added it because it is an unsafe switch and should be your decision.
- A store directory is not tied to the node that wrote it (I first tied it, and took that out at your direction). A copy of a member's directory under another node is used as that node's store: it joins by replay, with no record copied or written (`TestRecovery_StoreCopiedFromAnotherNodeIsUsed`). That is the opening for jsync to catch a restarted node up by differences. What the membership service vouches for is the node presenting the store, so a copied store cannot seed a view on its own: `TestServiceDiskRestart` used to hand node a's store to a lone node named b and expect it to open, and now restarts node a. It also means a node must never be given an older image than the one it last ran with.
- Hermes had the same manifest design. It is converted too (H11 in `../hermes/REVIEW.md`). The jsync calls, and the staging that keeps a push out of a store its taker may be using, are in `../storesync`, shared by both.
- Observed while testing, not changed: a czar node that restarts and wins the key back steps down again for several seconds, because the other members' "cannot reach the czar" reports go by name and still describe its previous incarnation (`membersCannotReachUs`).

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

**S3. Make the baseline explicit in `recoverCut`.** Moot: Z8 removed `recoverCut`. `planView` names the base and the stores at it.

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
- **Recovery cut.** Any slot above the shortest prefix held at the base is unvalidated everywhere, so it is still held, with its patch, by a member that accepted it. Slots outstanding at the end of a view belong to one generation and so have disjoint footprints across owners, which makes the per-owner replay order irrelevant. A journal row names keys only; a store's current record for such a key is the value after the last slot it holds that touched the key, which is why replaying the tail from the store that holds the whole prefix ends in the right image (`TestRecovery_EveryStoreArrivesAtTheSameImage`).
- **Who is current.** See Z8. If a store's node has been in every view since the one the store holds, no later view made progress without it; among such stores the newest view is the base, because a member of a view that never installed it shows that nothing was published there.
- **Abort.** A call that gets `ErrUnavailable` was never issued. A call that was issued gets `ErrOutcomeUnknown`. No call is answered twice.
- **Lease checks.** `leased()` gates admission, receipt, publication and every answer.

## Assumptions, limits and smaller notes

- **Clocks.** `leased()` and the fence read `time.Now()` directly, so the hardening in Hermes H6 cannot even be tested here. Inject the clock as Hermes does.
- **`Add` differs from Hermes.** ZeusDB's `Add` stores the operand's `Vtyp` (`transaction.go:140`); Hermes' fetch-add keeps the record's. Through the shared `dbclient` protocol, `add` on a typed record resets its type in one database and not in the other.
- **Abandoned calls run.** A call whose context has ended stays queued and is executed later, including taking ownership through the directory. That is within the contract (`ErrOutcomeUnknown`), and removing a ticketed head would strand its grant, so if this is ever changed, change both together.
- **Head-of-line blocking.** One ticketed call holds every later call at that node, including ones that own their footprint. With Z1 fixed, tickets are rare; P4 covers reads.
- **Work on the event loop.** `scan` walks every stamp and every key (`client.go:78-88`), and a witness snapshot scans the whole disk, both on the one goroutine that runs the data plane.
- **Activation errors are invisible.** `reconcile`'s error goes to `activationErr`, which nothing outside the tests reads.
- **Size.** This was Z8, and should have been reported as a defect, not noted as a limit. What remains: the machine holds every record in memory as well as on disk, and a replaced store is installed in one YogaDB transaction.
