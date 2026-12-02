# Hermes code review · 1 December 2026

Reviewed: every non-generated Go file in `tube/hermes/` (`replica.go`, `storage.go`, `membership.go`, `service.go`, `circuit.go`, `client.go`, `wire.go`), the tests, `README.md`, the specs in `proof/`, the original artifact in `orig_pub/Hermes/`, and the parts of `tube/czar.go`, `tube/hlc.go`, `tube/dbclient/` and YogaDB that Hermes depends on. Branch `review`, first at `046ddd39` and rechecked after the rebase at `0c5c474d` (which changed only test files under `hermes/`).

## Summary

The core protocol is sound. I could not construct a safety violation in the INV/ACK/VAL state machine, the O3 direct-ACK path, revision pinning, or the fenced handoff, and the existing randomized schedules with the Porcupine checker pass. The defects are at the edges: the client-facing reply cache, the clock inputs, the service retry loop, the boundary with Tube membership, and one recovery path that ZeusDB has already fixed and Hermes has not.

| ID | Severity | Kind | One line | Red test |
| --- | --- | --- | --- | --- |
| H1 | High | Safety | A parked read reply is handed to a later read that reuses the ID: stale read | `TestReviewH1_ReadIDReuseReturnsStaleValue` |
| H10 | High | Liveness | With one Tube voter permanently isolated, the surviving non-czar replica never installs the new view; writes stop for good | `TestReviewH10_SurvivorsRecoverWhileOneVoterStaysIsolated` (synctest) |
| H7 | High | Availability | A member's TCP reconnect to the czar bumps the view with unchanged members; Hermes stops for about 6 s | `TestReviewH7_ReconnectOfSameIncarnationMustNotBumpMembershipVersion` (in `tube/`) |
| H2 | Medium | Liveness | One write with a huge caller HLC freezes all writes, cluster-wide, permanently | `TestReviewH2_CallerHLCFreezesAllWrites` |
| H8 | Medium | Availability | After `Service.Run` returns the replica stays in the roster and blocks all writes for about 19 s | `TestReviewH8_ExitedServiceLeavesRosterPromptly` (synctest) |
| H3 | Medium | Latency | A lost race costs a full retry period before the rebased attempt starts | `TestReviewH3_ConflictRebaseWaitsForRetryTick` |
| H5 | Low | Resource | Reads of absent keys and rejected packets create permanent cells; `Tick` sorts them all under the lock | `TestReviewH5_AbsentKeysLeakCells` |
| H4 | Low | Usability | `Service.Do` turns permanent client errors into a hang until the deadline | `TestReviewH4_DoHidesPermanentErrors` |
| H9 | Low | Robustness | One caller's short deadline closes the circuit shared with replication traffic | `TestReviewH9_CallerDeadlineMustNotCloseSharedCircuit` (synctest) |
| H6 | Low | Hardening | A grant already seen expired serves again if the wall clock steps back | `TestReviewH6_ExpiredGrantStaysExpiredWhenClockStepsBack` |
| H11 | Critical | Architecture | Recovery state and every key's data went through a Tube manifest at each view change (ZeusDB Z8) | `TestReviewH11_HermesCallsNoTubeKeyOperation`, `TestReviewH11_LargeDatastoreSurvivesViewChangesWithoutRaft` (synctest) |
| H12 | High | Availability | A node that restarts under its name beside a surviving member could not be reached by it: the shared server found the dead connection of the earlier process | `TestDirectorySyncSendsOnlyWhatDiffers` (synctest) |
| T1 | Test | Flake | `TestTubeMembershipAndActivation` fails 7 of 14 times after another synctest test, 4 of 358 alone | existing test |

All eleven red tests are checked in. Each failed for the stated reason on the reviewed tree, and each passes now: the fixes described below have since been applied to the working tree (see **Status** next). The findings are written as found; the quoted test output is from before the fixes.

```sh
cd tube/hermes
go test -count=1 -run '^TestReview' .                  # H1–H6
go test -tags synctest -count=1 -run '^TestReview' .   # adds H8, H9, H10
cd .. && go test -count=1 -run '^TestReviewH7' .       # H7 (two tests), in package tube
```

Baseline on this tree: the untagged Hermes suite passes apart from the six new red tests. `proof/check.sh` was rerun: Lean 4 accepted all five modules with warnings as errors, and the axiom audit printed only `propext`, `Quot.sound` and `Classical.choice`. TLC reproduced the README's figures exactly for all five configurations (573,424 / 262,808 / 1,286 / 157,412 / 51 distinct states) and all four deliberately broken controls were caught. The full `-tags synctest` suite passes apart from the red tests and T1.

## Status · fixes applied

Every finding above has been fixed, and the legacy formats are gone (S1). H2 to H10 and T1 are in commit `32c6a048`. The completion of H1 and the S1 removal came after that commit and are in the working tree. File and line references in the findings below are to the reviewed tree, `0c5c474d`.

| ID | What changed | Where |
| --- | --- | --- |
| H1 | `Service.do` gives every read its own random handle; `Replica.Try` documents that a read ID names one invocation; read replies and update receipts are parked in separate maps, so neither kind can be answered with the other's (`TestReviewH1_ReadNeverCollectsAnUpdateReceipt`, red before this last part) | `service.go`, `replica.go`, `client.go` (`randomID`) |
| H2 | `prepare` rejects a caller HLC more than `MaxCallerHLCLead` (30 days) ahead of `tube.PhysicalTime48()`; running out of clock, round or revision space now fails the request instead of leaving it pending | `replica.go` |
| H3 | An unpinned conflict, local or forwarded, restarts the loop at once | `service.go` |
| H4 | Request defects are a distinct error type (`requestError`) that ends the call, locally and through a new `rejectOp` reply; `Service.do` checks for a reused update ID before it has a base revision | `replica.go`, `service.go`, `circuit.go` |
| H5 | Reads and VALs no longer create cells; `Tick` reclaims idle revision-zero cells | `replica.go` |
| H6 | A grant observed expired stays expired until a later grant arrives (`lapsed`) | `replica.go` |
| H7 | The czar no longer bumps the version for a new source address, **and** remembers an upcall owed after a silent roster adoption (see the note under H7) | `../czar.go` |
| H8 | `Run`'s cleanup requests the member to stop; a malformed upcall is skipped instead of ending `Run` | `service.go` |
| H9 | A link is retired when the peer has left requests unanswered for `circuitTimeout`, tracked per link, not when one caller's deadline passes | `circuit.go` |
| H10 | `tubeStore.Load` probes each voter with its own bound, as ZeusDB does | `membership.go` |
| T1 | Root cause fixed: the member heartbeat no longer closes any connection; a member keeps its Raft connections, and the discovery restart closes only connections to Raft nodes (see T1). The test's call is a single attempt again, and the transport reports `errLinkDown` instead of `ErrUnavailable` | `../tube.go`, `../czar.go`, `tube_test.go`, `circuit.go` |
| S1 | All readers for earlier disk, checkpoint and snapshot formats removed, with no backwards compatibility, as you directed. `wire_gen.go` regenerated with greenpack. `TestReplayPreservesPriorCASDecision`, `TestReadOriginalCheckpoint` and `TestCompactLegacyDiskAndCheckpoint` deleted; the helper in `TestYogaDBReplaceHistory` builds its states directly. README updated | `replica.go`, `storage.go`, `membership.go`, `circuit.go`, `wire.go`, `wire_gen.go` |
| S3 | Done along the way: `Replica.validated` is the one place a cell becomes Valid | `replica.go` |

One existing test helper was edited, in `tube_test.go`: `checkCircuitReconnect`, whose 250 ms context now has to outlast `circuitTimeout` because under the H9 rule a caller's own short deadline no longer retires a link.

Verification on the fixed tree:

- `go test -count=1 .` and `go test -race -count=1 .` pass.
- `go test -tags synctest -count=1 .` passes in full, with `SCEN0=1 SCEN_BATCH=10 HERMES_SIMNET_STEPS=100` for the simnet campaign, and separately all 100 default-length seeds. `TestTubeMembershipAndActivation` passes inside the whole-package run, where it failed 2 of 2 before, and 20 of 20 times after `TestYogaDBServiceRestart`, where it failed 5 of 12.
- In `tube/`: both H7 tests, `Test808`, `Test809`, `Test1011` and `Test1016` pass.
- `SCEN_BATCH=2 go test -race -tags synctest -count=1 .` passes with no race reported. Your shell exports `SCEN_BATCH=100`, so the same command without the override runs 100 simnet seeds, which under the race detector takes about 15 minutes; I compared that run against the original sources and the pace is the same (about 60 seeds in 9 minutes on both), with no race reported in either.

Not done, on purpose:

- The simplifications S2 and S4 to S9. They are refactors better reviewed on their own.
- H6 is the latch only. Anchoring the deadline to the monotonic clock is still worth doing.
- H5 reclaims cells but `Tick` still sorts all of them; the work set in S5 is the follow-up.
- (Moot since H11.) Hermes no longer makes any Tube client operation, so the "no leader known" fallback that H10 added for manifest reads went with the manifest.

## Findings

### H1 · A parked read reply is served to a later invocation (stale read)

**Where.** `replica.go:188-200` (`drain` parks `c.answers[id]`), `replica.go:365-368` (`try` returns it), `replica.go:484` and `:578` (the only places it is cleared: the next validation).

**What happens.** A read that arrives while the cell is Invalid is queued in `c.pending` under the caller's ID. When the cell becomes Valid, `drain` moves it to `c.answers[id]` so that a waiter can still collect it if the cell is invalidated again before the waiter runs. That is deliberate and needed for reader progress under sustained writes. The reply stays there until the *next validation*, and `try` hands it to any call that presents the same ID, including while the cell is Invalid.

If the original caller has gone (context expired, or its `Service.do` forward was answered by a different member), the reply is an orphan. Orphans are routine: `Service.do` forwards a pending read to every other member on each tick, and only one answer is used.

A new read invocation on the same key with the same ID then gets the orphan. If, in between, a newer write was accepted at this replica and completed at its coordinator, the read returns the previous value after the write's client has its response. That is not linearizable.

The package comment says "Calls with the same key and ID must describe the same immutable request." Two reads of one key do, and leaving a read's ID at zero is the obvious thing for a caller to do. `checkCircuitO3` in `tube_test.go` already works around this ("Poll with fresh logical reads"), so the hazard is known to the tests but not stated in the API. The `dbclient` path is not affected because `clientRequest` draws a random ID per request.

**Red test.** `TestReviewH1_ReadIDReuseReturnsStaleValue`. Three replicas. Read ID 0 times out at A behind `put(v1)`; A validates v1 and parks the reply; `put(v2)` is accepted at A and completes at B; a new `Service.Do` read with ID 0 at A returns immediately.

```
stale read: a new invocation after put(v2) completed returned "v1" from an orphaned reply
```

**Fix.** Make a read's waiter handle name one invocation.

1. In `Service.do`, when `q.Kind == Read`, overwrite `q.ID` with a fresh 64-bit nonce before the first `localTry`. Use the same nonce for every local retry and every forward made by that call. Take the nonce from the source `client.go` already uses (`crypto/rand`); a collision between two live readers of one key would merge their waiters, which is harmless, but a collision with a parked orphan is this bug again, so do not use a small counter.
2. Document on `Replica.Try` that a read ID identifies one invocation and must not be reused. `Replica.Try` is the handle-based layer the tests drive directly; it cannot tell a retry from a new invocation.
3. Keep read replies and update receipts in separate maps so a read can never collect an update's `Result` under a colliding ID (on the reviewed tree `answers` held both). I first listed this as optional; it matters for direct `Replica.Try` callers, where the ID is taken as given, and it is done.

The simnet client in `simnet_fuzz_test.go` retries one external read invocation through several `do` calls with one ID. After the fix each `do` call has its own nonce, which only means a timed-out attempt cannot collect its predecessor's parked reply.

**Proof gap.** `cell.answers` is not in any spec. `network_linearizable` in `proof/History.lean` lets a reply be buffered before it reaches *its own* client; nothing models a second invocation presenting the same handle. After the fix the Go code matches that model.

### H7 · A reconnect by an unchanged member forces a full fenced handoff

**Where.** `tube/czar.go:674` (`args.Det.Addr = hdr.Nc.RemoteAddr().String()`), `tube/czar.go:1844` (`detailsChanged` compares `Addr`), `tube/czar.go:708` (`WithinCzarVersion++`). Consequence in `hermes/replica.go:258-266` (`Observe`) and `:280-283` (`open`), `hermes/membership.go:308` (fence). ZeusDB has the same adapter and the same exposure.

**What happens.** The czar replaces each pinging member's `Det.Addr` with the ephemeral source address of the pinger's TCP connection, then treats any difference in `Addr` as a membership change. When a member reconnects to the czar with the same name, the same PeerID and the same listening URL, the czar bumps `WithinCzarVersion`. Hermes' `roster()` ignores `Addr`, so the Hermes roster is identical, but `Observe` only looks at the version: every replica seals (`data.View != observed.View`), waits until the sampled `CzarLeaseUntilTm` plus drift, fetches a snapshot, publishes by CAS and reinstalls. No reads or writes are served in that time.

I measured the handoff in the synctest harness at about 6 s: after a member stop, the czar drops the member at 5.5 s and the two-member view is installed and leased at 11.4 s. `czar.go` has several `continue fullRestart` paths that close and reopen the pinger client, one of them annotated "this is causing too many restarts!". Each one is a cluster-wide Hermes stall.

Safety is not affected. The handoff is correct; it is just unnecessary.

**Red test.** `tube/czar_hermes_review_red_test.go`, `TestReviewH7_ReconnectOfSameIncarnationMustNotBumpMembershipVersion`. It drives `Czar.handlePing` directly: join, heartbeat on the same connection, then a ping from a new source port.

```
a reconnect by an unchanged member moved the membership version {CzarLeaseEpoch: 1  WithinCzarVersion: 1} -> {CzarLeaseEpoch: 1  WithinCzarVersion: 2}
```

**Fix.** In `handlePing`, separate identity from routing metadata. Bump the version when `Name`, `PeerID`, `URL`, `PeerServiceName`, `PeerServiceNameVersion` or `NonVoting` changes. When only `Addr` differs, assign `det.Det.Addr = args.Det.Addr` in place and do not bump. `det` already points into `s.members`, so ping replies and the next czar-key write carry the new address. I checked the consumers: the only `Det.Addr` anyone dials is the czar's own (`czar.go:1619`); a member's `Addr` is used for display. `hashPeerIDs` already excludes `Addr`, so the stated rule "only upcall if members PeerIDs actually changed" becomes true.

The red test also asserts the czar still records the new source address, so a fix that simply ignores the change will not pass.

**That fix is not sufficient on its own. I found this out by applying it.** With only the change above, `TestReviewH10` and `TestTubeMembershipAndActivation` both failed: after a czar failover the surviving non-czar member never received a membership upcall for the new epoch, so its Hermes replica held a valid grant for a view it had never observed. The cause is in the NotCzar transition (`czar.go`, "NotCzar primary"). A member that loses the czar election adopts the winner's roster from the czar key with `setVersNoUpcall`, and the comment there says the upcall will come once it has pinged the actual czar. That worked only because the member's first ping arrived from a new source address and so bumped the version. Without the bump the ping reply confirms exactly the roster already stored, the hash is unchanged, and `setVersAt` returns before the upcall.

The complete fix therefore has a second part: `setVersAt` records that an upcall is owed whenever it advances the roster silently, and the next update that is allowed to upcall delivers it even if nothing differs. `TestReviewH7_SilentRosterAdoptionStillUpcallsOnConfirmation` in `tube/czar_hermes_review_red_test.go` pins it, including that an unchanged heartbeat afterwards stays quiet.

I do not recommend a Hermes-side shortcut (skipping the fence when the member set is unchanged). The fence is what makes it safe to promote a donor's tentative successor at activation while a lagging member can still read the parent under its old grant. Removing it needs a different handoff rule and new proofs.

### H10 · A permanently isolated Tube voter stops the survivors from recovering

**Where.** `membership.go:70-91` (`tubeStore.Load`), in particular `:80`. Compare `zeusdb/membership.go:69-100`.

**What happens.** Isolate one data member together with the Tube voter beside it and never heal. The other two voters keep a Raft quorum, Tube removes the lost member, and the czar publishes a two-member roster. The survivor that becomes czar loads the activation record and installs the new view. The other survivor's Tube client has lost its Raft leader, so its manifest read fails with "no leader known". `Load` then calls `HelperFindLeader` inside the same five-second deadline as the read that just failed. The isolated voter swallows that deadline, on every attempt, so the client never learns the new leader. `reconcile` returns the error, `Service.Run` discards it (`service.go:124`), and the replica sits sealed with a valid grant for a view it never installs. It never ACKs, so no write commits in the new view. Reads continue at the one replica that did install.

This is the scenario ZeusDB's design note calls out under "Availability during a persistent partition". ZeusDB hit the same failure, and its verification record says so: "Manifest discovery now gives each configured Tube voter its own bounded probe after a failed read. An isolated voter could otherwise consume the discovery deadline." That fix was made in `zeusdb/membership.go` and not carried to Hermes. Hermes has no test that holds a partition open; every Hermes fault schedule heals before checking progress.

**Red test.** `TestReviewH10_SurvivorsRecoverWhileOneVoterStaysIsolated` (synctest), modelled on `zeusdb.TestNoHealPartition`. Three runs, same result each time; which survivor is stuck depends on which one becomes czar.

```
after one minute with a Raft quorum intact: member-1 serving=true (manifest read: <nil>), member-2 serving=false (manifest read: ahem. no leader known to me (node 'member-2'))
```

**Fix.** Port ZeusDB's fallback: give the read its own three-second deadline, and after a failed read probe each voter in `cfg.Node2Addr` with `GetPeerListFrom` under its own one-second deadline taken from the outer context, stopping at the one that reports itself leader and closing the circuits to the others. I applied exactly that to `tubeStore.Load` through a build overlay and reran the test: both survivors were serving within 20 s and the test passed. Then keep the test. See S9 for why this drifted.

### H2 · A caller-supplied HLC can saturate the cluster clock

**Where.** `replica.go:462-469` (the origin folds `Write.Hlc`, and for non-CAS kinds `Expect.Hlc`, into `r.clock`), `replica.go:459` (`if r.clock == math.MaxInt64 { return nil }`), `replica.go:68` (only the single value `MaxInt64` is rejected), `replica.go:305` and `:535` and `storage.go:237` (the clock is taken from checkpoints, INVs and disk).

**What happens.** Advancing past the caller's timestamp is intended. There is no upper bound. A write stamped `MaxInt64-1` makes `ReceiveMessageWithHLC` return `MaxInt64`, which becomes `r.clock` at the origin and, through `KeyState.Clock` in the INV, at every member. From then on `drive` returns nil for every update that needs a version, on every key, at every replica. Callers are not told; they wait until their deadline. `Clock` is in the checkpoint and on disk, so view changes and restarts do not help.

Smaller values do proportionate damage: a timestamp a century ahead pins the physical part of every later HLC there and versions advance only by the logical counter.

**Red test.** `TestReviewH2_CallerHLCFreezesAllWrites`. One poisoned put at A through a normal three-member round, then an ordinary put on another key at B.

```
replica b can no longer propose any write: clock=9223372036854775807 (MaxInt64=true)
```

**Fix.**

1. Bound the lead a caller may claim. In `try`, after `prepare`, reject a `Write.Hlc` (and a non-CAS `Expect.Hlc`) whose physical part exceeds `tube.PhysicalTime48()` plus a configured lead. Compare against the same physical clock the HLC code uses, not `r.now`: the unit fixtures run `r.now` at Unix time 100 while `TestRecordVersionAndOwnership` and `TestTubeMembershipAndActivation` deliberately send a timestamp one hour ahead of real time and expect it to be absorbed. ZeusDB has the same defect and its `TestServiceDiskRestart` goes 2^48 ns (about 3.3 days) ahead, so use one bound for both: a default lead of 30 days keeps all three tests passing.
2. Make exhaustion loud. The two silent `return nil` exits in `drive` (`:452`, `:459`) should fail the chosen request with a distinct error rather than leave it pending forever.

With any finite lead the clock cannot run away: beyond physical time it advances one 65 µs unit per 65,536 writes.

The red test accepts either outcome for the poisoned write (rejected or absorbed) and only requires that later writes still work.

### H8 · A replica whose `Service.Run` has returned keeps its seat in the roster

**Where.** `service.go:91-100` (the deferred cleanup stops the replica and the transport, not the member), `service.go:130-140` (exits on store failure, on a malformed upcall, on context cancel), `tube/czar.go:914-921` (`publishOperatingLease` blocks unless halted).

**What happens.** Once `Run` returns, the replica is permanently stopped and `Attach` refuses the same `RMember` again. The `RMember` goroutine carries on renewing membership, so the dead replica stays in the roster. Hermes needs every roster member's ACK, so no write can commit. Recovery today is accidental: nobody drains the 10-slot `OperatingLeaseRenewCh` any more, the member goroutine blocks on its eleventh renewal, stops pinging, and the czar expires it one member lease later.

`cmd/hermes` exits the process when `Run` returns, so the shipped binary is not affected. An embedding application, or any path where `Run` returns an error while the process lives on, is. Two of the exits are easy to hit: `roster(update)` returning an error for one malformed upcall (`service.go:137-140`) and a storage fault.

**Red test.** `TestReviewH8_ExitedServiceLeavesRosterPromptly` (synctest). Three members; cancel only C's `Run` context; time how long A's observed roster still names C.

```
a replica whose Service.Run had returned stayed in the roster for 18.8s (bound 10s); no write could commit in that time
```

Control: stopping the member instead removes it in 5.5 s (three runs: 5.5, 5.6, 5.5), so the 10 s bound has margin on the fixed side and none on the broken side.

**Fix.** In `Run`'s deferred cleanup, first call `s.member.Czar.Halt.RequestStop()`. The member is useless to anyone else after this point, so ending it is the honest signal to the czar. Separately, do not treat one malformed upcall as fatal: log it and skip the `Observe`. That fails closed, because grants carry the issuer's version and `open()` already refuses to serve when the grant's version differs from the installed view.

### H3 · A lost race costs one full retry period

**Where.** `service.go:241-250` (`finish`), `service.go:251-287`.

**What happens.** When `localTry` returns `errConflict`, `finish` clears `base` and reports "not done". Control falls into the `select`. The wake channel was sampled at the top of this iteration, after the validation that produced the conflict, so nothing will close it. The call sleeps until `tick.C`, then rebases. The replica was Valid at the next revision the whole time. Under contention on one key, each loss adds `period` (150 ms in the tests) of latency.

**Red test.** `TestReviewH3_ConflictRebaseWaitsForRetryTick`. Single member, retry period one hour, a competing update with a smaller ID already queued so ours loses revision 1.

```
Do stalled after losing one race on an idle single-member replica: context deadline exceeded
```

**Fix.** On an unpinned conflict, `continue` the loop instead of falling into the `select`. The next iteration calls `revision()`: if the cell is Valid it pins the new base and tries at once; if it is Invalid, `base` stays nil and the call waits as before. It cannot spin, because a second conflict requires another operation to have committed in between. Apply the same rule to a conflict returned by a forwarded `Call` in the tick branch.

### H5 · Cells are created for keys that hold nothing

**Where.** `replica.go:360` (`try` calls `r.cell(q.Key)` before deciding anything), `replica.go:519` (`Deliver` creates a cell before `receive` validates the packet), `replica.go:494-510` (`Tick` collects and sorts every key on every tick under `r.mu`).

**What happens.** A read of an absent key leaves a permanent empty cell. So does any packet naming a new key, including one that `receive` then rejects. Cells are only dropped at a view change. `Tick` is O(n log n) in the number of cells and runs under the mutex that every read takes, so probing absent keys grows memory and slows every other request. `scan` walks them too.

**Red test.** `TestReviewH5_AbsentKeysLeakCells`: 1,000 reads of distinct absent keys plus one rejected VAL.

```
replica retains 1001 cells for keys that hold no data and have no work pending
```

**Fix.**

1. In `try`, look up without creating. A missing cell is exactly a Valid cell at revision 0 with no value; `revision()` already treats it that way. A read of a missing cell returns absent immediately. Create the cell only when queuing an update.
2. In `Deliver`, look up without creating; create only when `receive` installs an INV or records an early ACK. A VAL for a missing cell is a no-op.
3. In `Tick`, delete any cell with `valid && state.Revision == 0` and empty `pending`, `answers` and `early`. Such a cell has tag zero (a tag only advances together with a revision of at least 1), so deleting it loses nothing.
4. Better still, keep a set of cells that need work (Invalid, or non-empty `pending`) and have `Tick` sort and visit only those. See S5.

### H4 · `Service.Do` hides permanent errors

**Where.** `service.go:249` (`return got, done && err == nil, nil`), `circuit.go:128` and `:148-156` (a remote failure is reported as `pendingOp`).

**What happens.** `finish` drops every error except conflict and unknown. `ErrUnavailable` should be retried. A request ID bound to a different pending command, a store error, or an invalid forwarded request should not: `Do` retries them until the context ends and reports a timeout. With `context.Background()` it never returns.

**Red test.** `TestReviewH4_DoHidesPermanentErrors`.

```
Do reported a timeout; the replica's answer to the same request is: request ID 5 reused
```

**Fix.** Classify. From the local replica, only `ErrUnavailable` is retryable; return anything else. From a forwarded call, transport errors are retryable. Add a reject opcode carrying the message so a remote permanent rejection reaches the caller instead of being flattened to `pendingOp`.

### H9 · A caller's deadline closes the shared circuit

**Where.** `circuit.go:281` (`context.WithTimeout(ctx, circuitTimeout)` derives from the caller's context), `circuit.go:299-306` (on `DeadlineExceeded`, forget the link and close the circuit).

**What happens.** The teardown is meant for a peer that stayed silent for `circuitTimeout`. The test `errors.Is(ctx.Err(), context.DeadlineExceeded)` is also true when the *caller's* deadline was shorter. The link is shared per destination with INV, ACK and VAL and with every other forwarded request, which then fail with `ErrUnavailable` and redial. Clients with tight deadlines can keep a healthy link flapping.

**Red test.** `TestReviewH9_CallerDeadlineMustNotCloseSharedCircuit` (synctest). Warm the link A→B, then issue one read with a 500 ns deadline.

```
one caller's expired deadline (context deadline exceeded) closed the circuit shared with replication traffic
```

**Fix.** Run a local `time.NewTimer(circuitTimeout)` beside the caller's context. Tear the link down only when that timer fires. When the caller's context ends first, return its error and leave the link alone.

### H6 · An expired grant comes back to life if the wall clock steps backwards

**Where.** `replica.go:280-283`.

**What happens.** `open()` re-evaluates `now < Until - drift` on every call. After the replica has observed expiry, the group may fence it out and activate a view without it. A backward wall-clock step larger than the margin makes the same grant valid again, and the replica serves reads from a superseded view. The grant deadline arrives over the wire with no monotonic reading, so Go compares wall clocks.

Bounded skew is a stated assumption, so this is hardening.

**Red test.** `TestReviewH6_ExpiredGrantStaysExpiredWhenClockStepsBack`.

```
a grant already observed as expired served again after the clock stepped back: done=true err=<nil>
```

**Fix.** Latch it: remember the latest `Until` that was observed expired for the current view, require `granted.Until` to be later than that in `open()`, and have `Renew` ignore same-view grants at or before it. A newer grant reopens the replica (the test checks this). To also cover a step that happens before expiry is observed, anchor the deadline to the monotonic clock in `Renew`: `deadline = received.Add(g.Until.Sub(received) - drift)` where `received = r.now()`. With `time.Now` that value carries a monotonic reading and later comparisons ignore wall steps.

The fence in `reconcile` (`membership.go:308`) has the mirror-image exposure to a forward step at the reconciler. I see no cheap fix for that one; it stays an assumption.

### H11 · Hermes kept its recovery state, and all of its data, in Raft

**Where.** `membership.go` as reviewed: `ManifestStore`, `tubeStore.Load` and `Publish`, `Checkpoint.Keys`, `reconcile`.

**What happened.** The same design as ZeusDB had (Z8 in `../zeusdb/REVIEW.md`). To activate a view, one replica wrote the recovered state of every key as one value to a Tube table, and every replica read it back. Raft is for membership only, so this was a design defect, and the first version of this review did not report it. It also bounded the datastore by one Tube value; for ZeusDB the measured cliff was about 0.6 MB, after which no view change ever completes. And `replicaStore.install` rewrote every key at every view change.

**Fix.** Hermes now reads and writes nothing in Tube. A view change is settled among the members of the new view:

- Each reports what it holds: the view its store last installed and, if it ran that view in this process, its accepted states for the keys it has not seen validated.
- Who is current is decided by the membership service's tenure (`../czar.go`), as in ZeusDB: the base is the newest view held by a store whose node has been in the roster since.
- The image is the accepted state of one store at the base, the donor. That is the rule Hermes already had (any one sealed member's accepted state holds every committed write); what the manifest's compare-and-swap used to choose is now a function of the reports, so every member picks the same donor.
- A member at the base that knows its unvalidated keys takes the donor's states for the keys that either of them has unvalidated, and writes nothing else. `proof/Hermes.tla` gained the invariant this relies on, `ValidAgree`: members that have a key validated in the same view hold it in the same state (573,424 and 262,808 states, both configurations).
- Any other member is given the image by a member that has installed the view: by directory sync through the jsync API when both have a directory (`dirsync.go`, shared code in `../storesync`), otherwise key by key in pages. You decided against recording pending keys on disk, so a process restarted on its predecessor's store is in this group. A node that is about to join pre-copies a member's directory first, outside the roster, so that this push sends only what changed since (`precopy.go`; see the README).
- Nothing is served in a view until every member has installed it (`Replica.barrier`).
- `replicaStore.install` writes only the keys whose state differs.

**Tests.**

- `TestReviewH11_HermesCallsNoTubeKeyOperation` parses the package and fails on any call to a Tube key operation. It was red until this change.
- `TestReviewH11_LargeDatastoreSurvivesViewChangesWithoutRaft` (synctest, real Tube membership, stores on disk) takes a 3 MiB datastore through two joins by directory sync, the loss of the founder (which is the czar), after which the survivors write no key at all, and a restart of a survivor on its own store.
- `TestDirectorySyncSendsOnlyWhatDiffers` (synctest): 2,092,433 bytes to give a 2 MiB store to an empty member, 267,279 bytes to bring a returning member up after two 100 KiB keys changed. `TestDirectorySyncByJsyncOverRealConnections` runs it on a real network.
- `recovery_test.go` has the cases one by one: survivors take the donor's state for the keys they differ on and copy nothing; a restarted store is given the image; the stale returner cannot seed a view; nothing is served behind the barrier; an image is copied in pages; base and donor are a function of the reports; an install writes only what differs.
- The existing suites were converted from the manifest fake to reports between replicas. `TestFaultSchedules` now runs with the barrier on, as a service does. Two tests changed meaning: `TestYogaDBServiceRestart` restarts the same node (a store under another node's name, alone, is not vouched for and stays closed), and the T1 test that counted failed manifest reads is gone with the manifest.
- `proof/check.sh` passes with the new invariant.

**Not modelled separately for Hermes.** The tenure, report-completeness and barrier arguments are model-checked in `../zeusdb/proof/Recovery.tla`. Hermes' own model still has one checkpoint chosen at the view boundary and installed by all; it does not model how the donor is chosen or the directory copy.

### H12 · A restarted node could not be reached by a surviving member

**Where.** `circuit.go`, `link`: outbound circuits were opened with `StartRemotePeerAndGetCircuit` on the member's shared rpc25519 server.

**What happened.** The shared server finds a connection to a peer by its address. After that peer's process has restarted, the server can find the connection the earlier process had made to it, which is dead, and every request then times out (`time-out waiting for call to complete`), for as long as the stale entry stays. A node that came back under its name beside a surviving member could ask that member, and could not be asked by it. With the manifest this showed only as writes that never committed after such a rejoin; with reports between members it stops the view change, which is how I found it. ZeusDB did not have it: each of its links owns a client.

**Fix.** Each Hermes link now owns its client, as in ZeusDB (`circuitPeer.dial`), and links to incarnations that have left the roster are retired (`retireAbsent`). `BenchmarkTransactionsRAM` is unchanged by it (Put about 1,900 txn/s, Put8Clients about 10,300).

**Test.** `TestDirectorySyncSendsOnlyWhatDiffers` stops a member, waits for its node to be dropped, and starts it again under the same name beside the member that stayed. Before the change the member that stayed could not get its report.

### T1 · `TestTubeMembershipAndActivation` is flaky, and order-dependent

On the untouched tree the test fails at `tube_test.go:265` (line 305 before the benchmark helpers moved to `cluster_test.go`), always with the same message:

```
superseded forwarded CAS returned replica has no active leased data view
```

| How it was run | Failures |
| --- | --- |
| Alone (`-run TestTubeMembershipAndActivation`) | 4 of 358 |
| After `TestYogaDBServiceRestart` in the same process | 5 of 12 |
| Whole `-tags synctest` package | 2 of 2 |

I tagged each `ErrUnavailable` return in `circuit.go` using a build overlay (no source change). The failing one is `circuit.go:309`: the outbound circuit B→C was halted while the request was waiting. The test makes a single `transport.Call` right after a czar change and a Raft leader stop and expects a definitive answer. Production callers go through `Service.do`, which retries, so the visible failure is a test defect.

**Root cause, found afterwards.** The halt reason on the pre-fix tree is always `conn shut: c.halt.ReqStop.Chan`: the local rpc25519 client was closed. The closer is Tube. In the non-czar branch of the RMember loop, after every successful heartbeat ping (once a second), `czar.go` called `cli.closeAutoClientSockets()`, and `TubeNode.handleCloseAutoClientSockets` closed every auto-client connection on the member's rpc25519 server. Hermes' outbound circuits are auto-clients on that same server. So every second each non-czar replica lost all its outbound links: whatever INV, ACK, VAL or forwarded request was in flight was dropped and left to the retry timer, and the next send paid for a dial. The flaky call was a request in flight at that instant. ZeusDB was spared only because it dials its own client per link.

The same call also closed the member's connections to the Raft cluster while they were in use. A replica waiting out a handoff rereads the activation record on every retry tick, so once a second its read found the connection gone ("no leader known"), redialed every voter, and lost the connection again at the next heartbeat. A settled non-czar member held no connection to Raft at all, the leader's included, so the first thing it had to do when the czar died was rediscover the leader.

**Why the call existed, and why it is gone.** It was added on 2026-01-26 "to save file handles on the raft cluster", made once-per-member on 01-30, and made unconditional later that day because the connections kept coming back. They came back because they are used. I measured what leaving them open costs, with three members on a three-node Raft cluster (`leader` is node 0; times are simulated):

| Variant | Raft connections per member (czar, other, other) | Member connections held at each Raft node | Goroutines, whole simulation | Czar and Raft leader lost together: survivors serving after |
| --- | --- | --- | ---: | ---: |
| As found (every heartbeat, every auto-client) | 3, 0, 0 | 1, 1, 1 | 91 | 16.4 to 16.5 s |
| Keep only the leader's, close idle spares | 3, 1, 1 | 3, 1, 1 | 109 | 15.15 s |
| Never close (the fix) | 3, 3, 3 | 3, 3, 3 | 125 | 15.15 s |

Four seeds each, identical within a variant except as shown. What this says:

- The number of connections is bounded. rpc25519 keeps one auto-client per destination address, so a member holds at most one connection per Raft node. Nothing accumulates across leader changes or czar changes (still 3 per survivor 30 s after the failover).
- An open connection costs the Raft node one file descriptor and two goroutines (four goroutines per connection across both ends in the table), and carries no traffic while idle.
- The czar was never in the branch that closed, so it always kept all three. The saving was only ever the non-czar members' connections.
- Closing bought nothing measurable and cost 1.3 s on a correlated failover, plus the two bugs above.

So the heartbeat no longer closes anything, and a member keeps its Raft connections for as long as it lives. Housekeeping does not belong on a one-second heartbeat in any case. If file handles on the Raft nodes ever do matter (thousands of members), the place to save them is leader discovery, which is the only thing that opens the spares: `HelperFindLeader` already drops the circuits to non-leaders (`KEEP_CKT_ONLY_IF_LEADER`) and could drop their sockets at the same moment, once, with the leader known.

What remains of the mechanism, in `tube.go`: `closeAutoClientSockets` is still called from the two places in the czar loop that restart leader discovery after it fails or reports a changing leader (from commit `ddfefc8c`, "member seem stable under raft leader change"). It now closes only connections to configured Raft nodes (`autoClientIsToRaftNode`, compared by host because `Node2Addr` holds full peer URLs), so a discovery restart cannot take down another service's links either.

Red tests, all green now:

- `TestReviewT1_MemberHeartbeatMustNotCloseHermesCircuits`: a Hermes link survives the member's heartbeats.
- `TestReviewT1_HeartbeatMustNotCloseRaftConnectionInUse` counted manifest reads that failed while a member joined a healthy cluster (4 of 34 before). It went with the manifest (H11): Hermes reads nothing from Raft now.
- `TestReviewT1_IdleMemberKeepsItsRaftConnections`: after 30 idle heartbeats the member still holds its Raft connections, the leader's among them, and its next manifest read succeeds.
- `TestReviewT1_OnlyRaftNodeAutoClientsAreClosed` in `tube/`: the discovery restart is scoped to Raft nodes.

I checked causation on the original flaky test too. On the pre-fix commit `0c5c474d`, run after `TestYogaDBServiceRestart`, `TestTubeMembershipAndActivation` failed 11 of 32 times, always with the message above. With that one call in `czar.go` removed by a build overlay and nothing else changed, it failed 0 of 32.

On the order dependence: I found no protocol state leaking between tests. The failure needs a request to overlap a once-per-second close, so it depends on phase, and what ran earlier in the process shifts the phase. With the close gone there is no window left, so I did not pursue which shared stream shifts it.

**Fix.** The root cause above. The test makes its single attempt again: I first added a retry there, and took it out once the cause was fixed, because a retry would hide the close coming back. (On today's tree the single attempt passes even with the heartbeat close restored, 0 of 16, because the other fixes moved the timing. The overlay run on `0c5c474d` is the evidence, not that.) The transport also has its own error for "link down" now: `ErrUnavailable` ("replica has no active leased data view") used to be returned for a closed circuit, which is what made this failure misleading.

## Simplifications

Each of these preserves behavior. They are ordered by how much they remove.

**S1. Delete the legacy formats, if no legacy data exists.** About 150 lines of source plus generated code exist only to read formats from earlier in development: `LogEntry`, `LegacySnapshotReply`, `replayLegacy`, `swappedOnReplay`, `compactLogs`, `historyKey`, the legacy branch of `restore` (`storage.go:189-204`, `:241-266`), the format probe in `openStore` (`:152-159`), two of the three branches in `decodeCheckpoint` (`membership.go:117-128`, `:135-170`), `legacySnapshotReplyOp` and its branch in `Snapshot` (`circuit.go:355-366`), and the missing-route fallback (`membership.go:321-323`). `swappedOnReplay` in particular encodes rules about three generations of CAS semantics. This is your call: it is only safe if no database, Tube manifest or running peer still uses an old format. If so, also drop `TestReplayPreservesPriorCASDecision`, `TestReadOriginalCheckpoint`, `TestCompactLegacyDiskAndCheckpoint`, and rewrite the helper in `TestYogaDBReplaceHistory` that builds states with `replayLegacy`.

**S2. Remove the disk read from the local read path.** `try` reads the value row on every local read (`replica.go:372-382`) although `c.state.Value` already holds the bytes: `restore` loads them, `install` and INV carry them, and every acceptance writes disk and memory together under `r.mu`. Deleting `replicaStore.read` and the second `open()` check removes an I/O and a YogaDB lock acquisition from what the README calls a one-step local read. If the read is wanted as a corruption check, a periodic scrub outside the request path does that job.

**S3. One function for "become Valid".** The four statements `clear(c.answers); c.valid = true; r.notify(); c.drain()` appear in `drive` (`:484-487`) and in the `Validate` case (`:578-581`). A `func (r *Replica) validate(c *cell)` keeps them from drifting apart, which matters because their order is load-bearing (clear before drain).

**S4. One function for "count a vote".** The equal-tag INV path (`:550-555`) and the ACK path (`:570-575`) both do `c.acks[from] = true` and call `drive` when the set is full.

**S5. Split `drive` and give `Tick` a work set.** `drive` proposes, certifies, and replays depending on state. Three small functions (`propose`, `certify`, `replay`) read more easily and make the two silent exits in H2 visible. A set of cells needing work replaces the full sort in `Tick` and removes the cost side of H5.

**S6. A reply struct instead of status-as-opcode.** `resultOp`, `pendingOp`, `conflictOp`, `unknownOp` (plus the reject status H4 needs) encode one enum in the fragment opcode. A small Greenpack `TryReply{Status, Result, Revision}` is easier to extend. Returning the peer's revision with a pending reply also removes the separate `revisionOp` round trip that `Service.do` makes before each forward.

**S7. Flatten `Service.do`.** The `finish` closure mutates `base` as a side effect and returns a three-valued result that the caller reinterprets. An explicit `switch` on the error in the two call sites is shorter and is where H3 and H4 get fixed.

**S8. Unexport or pin `Replica.Try`.** It submits updates with no base revision. An unpinned retry after the receipt has been superseded applies the update twice; the comment on `Service.Do` says so. Only tests need the unpinned form.

**S9. Share the adapter code with ZeusDB.** `hermes/` and `zeusdb/` each carry their own copy of `roster()`, `ManifestStore`/`tubeStore` (`Load`, `Publish`, the staged genesis), `resolvedPath`/`separateDataDir`/`dataPath`, the lock-and-header part of `openStore`, and the circuit plumbing (`link`, `forget`, `readReplies`, `request`, `serve`, `sendFragment`). The copies have already diverged in ways that matter: ZeusDB's `Load` has the per-voter probe and Hermes' does not (H10); ZeusDB's links own their physical client and retire links to departed incarnations, Hermes' do not. A small shared package for the membership adapter, the manifest store and the circuit peer would remove roughly 400 duplicated lines and make a fix land in both systems at once. H7 and H8 also apply to both.

## Deviations from the original Hermes

I compared against `orig_pub/Hermes/tla/Hermes.tla` and `HermesRMWs.tla`. The deviations are deliberate and I agree with each.

| Original | Here | Assessment |
| --- | --- | --- |
| One global `epochID` and `aliveNodes` that every node sees at once | Per-replica view, operating grant bound to the view, time fence, activation record selected by Tube CAS | Required. The original model has no state in which two nodes disagree about membership, which is exactly where stale reads come from in practice. |
| Follower replays only when `~isAlive(nodeLastWriter)` | Any Invalid holder replays on timeout | Required for liveness. A lost VAL with a live coordinator strands the follower in the original. `TestEarlyValidationReplay` covers it. |
| Writes step the version by 2, RMWs by 1, a conflicting RMW aborts | Every update is an RMW at height + 1 | Gives up the blind-write fast path for one uniform rule. It is what makes revision pinning and the single-successor argument simple. |
| Coordinator alone collects ACKs and sends VAL | O3: every INV recipient multicasts its ACK; any holder can certify | Sound. `Replica.lean`'s `certificate` does not depend on who counts. Cost is quadratic ACK traffic. |
| No client model | Operation IDs, one receipt per key, revision-pinned retries, `ErrOutcomeUnknown` | New obligations, covered by `History.lean` except for the reply cache (H1). |
| RMW replay resets collected ACKs | ACKs are kept across replay within a view, discarded at activation | Sound because an ACK names an exact tag and view. |

## What I checked and found correct

- **Single successor per revision.** A replica ACKs tag T only while its own tag equals T. An origin installs its candidate before sending and only moves up. So a full certificate for T excludes every sibling, and every member holds T at certification. Tags and revisions advance in lockstep within a view because a proposal at round r+1 requires a Valid state at round r, which requires every member to have installed some round-r tag.
- **Early ACKs.** `installVotes` merges votes that arrived before the INV, and drops retained tags that can no longer win. A vote is the same evidence whichever order it arrives in.
- **VAL.** Only sent by a holder with a full certificate; only applied to the exact installed tag.
- **Donor snapshot.** A sealed donor's state contains every committed update plus at most one tentative successor per key. An ACK still in flight when the donor sealed is for a tag the donor held; if the donor later moved to a higher sibling, the lower one can never be certified.
- **`Uninstalled` attestation.** A source-roster incarnation that has observed a later view and never installed the source can never install it (`install` requires equality with the monotone `observed`), so it never ACKed in the source and nothing committed there. `diskWitness` extends this to dead predecessors through the exclusive database lock and the atomically saved `Owner`/`Joined` header. `yogadb.Update` syncs at begin and at commit with the configuration Hermes passes (`OmitMemWalFsync` left false), so an acceptance is on disk before its ACK leaves. I read the call path but did not audit YogaDB's recovery.
- **Conflict is definitive.** `errConflict` is returned only by a Valid, leased replica at exactly base+1 holding a different ID. That fact is stable across view changes because the checkpoint contains the committed prefix.
- **Lease arithmetic.** Member grants are capped by the czar at its own lease minus drift (`czar.go:274-282`); `Renew` drops a grant that outlives its issuer; the fence uses the first-observed `CzarLeaseUntilTm` of the target view, which is no earlier than any source-view grant.
- **Storage failure.** A failed `persist` leaves the candidate in memory but sets `storeErr`, and every path that could expose it checks `storeErr` or `open()` first.
- **Scan.** All matching cells Valid at one instant under the lock at a leased replica is a consistent snapshot: no other replica can have completed a later write on any of those keys without this replica's ACK.

One idea I considered and am not recommending now: a replica that learns a candidate by replay could count the origin's vote from the tag alone, since the origin installs before it sends (`issued p → ack (owner p) p` is an invariant of the Lean core model). It would let survivors finish a round whose origin died mid-broadcast. The gain is small, because the dead origin still blocks the next write until the view changes, and it widens the evidence rule that `O3.lean` states.

## Assumptions and limits worth writing down

- **Clocks.** Lease safety assumes skew within `ClockDriftBound` and no wall-clock steps (H6). `Attach` accepts a drift bound of zero.
- **Tube reads.** `tubeStore.Load` must be linearizable. A stale "key not found" would make a replica with an installed database call `failStore` (`membership.go:286-294`), which is permanent.
- **Handoff cost.** Every real membership change stops reads and writes for the remaining czar lease plus drift, about 6 s with the current constants.
- **Size.** The checkpoint is the whole keyspace in one Tube value and one snapshot fragment, and the snapshot request has a fixed one-second budget (`circuitTimeout` in `circuit.go:281`; the two-second `trial` context in `reconcile` never gets to apply). A donor that cannot scan, encode and send its whole state inside that second can never complete a handoff. Deleted keys keep their metadata forever (needed so that a revision-pinned retry cannot be reapplied to a recreated key). All values are held in memory.
- **Throughput.** Each acceptance is one synced YogaDB transaction under the replica-wide mutex, so reads on every key wait for it.
- **Operation IDs.** A receipt is matched by ID alone. Two clients using the same ID for different updates on one key means the second is told it succeeded with the first one's result. `KeyState` could carry a digest of the request to detect this.
- **Observability.** `reconcile` errors are discarded (`service.go:124`). "waiting for a sealed donor" and "Tube roster differs from activated roster" are states an operator needs to see.
