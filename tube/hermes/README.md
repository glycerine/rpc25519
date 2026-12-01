# Hermes · 30 November 2026

The unit of atomicity is one key, as in §3.6 of hermes.pdf. A client supplies a stable operation ID and an immutable command. Read returns the current value, put replaces it, and compare-and-swap returns the observed prior value and whether the replacement took effect. A failed comparison is a completed operation. Fetch-add returns the old value and installs the sum. The Go wire format interprets input bytes as unsigned big-endian magnitudes. Missing and empty operands represent zero, and the result uses the minimal byte encoding. Initial absence is a distinct value. Transactions spanning several keys would require another protocol.

## Data path

In the original Hermes protocol, a coordinator that suspects a lost ACK retransmits its INV. A follower stranded in Invalid can replay that same write using its saved key, proposed value and original logical timestamp. For an increment the saved value is the computed sum. Replaying the INV therefore never adds the delta a second time. Sections 3.2, 3.4 and 3.6 of [the Hermes paper](hermes.pdf) describe this recovery. Returning an old client's original fetch-add result after subsequent writes was an additional API guarantee introduced by this Go implementation.

Use the baseline Hermes local read, all-member invalidation, acknowledgment, validation and follower replay mechanisms. Any admitted member can coordinate an update. Run blind puts through the RMW path as unconditional replacements. This gives up the paper's non-conflicting blind-write optimization and its +2 version spacing. Every candidate is now a conditional successor of a particular committed parent. Enable O3 for every update, including CAS and unconditional replacement. The only decision evidence a replica consumes is its own state and messages from named members.

1. From Valid at head H, an origin chooses timestamp (H.height + 1, origin incarnation), computes the command against H, installs the candidate Invalid and sends INV to everyone. Origin identity has a total order. The materialized candidate includes its per-key revision, operation ID and latest reply. A replica issues at most one candidate at a given height in a view.
2. On INV with a greater timestamp, install the immutable candidate and become Invalid before ACK. On equality, ACK the existing candidate, preserving validity and payload. For an older INV, return the newer candidate. Treat self as having accepted an operation only after installation. The ACK identifies key, view, timestamp and accepting incarnation. Network faults include omission, duplication and reordering. Peers are non-Byzantine.
3. Any holder can retransmit its INV and collect its own all-member certificate. With an exact certificate for its current candidate it becomes Valid and sends VAL. Under O3, each recipient of an INV sends its own ACK directly to all other view members. The INV itself carries the sender’s vote. A follower that assembles every vote may publish immediately, answer local waiters, and initiate its next update before the coordinator’s VAL arrives. Retain early ACKs by exact tag within the view, and combine them only after installing the matching INV. Clear all evidence on activation. A receiver of VAL only validates the exact installed timestamp. A stalled holder replays on timeout even while the origin is alive. A lost VAL must never require the original client to issue another request.
4. A new update starts from a leased, valid revision. Every automatic retry carries that base revision and the same operation ID. If the current proposal has that ID, a valid replica can return its reply. If a different operation occupies exactly the next revision, the original attempt lost and the service may safely rebase it. If the key has advanced further, the service returns `ErrOutcomeUnknown`. It has too little information to reissue the update safely.

A local read of a valid value completes in one step. Pending calls wait for validation. Each replica keeps a transient reply for a queued caller that observed a briefly valid value. Collection or the next validation releases it. Within a call, `Service.Do` can forward its revision-bound attempt to another member.

### Why all ACKs are evidence of one successor

During competition at a single height, each origin starts from a valid parent. It installs its own candidate before voting and can subsequently only move up. A larger candidate's origin could therefore never have ACKed a smaller sibling. A certificate containing every member excludes every larger sibling. Each ACK also implies its sender installed at least that timestamp, so at certification every replica already stores the winner. No replica can subsequently originate another sibling from the invalidated parent. This argument needs the origin of every current-view proposal in the voter set. Reusing ACKs after removing a member breaks the argument.

The first certificate linearizes a previously unseen command. The sequential history may include an incomplete invocation if its effect becomes visible. A leased Valid read linearizes at the serialized local observation. A later result send can be delayed. Prove the result came from the sequential object between invocation and response, including failed CAS and real-time precedence across clients. Agreement between Valid replicas alone does not establish this.

### O3 correctness and cost

The certificate argument is independent of the collector. The O3 proof checks that every counted vote is an ACK actually issued by the named incarnation for that key, tag and view, or the implicit vote on an INV sent by an accepting holder. The collector must also hold the exact payload. A fresh self-vote follows installation. Enforce these conditions at the receiver. This removes the historical global-conflict precondition and the unreachable requirement for a coordinator to receive its own network ACK. Followers multicast directly, in parallel with the ACK to the coordinator. The tradeoff is quadratic ACK traffic per key update. Under healthy delivery a blocked follower can resume after INV plus the peer ACKs, saving the coordinator-to-follower VAL hop. Under packet loss it may complete by matching VAL or by replay.

## Tube membership and recovery

Use tube.NewRMember in the Hermes tablespace. One event loop consumes snapshots and renewals after Ready. CzarDet and PeerNames together define the voter set, keyed by Tube peer incarnation. A network address is routing metadata. A replica starts closed to reads. Both the installed data view and an unexpired operating grant for that replica and exact (CzarLeaseEpoch, WithinCzarVersion) must match before service. Carry both numbers by value from the granting PingReply or czar lease renewal. Subtract the configured clock uncertainty from lease deadlines. A buffered renewal can cross an upcall, an expiry or a restart. Queue future grants by view and ignore obsolete ones. Each protocol transition checks its gate in the serialized handler. A restarted process must reacquire membership and data.

Use a Tube CAS record per tablespace for **view activation only**. It stores the last activated data view and the complete bootstrap checkpoint in one value. The czar membership snapshot is the sole source of the new roster. A membership event stops old-view service at that replica and starts handoff. It cannot by itself promote a shadow. Handoff proceeds in the following order.

- Fence further service under the source view. The implementation waits for all grants issued in the obsolete view to expire using the CzarLeaseUntilTm sampled once in the first newer roster plus clock uncertainty. Within a czar epoch old-view grants precede that snapshot and are capped by its issuer lease. Across czars Tube fences the earlier issuer. Never slide the sampled barrier forward on renewals. A name being absent in one upcall is insufficient evidence of expiry.
- Obtain a sealed snapshot from a member of the last activated view. An incarnation in the source roster that has advanced past the source without ever installing it can attest to that fact. Every source-view commit needed its ACK, so the stored activation checkpoint still contains all published effects in that case. Fail closed if every authoritative copy has been lost. A clean first boot atomically publishes a private initialized Tube table with RenameTable, which rejects an existing destination. Nil-old-value Tube CAS is an unconditional write and cannot implement genesis. A missing local key on restart cannot authorize genesis.
- Choose **one** donor and preserve its accepted value and latest reply for each key. Every externally observable update was installed everywhere before publication. A donor can also hold a tentative successor. Promote that successor at handoff only after excluding all older reads. Its client invocation was pending. Alternative speculative siblings disappear. Resolve exactly once using the transferred receipts.
- Publish the checkpoint and roster by CAS against the source activation record. Concurrent handoff workers can propose different donors. Only the successful CAS selects the successor. The manifest write makes the checkpoint and its roster durable together. All recipients install the same winning checkpoint, clear certificates, timers and packet state, and begin the new view Valid. Bootstrap precedes accepting traffic. Old-view packets can physically remain in flight.
- Handle skipped membership upcalls, handoff worker failure and intervening activations by rereading the activation record. A newly named member that never installed the activation installs the complete activation checkpoint before serving. Pending updates then reach it by normal INV and replay. In particular, restarting with a stale checkpoint under the same incarnation would violate safety. Require a fresh incarnation on restart. A first-time installer is covered by all-member invalidation before any later update can commit.

OperatingLeaseRenewCh now delivers OperatingLeaseRenewal with a value copy of the existing RMVersionTuple and the member deadline. The follower may publish it before adopting the corresponding PingReply. Match the events with VersionEqual. Each Hermes replica registers an rpc25519 peer service on its RMember’s Tube server. The service name includes the Tube incarnation. The roster and activation checkpoint carry the listening address from `PeerDetail.URL`. The czar uses `PeerDetail.Addr` for the member’s outbound ping connection. A new member can use the checkpoint to reach a sealed donor after a roster change.

## Proof and implementation gates

1. Mechanize the certificate lemma from local transitions in Lean for arbitrary finite membership and timestamp order. Extend it through repeated heights, replay, the activation boundary and the client history. Keep abstract histories out of protocol guards. State every fairness and survival hypothesis.
2. Model independent local views, shadow admission, old packets, crash, dropped/retried messages, staggered grants, seals and competing activators in TLA+. Check safety across churn without fairness. Check eventual completion from invocation after membership and links stabilize, including a stalled reader, the original coordinator disappearing and response loss. A finite workload must drain. Examine starvation under sustained competing RMWs separately from finite-workload progress. Unrestricted partition liveness is impossible with local reads and all-member replication.
3. Run Lean with warnings as errors. Audit theorem axioms and the refinement from wire-level guards. Run exhaustive TLC with temporal checks and record bounds and graph sizes. Include deliberately broken controls for stale certificates and missing retransmission. A passing round lemma or fixed-view instance is an intermediate result. The fresh Go implementation starts after the design gates pass.
4. Implement a serialized, per-replica Go state machine with an injected clock and explicit outbound messages. Use it in both the network service and deterministic simulator. Route membership through the actual RMember adapter, including the czar itself. Keep the package and tests inside tube/hermes.

## Test plan

Unit tests cover timestamp ordering and exhaustion, equal INV while Valid and Invalid, stale INV for every update kind, ACK identity and duplicate suppression, early and late VAL, restart, failed CAS, deduplication after response loss, queue draining, packet epoch mismatch, lease expiry at equality, grant/upcall reordering, same-name new incarnation, transfer of pending receipts, competing checkpoint selection and resuming interrupted installation. Test both successful and failed storage/transport operations. Exercise actual Tube/czar membership, renewals, join, removal and leader change in a synctest integration test.

Use the scenario seed discipline of ../fuzz102_test.go and the client invocation/return oracle of ../fuzz_test.go. Schedule the real Hermes Go handlers with virtual time. Generate local reads, puts, successful and failed CAS, duplicate client requests and conflicting RMWs at different nodes. Delay, lose, duplicate and reorder each message kind. Partition one direction, stop a coordinator before and after each phase, change the czar, remove a stale lease holder, restart and add a shadow with outstanding old packets. After each fault suffix heal the network, stabilize membership, retry unresolved IDs and require every admitted client to finish within a deterministic drain budget. Check the complete external history with an independent sequential specification. Preserve seeds, operations and the event schedule on failure. Include short fixed seeds in ordinary go test and longer five-replica, five-client, thousand-step campaigns which can be replayed individually.

## What the checks establish

| Artifact | Claim and boundary |
| --- | --- |
| `proof/Replica.lean` | The first full certificate pins one payload at all members. Stale packets stutter or preserve the sequential history. The donor at handoff contains the published prefix and at most one extra pending command per key. |
| `proof/History.lean` | `linearizable` constructs a legal atomic execution with the same invocation/response sequence for every finite modeled trace, including repeated activations with growing or shrinking memberships. The register permits a deterministic transformation, CAS success and failure, deduplicated updates, and local reads. `network_linearizable` also permits the reply to be buffered across later invocations and view changes before it reaches the client. |
| `proof/O3.lean` | Self-votes follow installation. Direct and early broadcast ACKs preserve evidence. `publish_refines` maps follower publication into the same client-history simulation. Old envelopes survive activation while collected votes reset. |
| `proof/Progress.lean`, `proof/Admission.lean` | A persistent invalidation reaches voters under fair loss. Repeated ACK deliveries and local timer ticks produce a readable tip. `rmw_live` establishes a cached reply and a successful transport opportunity for a pending update. `eventually_replied` applies to a read by taking its eligibility predicate to be true. |
| `proof/Hermes.tla` | Two updates and a read compete. The monitor checks the observed result and the sequential prefix. Separate actions model issuer grants, local installation, crash, loss of replies, sealed donor offers and activation. One configuration replaces an incarnation. The second reuses the same voter identities across the view change. |
| `proof/Packets.tla`, `proof/Grant.tla`, `proof/Fanout.tla` | These models isolate packet retransmission, delayed lease delivery, and O3 respectively. The O3 model has three members, two competing origins and a follower with its own inbox. It requires that follower to finish without coordinator publication or VAL. |

Lean treats Tube's single-winner activation CAS and reliable membership as dependencies. Its migration step represents a completed fence and checkpoint selection. The Go adapter refines these steps by waiting out the sampled grant bound, reading a sealed donor and using versioned Tube CAS. The clock proof assumes bounded skew and that an old grant ends by the sampled issuer deadline. Serving and snapshot capture use the replica lock. A handler can send a delayed immutable reply after releasing the lock.

The progress theorem uses unbounded per-operation receipts in its reference model. The Go implementation keeps one receipt per key and permits an uncertain client outcome once that receipt is superseded. The existing Lean and TLA+ checks cover the modeled certificate, replay and view-fencing rules. In `proof/History.lean`, `compact_successor` proves that applying an update to the materialized head gives the same value and latest reply as folding the specification log. Given a unique certified winner per revision, `only_current_base_can_win` proves that rebasing after a definitive conflict cannot apply the same invocation at two revisions. Go tests exercise the disk migration and circuit implementation. Large checkpoints must still fit Tube's value and transport limits.

## Historical regressions

| Source | Executable check |
| --- | --- |
| [CORRECTIONS.md](../CORRECTIONS.md) | `TestEarlyVotesDoNotValidateMissingPayload` changes an equal INV payload and checks that the installed value survives. `TestDelayedVALAndStaleInv` checks the newer-INV response and rejection of stale validation. |
| [critique.md](../critique.md) | `TestO3ContendingReadBeforeCoordinatorCommit` and `TestO3QueuedWriterStartsOnLastPeerACK` exercise reachable O3 decisions during conflicts. The stale-certificate mutation in `proof/check.sh` keeps the voter identities and reuses a round in a new view. TLC must find the bad history. |
| [critique2.md](../critique2.md) | `TestCoordinatorCrashCuts` loses the origin at six points. `TestEarlyValidationReplay` discards VAL and ACK traffic while the origin stays alive. `TestTubeMembershipAndActivation` runs the real membership, checkpoint, lease and retry paths through a partition, competing increments and failover. |

## Running Hermes

Hermes stores a record with `Key string`, `Value []byte`, `Hlc tube.HLC`, and `Vtyp uint64`. The request key selects the register and fills an omitted record key. A nil record denotes absence. A non-nil record with zero bytes is present. Put and successful CAS store the supplied bytes and user-defined type. Fetch-add retains the existing counter's type or takes the operand's type when creating a counter.

CAS compares both `Expect.Vtyp` and `Expect.Value` at the key selected by `Request.Key`. For example, `Expect: &Value{Vtyp: 7}` matches a present record with type 7 and zero bytes. Type 0 is an exact type too. A nil `Expect` matches only an absent key. CAS ignores `Expect.Hlc`, so an intervening write of the same type and bytes still matches.

`svc.CAShlc(ctx, key, id, expected, replacement)` additionally requires an exact HLC match, including zero. Pass the record returned by a read as `expected` to detect an intervening write of identical bytes and type. A nil expectation still matches only absence. The result contains the observed prior record in `Before` and the comparison outcome in `Swapped`. The same operation is available through `Service.Do` with `Kind: hermes.CAShlc`.

The origin assigns a fresh HLC to each successful update, advancing past the replacement's timestamp and versions it has learned. The chosen version travels with the resulting value in INV and in checkpoints. Reads return the stored version. Each update has a unique operation ID per key. After a timeout or `ErrOutcomeUnknown`, starting a new call with that ID can apply the update again if a later write replaced its receipt. The Hermes proposal tag orders concurrent candidates.

Live peers in one Hermes data view must use the same wire format and CAS semantics.

### Persistent storage

Each Hermes replica opens its own YogaDB directory. To choose it explicitly, set `HERMES_DATA_DIR` to the full database directory, for example `/srv/hermes/member-a`. Keep that path across restarts and give each concurrently running replica its own directory. Hermes takes an exclusive lock and checks for overlap with the local Tube Raft database before opening any files there.

By default, Hermes creates `hermes-<tablespace SHA-256>.yogadb` under the configured `TubeConfig.DataDir`. Tube opens its own `tube.yogadb` alongside it. When `DataDir` is empty, Hermes uses the Tube server data root and cluster ID as its parent, so the command's randomly generated member name can change across restarts. The default in that case accommodates one local replica per cluster and tablespace. Tube's `NoDisk` test configuration gives each Hermes replica a private in-memory YogaDB.

YogaDB keeps one native value row and one metadata row per updated key. The metadata carries the Hermes HLC, per-key revision and latest reply, including the prior value needed by CAS and fetch-add. Each acceptance overwrites those rows atomically before sending INV or ACK. A deletion removes the value row and retains the latest metadata. INV, checkpoints and retained in-memory state have constant size per key for fixed-size values, regardless of update count. YogaDB auto-vacuum reclaims obsolete physical records.

Hermes reads one disk layout, one checkpoint format and one circuit format. The readers for the earlier command-log layouts were removed on 1 December 2026. A database, activation record or peer from before that is rejected, so start such a tablespace afresh.

`ConfigHermes.RAM_only` runs a replica with no YogaDB store at all. An acceptance is then acknowledged without being written anywhere, and a process that stops takes its copy with it. Durability rests on replication alone, as in the published Hermes evaluation: every member holds an update in memory before any client is told it succeeded, and a view change takes its checkpoint from a surviving member's memory. Data is lost if every member of a view stops before the next view is activated, and the tablespace then stays closed: a new member cannot tell lost copies from unreachable ones, so it waits for a donor that will never answer. Recover by deleting the `hermes-view-<SHA-256 of the tablespace>` table in Tube or by using a new tablespace. The mode exists to compare throughput with memory-only systems (`BenchmarkTransactionsRAM`); the `hermes` and `tube` commands select it with `HERMES_RAM_ONLY=1`. `RAM_only` is a different thing from Tube's `NoDisk`, under which Hermes still runs YogaDB, on an in-memory filesystem.

On restart, the fresh RMember can use its predecessor's exclusively owned database as a sealed donor after the lease barrier. Tube selects the next checkpoint and roster before the replica serves reads or writes. Recovery relies on the original up-to-date replica directories and Tube's activation record.

From `tube/hermes`, run long fault campaigns with the ordinary Go test harness. This example gives each of five clients 1,000 operations in each scenario.

```sh
SCEN0=101 SCEN_BATCH=4 HERMES_SIMNET_STEPS=5000 \
  go test -tags synctest -run '^TestSimnetFaultSchedules$' -count=1 -v -timeout=2h .
```

`SCEN0` selects the first seed, `SCEN_BATCH` counts consecutive scenarios, and `HERMES_SIMNET_STEPS` sets the total client operations per scenario. To replay one scenario, keep its operation count, set `SCEN0` to its seed and use `SCEN_BATCH=1`. The seed fixes the client commands and the fault schedule. Goroutine interleavings can vary between runs.

For the proof checks, set `TLA2TOOLS_JAR` and run `./proof/check.sh`. Run `go test -tags synctest -race .` for the regression suite. The optional Go fuzz target `FuzzSimnetFaultSchedule` uses 25 client operations for short smoke runs.

Start one `tube.NewRMember(tablespace, cfg)` per replica, call `hermes.Attach(ctx, member, hermes.ConfigHermes{Retry: retryInterval})`, then run `Service.Run`. Submit requests with `Service.Do`. Each restart needs a fresh RMember. An uncontended read returns locally. Invalidations, direct O3 acknowledgments and validations are one-way Greenpack fragments on reusable rpc25519 circuits. Forwarded requests and donor snapshots correlate replies on the requesting circuit.

`Service.Run` owns the membership upcalls. Client calls, incoming circuit readers and the retry timer can run concurrently. They take `Replica.mu` to apply one local transition at a time. The rpc25519 transport also has a send loop for each connection. When two callers discover the same missing route, a per-destination channel lets one dial and publish it. The waiting caller rechecks the route. A send on an established circuit bypasses this gate.

The custom harness seeds rpc25519 before cluster creation and starts five Hermes replicas, five clients and five Tube voters inside Go synctest. The clients submit reads, puts, CAS operations and increments. Simnet drops sends, stalls reads, isolates a Tube voter, and releases backlogs on two Hermes hosts in staggered order. The harness replaces one member and retries timed-out calls and intentionally discarded update replies with their original base revisions and IDs. The history checker allows an uncertain call to have taken effect zero or one time. Each batch must drain within 60 virtual seconds. After recovery, clients issue a final read for every key through every replica. Porcupine checks the client history including those reads. Failures report the seed, schedule and operations.

`TestTubeMembershipAndActivation` blocks the coordinator’s input in Simnet and checks that a follower sees the new value while the origin still holds an invalid copy. It also covers czar loss and Raft leader failover. The untagged `TestFaultSchedules` and `FuzzFaultSchedule` drive the replica handlers in memory. They exercise individual duplicated, dropped and reordered packets, including stale grants and old-view ACKs.

## Verification record · 30 November 2026

Lean 4.34.1 accepted all five modules with warnings treated as errors. The axiom audit for the history, O3, fencing and progress theorems reported only standard Lean axioms (`propext`, `Quot.sound` and, for the temporal proofs, `Classical.choice`).

TLC 2026.09.29.022038 completed exhaustive breadth-first and temporal checks for each of the following finite configurations.

| Configuration | Distinct states | Search depth |
| --- | ---: | ---: |
| Hermes, old roster {1,2}, new roster {2,3}, crash and client-reply loss | 573,424 | 32 |
| Hermes, retained roster {1,2} across a new view | 262,808 | 31 |
| Packets, two peers and fair-loss retransmission | 1,286 | 20 |
| Grant, independently delayed membership and grant events | 157,412 | 24 |
| Fanout, two contending origins and one O3 follower | 51 | 8 |

Four deliberately broken runs produced counterexamples. Accepting an untagged grant violated fencing, disabling retransmission violated liveness, and both self-only certification and cross-view ACK reuse violated the client-history invariant.

The original 4,096 seeded schedules and 4,892 Go fuzz cases exercised the in-memory replica scheduler. Only the membership side of the original integration test used Simnet. Those figures count in-memory runs.

With the circuit transport, the custom Simnet harness passed seeds 1–100 at 25 client operations each, seeds 0–31 at 1,000 each, and seeds 101–104 at 5,000 each. Porcupine accepted the histories for all 54,500 workload operations and the 5,440 final reads across replicas. The race-enabled Hermes suite passed, and the circuit integration test passed 20 repetitions. The supplemental Go fuzz smoke run passed 150 cases.

Simnet exposed two startup and recovery defects. A joining RMember could enter follower mode before it discovered that the czar lease had expired. It now accepts the roster before entering that state. Concurrent circuit setup also exposed a network-held dial mutex that could stall virtual time. rpc25519 serializes dials to a missing destination with a cancellable channel. The existing-route path bypasses it.
