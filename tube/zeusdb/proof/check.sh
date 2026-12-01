#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${TLA2TOOLS_JAR:?Set TLA2TOOLS_JAR to the absolute path to tla2tools.jar}"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp *.tla *.cfg "$work"
export LEAN_PATH="$work"
for module in Transactions Liveness; do
  lean -DwarningAsError=true -o "$work/$module.olean" "$module.lean"
done
cat >"$work/Audit.lean" <<'LEAN'
import Transactions
import Liveness
#print axioms Zeus.strict_serial
#print axioms Zeus.recovered_transactions
#print axioms Zeus.recoverable_slot
#print axioms Zeus.real_time
#print axioms Zeus.Progress.recovery
#print axioms Zeus.Progress.reliable_commit
#print axioms Zeus.Progress.fifo_live
LEAN
lean -DwarningAsError=true "$work/Audit.lean" | tee "$work/axioms"
if grep -q sorryAx "$work/axioms"; then exit 1; fi
ZEUSDB_PIPE_TRACE="$work/pipeline.ndjson" go test -count=1 -run '^TestPipelineTrace$' ..
cd "$work"
tlc() {
  timeout 15m java -Xmx2g -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 3 \
    -metadir "$work/states-$1" -config "$1.cfg" "$2.tla"
}
tlc Ownership Ownership
tlc Data Data
tlc Trace Trace
tlc Progress Progress
tlc Pipeline Progress
tlc Recovery Recovery
tlc Partition Partition
mutant() {
  if tlc "$1" "$2" >"$1.log" 2>&1; then
    echo "TLC accepted mutant $1" >&2
    exit 1
  fi
  grep -E "^Error: $3" "$1.log"
}
sed 's/EarlyPublish = FALSE/EarlyPublish = TRUE/; s/^INVARIANTS .*/INVARIANT Snapshot/' Data.cfg > Early.cfg
sed 's/ObsoleteVal = FALSE/ObsoleteVal = TRUE/; s/^INVARIANTS .*/INVARIANT Snapshot/' Data.cfg > Obsolete.cfg
sed 's/LateFreezeBlocksData = FALSE/LateFreezeBlocksData = TRUE/' Progress.cfg > Drain.cfg
echo 'CHECK_DEADLOCK FALSE' >> Drain.cfg
sed 's/RequireExcluded = FALSE/RequireExcluded = TRUE/' Partition.cfg > OldRoster.cfg
sed 's/DiscardWitness = FALSE/DiscardWitness = TRUE/' Partition.cfg > DropPending.cfg
sed 's/EarlyGrant = FALSE/EarlyGrant = TRUE/' Ownership.cfg > DualOwners.cfg
sed 's/TrustStale = FALSE/TrustStale = TRUE/' Recovery.cfg > Stale.cfg
sed 's/DropReport = FALSE/DropReport = TRUE/' Recovery.cfg > Unreported.cfg
sed 's/NoBarrier = FALSE/NoBarrier = TRUE/' Recovery.cfg > Unbarred.cfg
mutant DualOwners Ownership 'Invariant (Exclusive|OwnerCurrent) is violated'
mutant Stale Recovery 'Invariant AckedSurvive is violated'
mutant Unreported Recovery 'Invariant Agreement is violated'
mutant Unbarred Recovery 'Invariant ReadsSurvive is violated'
mutant OldRoster Partition 'Temporal propert(y|ies).*violated'
mutant DropPending Partition 'Invariant AppliedSurvives is violated'
mutant Early Data 'Invariant Snapshot is violated'
mutant Obsolete Data 'Invariant Snapshot is violated'
mutant Drain Progress 'Temporal propert(y|ies).*violated'


# A trace with a prematurely readable follower must fail the concrete replay.
python3 - <<'PYTRACE'
import json
from pathlib import Path
path = Path("pipeline.ndjson")
rows = [json.loads(line) for line in path.read_text().splitlines()]
row = next(row for row in rows if row["Event"] == "inv-val")
assert row["Replicas"][1]["Ready"] == [True, False]
row["Replicas"][1]["Ready"][1] = True
path.write_text("".join(json.dumps(row) + "\n" for row in rows))
PYTRACE
cp Trace.cfg BrokenTrace.cfg
mutant BrokenTrace Trace 'Temporal property TraceMatched was violated'
