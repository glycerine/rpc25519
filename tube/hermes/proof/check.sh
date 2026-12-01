#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${TLA2TOOLS_JAR:?set TLA2TOOLS_JAR to the absolute path of tla2tools.jar}"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export LEAN_PATH="$scratch"
for unit in Replica History Progress Admission O3; do
    lean -DwarningAsError=true -o "$scratch/$unit.olean" "$unit.lean"
done
cat > "$scratch/Audit.lean" <<'LEAN'
import Admission
import O3
#print axioms Hermes.O3.publish_refines
#print axioms Hermes.Admission.rmw_live
#print axioms Hermes.Client.compact_successor
#print axioms Hermes.Client.only_current_base_can_win
#print axioms Hermes.Client.linearizable
#print axioms Hermes.Client.network_linearizable
#print axioms Hermes.Admission.eventually_applied
#print axioms Hermes.Admission.read_opportunity
#print axioms Hermes.fenced
LEAN
lean -DwarningAsError=true "$scratch/Audit.lean" | tee "$scratch/axioms"
if grep -q sorryAx "$scratch/axioms"; then exit 1; fi
for spec in Hermes Packets Grant Fanout; do
    timeout 30m java -Xmx3g -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC \
        -workers 4 -metadir "$scratch/$spec-states" "$spec.tla"
done
timeout 30m java -Xmx3g -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC \
    -workers 4 -metadir "$scratch/retained-states" -config Retained.cfg Hermes.tla
# These changes must be detected. Run in scratch so TLC's diagnostic
# modules and traces cannot overwrite the design being verified.
cp {Grant,Hermes,Packets}.{cfg,tla} Retained.cfg "$scratch/"
cd "$scratch"
python3 - <<'PYTHON'
from pathlib import Path
def mutate(name, old, new):
    file = Path(name + ".tla")
    source = file.read_text()
    assert source.count(old) == 1
    file.write_text(source.replace(old, new))
mutate("Grant", "g[1]=localView", "TRUE")
mutate("Packets", r"a \in tip /", "FALSE /")
mutate("Hermes", r"j \in Roster(tip[n].view) :", r"j \in {n} :")
PYTHON
for spec in Grant Packets Hermes; do
    if timeout 30m java -Xmx2g -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC \
        -workers 2 -metadir "$scratch/$spec-broken" "$spec.tla" > "$spec.log" 2>&1; then
        echo "TLC accepted broken $spec" >&2
        exit 1
    fi
    grep -E 'Error: (Invariant .* is violated|Temporal propert(y .* was|ies were) violated)' "$spec.log"
done
# Reuse a timestamp after a view change while keeping the same voters.
# Ignoring the epoch can silently combine an old ACK with a fresh self vote.
python3 - <<'PYTHON'
from pathlib import Path
p=Path("Hermes.tla")
s=p.read_text().replace(r"j \in {n} :", r"j \in Roster(tip[n].view) :")
old=r"Voted(a,n,t) == <<n,t>> \in a"
assert old in s
p.write_text(s.replace(old,r"Voted(a,n,t) == \E m \in a : m[1]=n /\ m[2].round=t.round /\ m[2].origin=t.origin"))
PYTHON
if timeout 30m java -Xmx2g -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 \
    -metadir "$scratch/old-acks" -config Retained.cfg Hermes.tla > stale.log 2>&1; then
    echo "TLC accepted an old-view certificate" >&2
    exit 1
fi
# Either invariant catches it; ValidAgree is the first to notice.
grep -E 'Error: Invariant (Linear|ValidAgree) is violated' stale.log
