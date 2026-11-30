------------------------------- MODULE Trace ---------------------------------
EXTENDS Data, Json
VARIABLES l, micro
all == <<vars,l,micro>>
TraceLog == ndJsonDeserialize("pipeline.ndjson")
After(t) == /\ pub'[0]=t.Replies
              /\ \A r \in N : LET m == t.Replicas[r+1] IN
                 /\ m.Accepted=seen'[r][0] /\ m.Validated=val'[r][0]
                 /\ \A k \in 1..2 : m.Values[k]=local'[r][k] /\ m.Ready[k]=validBit'[r][k]
TraceInit == Init /\ l=1 /\ micro=0
\* The origin folds publication and self-VAL into a single transition.
\* A follower can install an INV and learn a prior VAL in the same exchange.
Microstep(e) == CASE e="init" \/ e="duplicate" -> UNCHANGED vars
                  [] e="issue-both" -> Issue(0,0)
                  [] e="issue-y" -> Issue(0,1)
                  [] e="inv" -> Inv(1,0)
                  [] e="ack" -> IF micro=0 THEN Publish(0) ELSE Validate(0,0)
                  [] e="inv-val" -> IF micro=0 THEN Inv(1,0) ELSE Validate(1,0)
                  [] e="val" -> Validate(1,0)
Step == /\ l<=Len(TraceLog)
        /\ LET t == TraceLog[l] IN
          /\ Microstep(t.Event)
          /\ IF micro=0 /\ t.Event \in {"ack","inv-val"}
                THEN /\ micro'=1 /\ l'=l
                ELSE /\ After(t) /\ micro'=0 /\ l'=l+1
TraceSpec == TraceInit /\ [][Step]_all /\ WF_all(Step)
TraceMatched == <>(l=Len(TraceLog)+1)
=============================================================================
