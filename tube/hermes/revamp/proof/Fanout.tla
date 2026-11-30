----------------------------- MODULE Fanout -----------------------------
EXTENDS Naturals
\* A contending RMW at node 2 overlaps the RMW at node 1. Observe node 3,
\* which may finish with the coordinator and VAL both silent. Tag order is
\* the origin rank at this height. ACK delivery can precede INV delivery.
N == {1,2,3}
Tags == {1,2}
VARIABLES tip, proposed, issued, inbox, winner, sealed
vars == <<tip,proposed,issued,inbox,winner,sealed>>
Init == /\ tip=[n \in N |-> 0] /\ proposed={} /\ issued={} /\ inbox={}
        /\ winner=0 /\ sealed=FALSE
Start(n) == /\ tip[n]=0 /\ n \in Tags
            /\ proposed'=proposed \cup {n} /\ tip'=[tip EXCEPT ![n]=n]
            /\ issued'=issued \cup {<<n,n>>}
            /\ UNCHANGED <<inbox,winner,sealed>>
Inv(n,p) == /\ p \in proposed /\ p>=tip[n]
            /\ tip'=[tip EXCEPT ![n]=p] /\ issued'=issued \cup {<<n,p>>}
            /\ inbox'=IF n=3 THEN inbox \cup {<<p,p>>,<<3,p>>} ELSE inbox
            /\ UNCHANGED <<proposed,winner,sealed>>
Ack(v) == /\ v \in issued /\ inbox'=inbox \cup {v}
          /\ UNCHANGED <<tip,proposed,issued,winner,sealed>>
Publish == /\ tip[3]>0 /\ \A n \in N : <<n,tip[3]>> \in inbox
           /\ winner'=tip[3] /\ sealed'=TRUE
           /\ UNCHANGED <<tip,proposed,issued,inbox>>
Next == (\E n \in Tags : Start(n)) \/ (\E n \in N,p \in Tags : Inv(n,p))
        \/ (\E v \in issued : Ack(v)) \/ Publish
Fair == /\ \A n \in N,p \in Tags : WF_vars(Inv(n,p))
        /\ \A n \in N,p \in Tags : WF_vars(Ack(<<n,p>>))
        /\ WF_vars(Publish)
Spec == Init /\ [][Next]_vars /\ Fair
Exact == sealed => \A n \in N : tip[n]=winner
NoVALNeeded == (proposed/={}) ~> sealed
=============================================================================
