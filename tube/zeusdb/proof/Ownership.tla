----------------------------- MODULE Ownership ------------------------------
EXTENDS Naturals
CONSTANT EarlyGrant, Rounds
N == {0,1}
\* For ticket g the driver sends three numbered messages: freeze,
\* install and release. The network retains sent packets indefinitely.
\* A receiver can only consume the next generation and phase.
VARIABLES sent, applied, issued, accepted, pending, consumed
vars == <<sent,applied,issued,accepted,pending,consumed>>
Owner(p) == ((p+1) \div 3) % 2
CanIssue(n) == /\ applied[n]%3 # 1 /\ Owner(applied[n])=n
               /\ (applied[n]%3=0 \/ consumed < (applied[n]+1) \div 3)
Init == /\ sent=0 /\ applied=[n \in N |-> 0] /\ issued=0
        /\ accepted=[n \in N |-> 0] /\ pending={} /\ consumed=0
Send == /\ sent<3*Rounds
        /\ CASE sent%3=0 -> \A n \in N : applied[n]=sent
                [] sent%3=1 -> EarlyGrant \/ (pending={} /\ \A n \in N : applied[n]=sent)
                [] OTHER -> (consumed=(sent+1) \div 3 /\ \A n \in N : applied[n]=sent)
        /\ sent'=sent+1 /\ UNCHANGED <<applied,issued,accepted,pending,consumed>>
Deliver(n) == \E pkt \in 1..sent :
       /\ pkt=applied[n]+1 /\ applied'=[applied EXCEPT ![n]=pkt]
       /\ UNCHANGED <<sent,issued,accepted,pending,consumed>>
StartTx(n) == /\ CanIssue(n) /\ pending={} /\ issued<3
              /\ issued'=issued+1 /\ accepted'=[accepted EXCEPT ![n]=issued+1]
              /\ pending'=N \ {n} /\ UNCHANGED <<sent,applied,consumed>>
InstallData(n) == /\ n \in pending /\ accepted'=[accepted EXCEPT ![n]=issued]
                  /\ pending'=pending \ {n} /\ UNCHANGED <<sent,applied,issued,consumed>>
UseTurn == /\ sent%3=2 /\ consumed<(sent+1) \div 3 /\ applied[Owner(sent)]=sent
           /\ consumed'=(sent+1) \div 3 /\ UNCHANGED <<sent,applied,issued,accepted,pending>>
Next == Send \/ UseTurn \/ \E n \in N : Deliver(n) \/ StartTx(n) \/ InstallData(n)
Spec == Init /\ [][Next]_vars /\ WF_vars(Send) /\ WF_vars(UseTurn)
        /\ \A n \in N : WF_vars(Deliver(n)) /\ WF_vars(InstallData(n))
Exclusive == ~(CanIssue(0) /\ CanIssue(1))
OwnerCurrent == \A n \in N : CanIssue(n) => accepted[n]=issued
GrantsComplete == <>(\A n \in N : applied[n]=3*Rounds)
=============================================================================
