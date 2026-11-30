---------------------------- MODULE Packets ----------------------------
EXTENDS Naturals
CONSTANT Nodes
Kinds == {"INV","ACK","VAL"}
Msg(a,b,k) == <<a,b,k>>
Messages == {Msg(a,b,k) : a \in Nodes, b \in Nodes, k \in Kinds}
VARIABLES tip, valid, votes, net, called, replied, stable
vars == <<tip, valid, votes, net, called, replied, stable>>
Init == /\ tip={} /\ valid=Nodes /\ votes=[n \in Nodes |-> {}] /\ net={}
        /\ called=FALSE /\ replied=FALSE /\ stable=FALSE
Start == /\ ~called /\ called'=TRUE /\ tip'={1} /\ valid'=Nodes \ {1}
         /\ votes'=[votes EXCEPT ![1]={1}]
         /\ UNCHANGED <<net,replied,stable>>
\* A stable fair-loss suffix can begin at any point, with entirely empty
\* links. Before stabilization even a healthy writer can lose every VAL.
Heal == /\ ~stable /\ stable'=TRUE
        /\ UNCHANGED <<tip,valid,votes,net,called,replied>>
Send(a,b) == /\ a \in tip /\ a/=b
             /\ net'=net \cup {Msg(a,b,IF a \in valid THEN "VAL" ELSE "INV")}
             /\ UNCHANGED <<tip,valid,votes,called,replied,stable>>
Drop(m) == /\ m \in net /\ net'=net \ {m}
           /\ UNCHANGED <<tip,valid,votes,called,replied,stable>>
Receive(m) ==
    /\ m \in net
    /\ LET a==m[1] b==m[2] k==m[3] IN
       /\ tip'=IF k="INV" THEN tip \cup {b} ELSE tip
       /\ valid'=CASE k="INV" /\ b \notin tip -> valid \ {b}
                     [] k="VAL" /\ b \in tip -> valid \cup {b}
                     [] OTHER -> valid
       /\ votes'=CASE k="ACK" /\ b \in tip -> [votes EXCEPT ![b]=@ \cup {a}]
                     [] k="INV" -> [votes EXCEPT ![b]=@ \cup {b}]
                     [] OTHER -> votes
       /\ net'=(net \ {m}) \cup (IF k="INV" THEN {Msg(b,a,"ACK")} ELSE {})
    /\ UNCHANGED <<called,replied,stable>>
Finish(n) == /\ n \in tip \ valid /\ votes[n]=Nodes
             /\ valid'=valid \cup {n}
             /\ UNCHANGED <<tip,votes,net,called,replied,stable>>
\* A local read queued at follower 2 must finish after learning the result.
Reply == /\ 2 \in valid \cap tip /\ replied'=TRUE
         /\ UNCHANGED <<tip,valid,votes,net,called,stable>>
Next == Start \/ Heal \/ Reply \/ (\E n \in Nodes : Finish(n))
        \/ (\E a,b \in Nodes : Send(a,b)) \/ (\E m \in net : Drop(m) \/ Receive(m))
Fair == /\ WF_vars(Heal)
        /\ \A a,b \in Nodes : WF_vars(Send(a,b))
        /\ \A m \in Messages : SF_vars(stable /\ Receive(m))
        /\ \A n \in Nodes : WF_vars(Finish(n))
        /\ WF_vars(Reply)
Spec == Init /\ [][Next]_vars /\ Fair
Safety == valid \cap tip /= {} => tip=Nodes
Live == called ~> replied
=============================================================================
