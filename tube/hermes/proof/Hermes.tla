------------------------------- MODULE Hermes -------------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Change, Requests, New
Old == {1,2}
Nodes == Old \cup New
Voted(a,n,t) == <<n,t>> \in a
Roster(v) == IF v = 0 THEN Old ELSE New
VARIABLES epoch, moving, stopped, installed, checkpoint,
          grant, tip, valid, inv, ack, val, status, history, ok, crashed, offers, replies
vars == <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,
          inv,ack,val,status,history,ok,crashed,offers,replies>>
Base(e,l) == [view |-> e, round |-> 0, origin |-> 0, log |-> l]
Genesis == Base(0,<<>>)
Open(n) == ~(crashed /\ n=1) /\ n \in installed /\ n \notin stopped /\ grant[n] = tip[n].view
Before(a,b) == a.round < b.round \/ (a.round = b.round /\ a.origin < b.origin)
Ids(l) == {l[i] : i \in DOMAIN l}
Prefix(a,b) == Len(a) <= Len(b) /\ a = SubSeq(b,1,Len(a))
\* ID 1 is fetch-and-add. ID 2 is CAS(0,7). Both return the old value.
Apply(x,v) == IF x = 1 THEN v+1 ELSE IF v = 0 THEN 7 ELSE v
RECURSIVE Value(_)
Value(l) == IF l = <<>> THEN 0 ELSE Apply(l[Len(l)],Value(SubSeq(l,1,Len(l)-1)))
Prior(l,x) == Value(SubSeq(l,1,(CHOOSE i \in DOMAIN l : l[i]=x)-1))
Init == /\ epoch = 0 /\ moving = FALSE /\ stopped = {} /\ installed = Old
        /\ checkpoint = Genesis /\ grant = [n \in Nodes |-> IF n \in Old THEN 0 ELSE 2]
        /\ tip = [n \in Nodes |-> Genesis] /\ valid = Nodes
        /\ inv = {} /\ ack = {} /\ val = {}
        /\ status = [x \in Requests \cup {3} |-> "idle"] /\ history = <<>> /\ ok=TRUE /\ crashed=FALSE /\ offers={} /\ replies={}
Call(x) == /\ status[x] = "idle" /\ status' = [status EXCEPT ![x]="called"]
           /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,history,ok,crashed,offers,replies>>
Start(n,x) ==
    /\ Open(n) /\ n \in valid /\ status[x]="called" /\ x \notin Ids(tip[n].log)
    /\ LET t == [view |-> tip[n].view, round |-> tip[n].round+1,
                  origin |-> n, log |-> Append(tip[n].log,x)] IN
       /\ tip'=[tip EXCEPT ![n]=t] /\ valid'=valid \ {n}
       /\ inv'=inv \cup {t} /\ ack'=ack \cup {<<n,t>>}
    /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,val,status,history,ok,crashed,offers,replies>>
Vote(n,t) ==
    /\ Open(n) /\ t \in inv /\ t.view = tip[n].view
    /\ t=tip[n] \/ Before(tip[n],t)
    /\ tip'=[tip EXCEPT ![n]=t] /\ valid'=IF t=tip[n] THEN valid ELSE valid \ {n}
    /\ ack'=ack \cup {<<n,t>>}
    /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,inv,val,status,history,ok,crashed,offers,replies>>
\* A replaying holder can collect copies of the exact ACKs. The model
\* collapses the deliveries into Finish; evaluation sees sent ACKs only.
Finish(n) ==
    /\ Open(n) /\ n \notin valid
    /\ \A j \in Roster(tip[n].view) : Voted(ack,j,tip[n])
    /\ valid'=valid \cup {n} /\ val'=val \cup {tip[n]}
    /\ history'=tip[n].log /\ ok'=(ok /\ Prefix(history,history'))
    /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,inv,ack,status,crashed,offers,replies>>
Val(n) == /\ Open(n) /\ tip[n] \in val /\ valid'=valid \cup {n}
          /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,inv,ack,val,status,history,ok,crashed,offers,replies>>
Respond(n,x) ==
    /\ Open(n) /\ n \in valid /\ status[x]="called"
    /\ x=3 \/ x \in Ids(tip[n].log)
    /\ ok'=(ok /\ IF x=3 THEN Value(tip[n].log)=Value(history)
                  ELSE IF x \in Ids(history) THEN Prior(tip[n].log,x)=Prior(history,x) ELSE FALSE)
    /\ replies'=replies \cup {x}
    /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,history,status,crashed,offers>>
Begin == /\ Change /\ epoch=0 /\ ~moving /\ moving'=TRUE
         /\ UNCHANGED <<epoch,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,status,history,ok,crashed,offers,replies>>
\* A seal or expiry of the last old-view grant. Its local state can
\* still be read for snapshot transfer. Individual old readers stop at
\* different times. New grants may arrive before installation.
Fence(n) == /\ moving /\ n \in Old /\ stopped'=stopped \cup {n}
            /\ UNCHANGED <<epoch,moving,installed,checkpoint,grant,tip,valid,inv,ack,val,status,history,ok,crashed,offers,replies>>
Grant(n) == /\ (moving \/ epoch=1) /\ n \in New /\ grant'=[grant EXCEPT ![n]=1]
            /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,tip,valid,inv,ack,val,status,history,ok,crashed,offers,replies>>
Crash == /\ Change /\ 1 \notin New /\ epoch=0 /\ ~crashed /\ crashed'=TRUE
         /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,status,history,ok,offers,replies>>
Offer(d) == /\ moving /\ d \in stopped /\ ~(crashed /\ d=1)
            /\ offers'=offers \cup {tip[d].log}
            /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,status,history,ok,crashed,replies>>
ReceiveReply(x) == /\ x \in replies /\ status[x]="called" /\ status'=[status EXCEPT ![x]="done"]
                   /\ replies'=replies \ {x}
                   /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,history,ok,crashed,offers>>
LoseReply(x) == /\ x \in replies /\ replies'=replies \ {x}
                /\ UNCHANGED <<epoch,moving,stopped,installed,checkpoint,grant,tip,valid,inv,ack,val,status,history,ok,crashed,offers>>
Activate(log) ==
    /\ moving /\ Old \subseteq stopped /\ log \in offers
    /\ epoch'=1 /\ moving'=FALSE /\ checkpoint'=Base(1,log)
    /\ history'=checkpoint'.log /\ ok'=(ok /\ Prefix(history,history'))
    /\ installed'={} /\ stopped'={}
    /\ UNCHANGED <<grant,tip,valid,inv,ack,val,status,crashed,offers,replies>>
Install(n) ==
    /\ epoch=1 /\ n \in New \ installed
    /\ installed'=installed \cup {n} /\ tip'=[tip EXCEPT ![n]=checkpoint]
    /\ valid'=valid \cup {n}
    /\ UNCHANGED <<epoch,moving,stopped,checkpoint,grant,inv,ack,val,status,history,ok,crashed,offers,replies>>
Clients == Requests \cup {3}
Drive(x) == \E n \in Nodes : Start(n,x)
Reply(x) == \E n \in Nodes : Respond(n,x)
Next == \/ \E x \in Clients : Call(x) \/ Reply(x) \/ ReceiveReply(x) \/ LoseReply(x)
        \/ \E n \in Nodes : Finish(n) \/ Val(n) \/ Fence(n) \/ Grant(n) \/ Install(n)
                          \/ (\E t \in inv : Vote(n,t))
        \/ \E x \in Requests : Drive(x)
        \/ Begin \/ Crash \/ (\E d \in Old : Offer(d)) \/ (\E log \in offers : Activate(log))
Fair ==
    /\ \A x \in Requests : WF_vars(Drive(x))
    /\ \A x \in Clients : WF_vars(Reply(x)) /\ SF_vars(ReceiveReply(x))
    /\ \A n \in Nodes : WF_vars(Finish(n)) /\ WF_vars(Val(n)) /\ WF_vars(Grant(n))
                         /\ WF_vars(Fence(n)) /\ WF_vars(Install(n))
                         /\ WF_vars(\E t \in inv : Vote(n,t))
    /\ WF_vars(crashed /\ Begin) /\ WF_vars(\E d \in Old : Offer(d))
    /\ WF_vars(\E log \in offers : Activate(log))
Spec == Init /\ [][Next]_vars /\ Fair
Linear == /\ ok /\ Cardinality(Ids(history))=Len(history)
          /\ \A x \in Ids(history) : status[x] /= "idle"
          /\ \A n \in Nodes : Open(n) /\ n \in valid => tip[n].log=history
\* What a view change without a manifest relies on. Members that have a key
\* validated in the same view hold it in the same state, sealed or not: a
\* write is validated only once every member has accepted it. So a member
\* differs from the donor of a view change only on what one of the two has
\* not seen validated, and those are the only states it has to be sent.
ValidAgree == \A m, n \in Nodes :
    (m \in valid /\ n \in valid /\ m \in installed \cup stopped /\ n \in installed \cup stopped
       /\ tip[m].view = tip[n].view) => tip[m].log = tip[n].log
Live == \A x \in Clients : (status[x]="called") ~> (status[x]="done")
=============================================================================
