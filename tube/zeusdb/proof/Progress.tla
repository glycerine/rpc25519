------------------------------- MODULE Progress -------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
CONSTANT Window, LateFreezeBlocksData
N == 0..1
Peer(i) == 1-i
VARIABLES stream, retired, waiting, queue, mode, frozen, granted, turned
vars == <<stream, retired, waiting, queue, mode, frozen, granted, turned>>
\* One remote peer per origin in this instance. Self-install and self-ACK
\* occur on issuance. 0=sent, 1=installed, 2=ACKed, 3=published,
\* 4=VAL applied, 5=receipt. Each stage can stutter under packet loss.
Empty == [i \in N |-> <<>>]
Init == /\ stream = Empty /\ retired = [i \in N |-> FALSE]
        /\ waiting = {} /\ queue = <<>> /\ mode = "open"
        /\ frozen = {} /\ granted = {} /\ turned = FALSE
Data == <<stream, retired>>
Ownership == <<waiting, queue, mode, frozen, granted, turned>>
Issue(i) == /\ i \notin frozen /\ Len(stream[i]) < Window
            /\ stream' = [stream EXCEPT ![i] = Append(@,0)]
            /\ UNCHANGED <<retired, Ownership>>
Advance(i,stage) ==
    LET s == stream[i] IN
    /\ stage \in 0..4
    /\ (mode # "grant" \/ stage # 0 \/ Peer(i) \in granted)
    /\ (~LateFreezeBlocksData \/ Peer(i) \notin frozen \/ stage # 0)
    /\ \E k \in 1..Len(s) :
        /\ s[k] = stage /\ (IF k=1 THEN TRUE ELSE s[k-1] > stage)
        /\ stream' = [stream EXCEPT ![i][k] = stage+1]
    /\ UNCHANGED <<retired, Ownership>>
Retire(i) == /\ Len(stream[i]) > 0 /\ Head(stream[i])=5
             /\ stream' = [stream EXCEPT ![i] = Tail(@)]
             /\ retired' = [retired EXCEPT ![i] = ~@]
             /\ UNCHANGED Ownership
Submit(i) == /\ i \notin waiting /\ waiting' = waiting \cup {i}
             /\ UNCHANGED <<Data,queue,mode,frozen,granted,turned>>
Receive(i) == /\ i \in waiting /\ \A k \in 1..Len(queue) : queue[k] # i
              /\ queue' = Append(queue,i)
              /\ UNCHANGED <<Data,waiting,mode,frozen,granted,turned>>
Start == /\ mode="open" /\ Len(queue)>0 /\ mode'="freeze"
         /\ UNCHANGED <<Data,waiting,queue,frozen,granted,turned>>
Freeze(i) == /\ mode="freeze" /\ i \notin frozen /\ frozen'=frozen \cup {i}
             /\ UNCHANGED <<Data,waiting,queue,mode,granted,turned>>
\* Each frozen origin's own finite stream must finish before its O-ACK
\* can reach the driver. Once empty while frozen, that condition persists.
Grant == /\ mode="freeze" /\ frozen=N /\ stream=Empty /\ mode'="grant"
         /\ UNCHANGED <<Data,waiting,queue,frozen,granted,turned>>
Apply(i) == /\ mode="grant" /\ i \notin granted /\ granted'=granted \cup {i}
            /\ UNCHANGED <<Data,waiting,queue,mode,frozen,turned>>
Turn == /\ mode="grant" /\ Head(queue) \in granted /\ ~turned
        /\ turned'=TRUE
        /\ \/ stream'=stream \* reader samples the drained store
           \/ stream'=[stream EXCEPT ![Head(queue)] = <<0>>]
        /\ UNCHANGED <<retired,waiting,queue,mode,frozen,granted>>
Release == /\ mode="grant" /\ granted=N /\ turned /\ mode'="release"
           /\ UNCHANGED <<Data,waiting,queue,frozen,granted,turned>>
Thaw(i) == /\ mode="release" /\ i \in frozen /\ frozen'=frozen \ {i}
           /\ UNCHANGED <<Data,waiting,queue,mode,granted,turned>>
Dequeue == /\ mode="release" /\ frozen={} /\ mode'="open"
           /\ waiting'=waiting \ {Head(queue)} /\ queue'=Tail(queue)
           /\ granted'={} /\ turned'=FALSE /\ UNCHANGED <<Data,frozen>>
Next == \/ \E i \in N : Issue(i) \/ Retire(i) \/ Submit(i) \/ Receive(i)
                       \/ Freeze(i) \/ Apply(i) \/ Thaw(i)
                       \/ \E s \in 0..4 : Advance(i,s)
        \/ Start \/ Grant \/ Turn \/ Release \/ Dequeue
Fair == /\ \A i \in N :
           /\ WF_vars(Receive(i)) /\ WF_vars(Retire(i))
           /\ WF_vars(Freeze(i)) /\ WF_vars(Apply(i)) /\ WF_vars(Thaw(i))
           /\ \A s \in 0..4 : WF_vars(Advance(i,s))
        /\ WF_vars(Start) /\ WF_vars(Grant) /\ WF_vars(Turn)
        /\ WF_vars(Release) /\ WF_vars(Dequeue)
Spec == Init /\ [][Next]_vars /\ Fair
CommitLive == \A i \in N, bit \in BOOLEAN :
    (Len(stream[i])>0 /\ retired[i]=bit) ~> (retired[i]#bit)
OwnershipLive == (mode="freeze") ~> (mode="release")
ClientLive == \A i \in N : (i \in waiting) ~> (i \notin waiting)
QueueSafe == /\ Len(queue) <= 2
             /\ \A j \in 1..Len(queue) : queue[j] \in waiting
             /\ \A i,j \in 1..Len(queue) : queue[i]=queue[j] => i=j
=============================================================================
