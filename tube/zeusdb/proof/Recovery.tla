------------------------------ MODULE Recovery -------------------------------
EXTENDS Naturals, FiniteSets
N == {0,1}
VARIABLES changing, expired, oldDisk, sealed, published, candidate, manifest, opened
vars == <<changing,expired,oldDisk,sealed,published,candidate,manifest,opened>>
\* 0 and 1 denote old contiguous transaction cuts. -1 would require
\* Integers; 2 denotes no candidate or manifest. One member can have no
\* installed source image and then attests to the prior checkpoint (0).
Init == /\ changing=FALSE /\ expired=FALSE /\ oldDisk=[n \in N |-> 0] /\ sealed={}
        /\ published=0 /\ candidate=[n \in N |-> 2] /\ manifest=2 /\ opened={}
OldInv(n) == /\ ~expired /\ n \notin sealed /\ oldDisk[n]=0
             /\ oldDisk'=[oldDisk EXCEPT ![n]=1]
             /\ UNCHANGED <<changing,expired,sealed,published,candidate,manifest,opened>>
OldAcked == /\ ~expired /\ published=0 /\ \A n \in N : oldDisk[n]=1
            /\ published'=1
            /\ UNCHANGED <<changing,expired,oldDisk,sealed,candidate,manifest,opened>>
Begin == /\ ~changing /\ changing'=TRUE
         /\ UNCHANGED <<expired,oldDisk,sealed,published,candidate,manifest,opened>>
Expire == /\ changing /\ ~expired /\ expired'=TRUE
          /\ UNCHANGED <<changing,oldDisk,sealed,published,candidate,manifest,opened>>
\* Old member 1 is retained in the new view. Another sealed disk may
\* also be available. All candidates incorporate the retained witness.
Seal(n) == /\ changing /\ n \notin sealed /\ sealed'=sealed \cup {n}
           /\ UNCHANGED <<changing,expired,oldDisk,published,candidate,manifest,opened>>
Fetch(w,d) == /\ expired /\ 1 \in sealed /\ d \in sealed /\ candidate[w]=2
              /\ candidate'=[candidate EXCEPT ![w]=IF oldDisk[d]>oldDisk[1] THEN oldDisk[d] ELSE oldDisk[1]]
              /\ UNCHANGED <<changing,expired,oldDisk,sealed,published,manifest,opened>>
Win(w) == /\ candidate[w]#2 /\ manifest=2 /\ manifest'=candidate[w]
          /\ UNCHANGED <<changing,expired,oldDisk,sealed,published,candidate,opened>>
Install(n) == /\ manifest#2 /\ n \notin opened /\ opened'=opened \cup {n}
              /\ UNCHANGED <<changing,expired,oldDisk,sealed,published,candidate,manifest>>
Next == Begin \/ Expire \/ OldAcked \/
        (\E n \in N : OldInv(n) \/ Seal(n) \/ Win(n) \/ Install(n)
                     \/ \E d \in N : Fetch(n,d))
Fair == /\ WF_vars(Expire) /\ WF_vars(Seal(1)) /\ WF_vars(Fetch(0,1))
        /\ WF_vars(Win(0)) /\ \A n \in N : WF_vars(Install(n))
Spec == Init /\ [][Next]_vars /\ Fair
Fenced == opened#{} => expired
Durable == manifest#2 => manifest>=published
Live == changing ~> (opened=N)
=============================================================================
