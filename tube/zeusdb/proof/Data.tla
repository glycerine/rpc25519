-------------------------------- MODULE Data --------------------------------
EXTENDS Naturals, Sequences, TLC
CONSTANT EarlyPublish, ObsoleteVal
N == 0..1
K == 1..3
Zero == [k \in K |-> 0]
Zeros == [o \in N |-> 0]
\* Atomic program q reads the first and last key of its footprint,
\* returns both old values and writes a function of both to every key.
Foot(q) == CASE q=0 -> {1,2} [] q=1 -> {2} [] q=2 -> {3} [] q=3 -> {2,3}
Run(s,q) == LET read == [k \in Foot(q) |-> s[k]]
                v == CASE q=0 -> s[1]+s[2]+1 [] q=1 -> s[2]+1
                       [] q=2 -> s[3]+1 [] q=3 -> s[2]+s[3]+1
            IN [q |-> q, reply |-> read, patch |-> [k \in Foot(q) |-> v]]
Put(s,p) == [k \in K |-> IF k \in DOMAIN p THEN p[k] ELSE s[k]]
VARIABLES owner, logs, pub, ref, seen, val, local, stamp, good, validBit, migrated
vars == <<owner,logs,pub,ref,seen,val,local,stamp,good,validBit,migrated>>
Init == /\ owner=[k \in K |-> IF k=3 THEN 1 ELSE 0]
        /\ logs=[o \in N |-> <<>>] /\ pub=Zeros /\ ref=Zero
        /\ seen=[r \in N |-> Zeros] /\ val=seen
        /\ local=[r \in N |-> Zero] /\ good=TRUE /\ migrated=FALSE
        /\ stamp=[r \in N |-> [k \in K |-> <<0,0>>]]
        /\ validBit=[r \in N |-> [k \in K |-> TRUE]]
Install(r,o,j,m) ==
    /\ seen'=[seen EXCEPT ![r][o]=j]
    /\ local'=[local EXCEPT ![r]=Put(@,m.patch)]
    /\ stamp'=[stamp EXCEPT ![r]=[k \in K |->
         IF k \in Foot(m.q) THEN <<o,j>> ELSE stamp[r][k]]]
    /\ validBit'=[validBit EXCEPT ![r]=[k \in K |->
         IF k \in Foot(m.q) THEN FALSE ELSE validBit[r][k]]]
Issue(o,q) ==
    /\ Len(logs[o]) < 2 /\ \A k \in Foot(q) : owner[k]=o
    /\ LET m == Run(local[o],q) IN
       /\ logs'=[logs EXCEPT ![o]=Append(@,m)]
       /\ Install(o,o,Len(logs[o])+1,m)
    /\ UNCHANGED <<owner,pub,ref,val,good,migrated>>
Inv(r,o) == LET j == seen[r][o]+1 IN
    /\ r#o /\ j<=Len(logs[o]) /\ Install(r,o,j,logs[o][j])
    /\ UNCHANGED <<owner,logs,pub,ref,val,good,migrated>>
Publish(o) == LET j == pub[o]+1 IN
    /\ j<=Len(logs[o]) /\ (EarlyPublish \/ \A r \in N : seen[r][o]>=j)
    /\ LET m == logs[o][j] IN
       /\ good'= (good /\ m=Run(ref,m.q))
       /\ ref'=Put(ref,m.patch) /\ pub'=[pub EXCEPT ![o]=j]
    /\ UNCHANGED <<owner,logs,seen,val,local,stamp,validBit,migrated>>
Validate(r,o) == LET j == val[r][o]+1 IN
    /\ j<=pub[o] /\ j<=seen[r][o] /\ val'=[val EXCEPT ![r][o]=j]
    /\ validBit'=[validBit EXCEPT ![r]=[k \in K |->
         IF k \in Foot(logs[o][j].q) /\ (ObsoleteVal \/ stamp[r][k]= <<o,j>>)
         THEN TRUE ELSE validBit[r][k]]]
    /\ UNCHANGED <<owner,logs,pub,ref,seen,local,stamp,good,migrated>>
\* Projection of the frozen/drained grant boundary from Progress.
Migrate == /\ ~migrated
           /\ \A r,o \in N : val[r][o]=Len(logs[o])
           /\ owner'=[owner EXCEPT ![2]=1] /\ migrated'=TRUE
           /\ UNCHANGED <<logs,pub,ref,seen,val,local,stamp,good,validBit>>
Next == \/ \E o \in N, q \in 0..3 : Issue(o,q)
        \/ \E r,o \in N : Inv(r,o) \/ Validate(r,o)
        \/ \E o \in N : Publish(o)
        \/ Migrate
Spec == Init /\ [][Next]_vars
Snapshot == \A r \in N,k \in K : validBit[r][k] => local[r][k]=ref[k]
Results == good
RECURSIVE Replay(_,_,_,_,_)
Replay(s,ok,o,j,hi) ==
    IF j>hi THEN [store |-> s, agrees |-> ok]
    ELSE LET m == logs[o][j] IN
         Replay(Put(s,m.patch),ok /\ Run(s,m.q)=m,o,j+1,hi)
Donor(r) == LET a == Replay(ref,TRUE,0,pub[0]+1,seen[r][0])
                b == Replay(a.store,a.agrees,1,pub[1]+1,seen[r][1])
            IN b.agrees /\ b.store=local[r]
High(o) == IF seen[0][o] > seen[1][o] THEN seen[0][o] ELSE seen[1][o]
UnionCut == LET a == Replay(ref,TRUE,0,pub[0]+1,High(0))
                b == Replay(a.store,a.agrees,1,pub[1]+1,High(1))
            IN b.agrees /\
                (\A k \in K : LET o == owner[k]
                                  best == IF seen[0][o] >= seen[1][o] THEN 0 ELSE 1
                              IN b.store[k]=local[best][k])
TailAvailable == \A r,o \in N : \A j \in (seen[r][o]+1)..High(o) :
                 \E d \in N : val[d][o]<j /\ j<=seen[d][o]
RecoveryCut == \A r \in N : Donor(r)
=============================================================================
