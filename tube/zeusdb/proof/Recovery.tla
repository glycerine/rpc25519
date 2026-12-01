------------------------------ MODULE Recovery -------------------------------
\* View changes without Raft. The membership service supplies rosters and, for
\* each member, whether it vouches that the member's store is current
\* (tenure no later than the view the store last installed). Everything else
\* the members of a new view work out among themselves.
\*
\* Members 0 and 1 form the old view (number 1). Member 2 was dropped before
\* it and holds an older store, without a write that was committed since.
\* A store is a level: 0 lacks that write, 1 is what the old view started
\* from, 2 adds the one slot the old view may still accept. The membership
\* service then announces view 2 with any roster, and may shrink it once more
\* (view 3) when a member is lost.
EXTENDS Naturals, FiniteSets
CONSTANTS TrustStale,  \* mutant: the stale member is treated as vouched
          DropReport,  \* mutant: a member installs without every report
          NoBarrier    \* mutant: a member serves before all have installed
M == {0,1,2}
Old == {0,1}
None == 3
VARIABLES cur,       \* number of the view in force
          mem,       \* its roster
          hdr,       \* per member: the view its store last installed
          store,     \* per member: the level its store holds
          seen,      \* per member: the newest view it has observed
          vouch,     \* per member: does the membership service vouch for it
          expired,   \* has the fence of the view in force passed
          img,       \* the image agreed for the view in force, once chosen
          base,      \* and the view it extends
          serving,   \* members answering clients in the view in force
          published, \* was the old view's slot acknowledged to its caller
          shown      \* the highest level any client has been shown
vars == <<cur,mem,hdr,store,seen,vouch,expired,img,base,serving,published,shown>>
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Init == /\ cur=1 /\ mem=Old /\ hdr=[n \in M |-> IF n \in Old THEN 1 ELSE 0]
        /\ store=[n \in M |-> IF n \in Old THEN 1 ELSE 0] /\ seen=[n \in M |-> IF n \in Old THEN 1 ELSE 0]
        /\ vouch=[n \in M |-> n \in Old] /\ expired=TRUE /\ img=None /\ base=1
        /\ serving=Old /\ published=FALSE /\ shown=1
\* The old view: a member that has not observed a later view accepts the slot.
OldInv(n) == /\ n \in Old /\ seen[n]=1 /\ hdr[n]=1 /\ store[n]=1
             /\ store'=[store EXCEPT ![n]=2]
             /\ UNCHANGED <<cur,mem,hdr,seen,vouch,expired,img,base,serving,published,shown>>
\* It is acknowledged once every old member holds it, while old grants last.
OldAcked == /\ ~published /\ (cur=1 \/ ~expired) /\ \A n \in Old : hdr[n]=1 /\ store[n]=2
            /\ published'=TRUE /\ shown'=2
            /\ UNCHANGED <<cur,mem,hdr,store,seen,vouch,expired,img,base,serving>>
\* The membership service announces a view. It vouches for members that have
\* been in every view since the one their store holds, and for no other.
Change(R) == /\ cur=1 /\ R # {} /\ cur'=2 /\ mem'=R /\ expired'=FALSE /\ img'=None /\ serving'={}
             /\ vouch'=[n \in M |-> n \in Old \/ (TrustStale /\ n=2)]
             /\ UNCHANGED <<hdr,store,seen,base,published,shown>>
Lose(n) == /\ cur=2 /\ n \in mem /\ mem # {n} /\ cur'=3 /\ mem'=mem \ {n}
           /\ expired'=FALSE /\ img'=None /\ serving'={}
           \* A member that installed view 2 has been in every view since.
           /\ vouch'=[m \in M |-> vouch[m] \/ hdr[m]=2]
           /\ UNCHANGED <<hdr,store,seen,base,published,shown>>
Observe(n) == /\ n \in mem /\ seen[n] < cur /\ seen'=[seen EXCEPT ![n]=cur]
              /\ UNCHANGED <<cur,mem,hdr,store,vouch,expired,img,base,serving,published,shown>>
Expire == /\ cur > 1 /\ ~expired /\ expired'=TRUE
          /\ UNCHANGED <<cur,mem,hdr,store,seen,vouch,img,base,serving,published,shown>>
\* The plan: the newest view held by a vouched store is the base, and the
\* image is the longest prefix held by any store at the base.
Vouched == {m \in mem : vouch[m]}
Base == Max({hdr[m] : m \in Vouched})
Planned == Max({store[m] : m \in {x \in mem : hdr[x]=Base}})
\* The first member to install is one whose store is at the base. It needs a
\* report from every member, each sealed by having observed the view.
Choose(n) ==
  /\ cur > 1 /\ n \in mem /\ seen[n]=cur /\ hdr[n] < cur /\ expired /\ img=None
  /\ Vouched # {} /\ hdr[n]=Base
  /\ DropReport \/ \A m \in mem : seen[m]=cur
  /\ img'=IF DropReport THEN store[n] ELSE Planned
  /\ base'=Base
  /\ store'=[store EXCEPT ![n]=IF store[n] > img' THEN store[n] ELSE img']
  /\ hdr'=[hdr EXCEPT ![n]=cur]
  /\ UNCHANGED <<cur,mem,seen,vouch,expired,serving,published,shown>>
\* The others adopt the plan of a member that has installed. A store at the
\* base replays what it lacks; it cannot give up what it holds. Any other
\* store is replaced by a copy.
Follow(n) ==
  /\ cur > 1 /\ n \in mem /\ seen[n]=cur /\ hdr[n] < cur /\ expired /\ img # None
  /\ \E m \in mem : hdr[m]=cur
  /\ store'=[store EXCEPT ![n]=IF hdr[n]=base /\ store[n] > img THEN store[n] ELSE img]
  /\ hdr'=[hdr EXCEPT ![n]=cur]
  /\ UNCHANGED <<cur,mem,seen,vouch,expired,img,base,serving,published,shown>>
\* Nothing is answered until every member has installed.
Serve(n) == /\ cur > 1 /\ n \in mem /\ hdr[n]=cur /\ n \notin serving
            /\ NoBarrier \/ \A m \in mem : hdr[m]=cur
            /\ serving'=serving \cup {n}
            /\ shown'=IF store[n] > shown THEN store[n] ELSE shown
            /\ UNCHANGED <<cur,mem,hdr,store,seen,vouch,expired,img,base,published>>
Next == OldAcked \/ Expire \/ (\E R \in SUBSET M : Change(R))
        \/ (\E n \in M : OldInv(n) \/ Lose(n) \/ Observe(n) \/ Choose(n) \/ Follow(n) \/ Serve(n))
Fair == /\ WF_vars(Expire)
        /\ \A n \in M : WF_vars(Observe(n)) /\ WF_vars(Choose(n)) /\ WF_vars(Follow(n)) /\ WF_vars(Serve(n))
Spec == Init /\ [][Next]_vars /\ Fair
\* No member installs a view while grants of an earlier one may be in force.
Fenced == \A n \in M : (cur > 1 /\ hdr[n]=cur) => expired
\* A write that was acknowledged, in the old view or before it, is in the
\* store of every member that serves.
AckedSurvive == \A n \in serving : store[n] >= (IF published THEN 2 ELSE 1)
\* So is everything a client was ever shown.
ReadsSurvive == \A n \in serving : store[n] >= shown
\* Members that have installed a view hold the same image.
Agreement == \A m, n \in mem : (cur > 1 /\ hdr[m]=cur /\ hdr[n]=cur) => store[m]=store[n]
\* A view in which the membership service vouches for nobody stays closed.
ClosedWithoutCurrent == (cur > 1 /\ Vouched={}) => \A m \in mem : hdr[m] # cur
\* A view with a vouched member opens, unless it is replaced first.
Live == \A v \in {2,3} : (cur=v /\ Vouched # {}) ~> (serving=mem \/ cur # v)
=============================================================================
