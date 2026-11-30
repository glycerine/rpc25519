----------------------------- MODULE Partition ------------------------------
EXTENDS Naturals, FiniteSets
CONSTANT RequireExcluded, DiscardWitness
Old == {0,1,2}
Live == {1,2}
\* Node 0 is permanently isolated in every state. Initialize in the
\* middle of a two-key reliable commit; 1 applied its R-INV, 2 did not.
\* Each integer stands for an atomic two-key after-image (i,i).
VARIABLES expired, view, reports, checkpoint, installed, granted, copies, acks, replied
vars == <<expired,view,reports,checkpoint,installed,granted,copies,acks,replied>>
Init == /\ expired=FALSE /\ view=0 /\ reports={} /\ checkpoint=3
        /\ installed={} /\ granted=FALSE /\ copies=[n \in Old |-> IF n=2 THEN 0 ELSE 1]
        /\ acks={} /\ replied=FALSE
Expire == /\ ~expired /\ expired'=TRUE
          /\ UNCHANGED <<view,reports,checkpoint,installed,granted,copies,acks,replied>>
Elect == /\ view=0 /\ expired /\ 2*Cardinality(Live)>Cardinality(Old)
         /\ view'=1 /\ UNCHANGED <<expired,reports,checkpoint,installed,granted,copies,acks,replied>>
Report(n) == /\ view=1 /\ n \in Live \ reports /\ reports'=reports \cup {n}
             /\ UNCHANGED <<expired,view,checkpoint,installed,granted,copies,acks,replied>>
SelectCut == /\ reports=Live /\ checkpoint=3
             /\ checkpoint'=IF DiscardWitness THEN copies[2]
                             ELSE IF copies[1]>copies[2] THEN copies[1] ELSE copies[2]
             /\ UNCHANGED <<expired,view,reports,installed,granted,copies,acks,replied>>
Install(n) == /\ checkpoint#3 /\ n \in Live \ installed
              /\ installed'=installed \cup {n} /\ copies'=[copies EXCEPT ![n]=checkpoint]
              /\ UNCHANGED <<expired,view,reports,checkpoint,granted,acks,replied>>
\* A fresh invocation acquires ownership in the new roster.
Grant == /\ installed=Live /\ ~granted /\ granted'=TRUE
         /\ UNCHANGED <<expired,view,reports,checkpoint,installed,copies,acks,replied>>
Inv(n) == /\ granted /\ n \in Live \ acks /\ acks'=acks \cup {n}
          /\ copies'=[copies EXCEPT ![n]=checkpoint+1]
          /\ UNCHANGED <<expired,view,reports,checkpoint,installed,granted,replied>>
Reply == /\ acks=(IF RequireExcluded THEN Old ELSE Live) /\ ~replied /\ replied'=TRUE
         /\ UNCHANGED <<expired,view,reports,checkpoint,installed,granted,copies,acks>>
Next == Expire \/ Elect \/ SelectCut \/ Grant \/ Reply \/
        (\E n \in Live : Report(n) \/ Install(n) \/ Inv(n))
Fair == /\ WF_vars(Expire) /\ WF_vars(Elect) /\ WF_vars(SelectCut)
        /\ WF_vars(Grant) /\ WF_vars(Reply)
        /\ \A n \in Live : WF_vars(Report(n)) /\ WF_vars(Install(n)) /\ WF_vars(Inv(n))
Spec == Init /\ [][Next]_vars /\ Fair
AppliedSurvives == checkpoint#3 => checkpoint=1
FreshTx == replied => (\A n \in Live : copies[n]=2)
SurvivorsLive == <>replied
=============================================================================
