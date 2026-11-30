------------------------------- MODULE Grant -------------------------------
EXTENDS Naturals
\* The old incarnation can be partitioned, and upcalls and renewals can
\* be delayed independently. Same-czar replacement can remove a name
\* before its previously issued grant runs out.
VARIABLES now, issuerView, sampledCap, issuerUntil, issued, localView, localUntil, active
vars == <<now,issuerView,sampledCap,issuerUntil,issued,localView,localUntil,active>>
Init == /\ now=0 /\ issuerView=0 /\ sampledCap=0 /\ issuerUntil=2
        /\ issued={} /\ localView=0 /\ localUntil=0 /\ active=0
Tick == /\ now<6 /\ now'=now+1
        /\ UNCHANGED <<issuerView,sampledCap,issuerUntil,issued,localView,localUntil,active>>
RenewIssuer == /\ now<issuerUntil /\ issuerUntil<5 /\ issuerUntil'=issuerUntil+1
               /\ UNCHANGED <<now,issuerView,sampledCap,issued,localView,localUntil,active>>
Issue == /\ now<issuerUntil /\ \E d \in (now+1)..issuerUntil :
           issued'=issued \cup {<<issuerView,d>>}
         /\ UNCHANGED <<now,issuerView,sampledCap,issuerUntil,localView,localUntil,active>>
Replace == /\ issuerView=0 /\ issuerView'=1 /\ sampledCap'=issuerUntil
           /\ UNCHANGED <<now,issuerUntil,issued,localView,localUntil,active>>
Upcall == /\ localView<issuerView /\ localView'=issuerView /\ localUntil'=0
          /\ UNCHANGED <<now,issuerView,sampledCap,issuerUntil,issued,active>>
Grant(g) == /\ g \in issued /\ g[1]=localView /\ localUntil'=g[2]
            /\ UNCHANGED <<now,issuerView,sampledCap,issuerUntil,issued,localView,active>>
Activate == /\ issuerView=1 /\ now>=sampledCap /\ active'=1
            /\ UNCHANGED <<now,issuerView,sampledCap,issuerUntil,issued,localView,localUntil>>
Next == Tick \/ RenewIssuer \/ Issue \/ Replace \/ Upcall \/ Activate \/ (\E g \in issued : Grant(g))
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Activate)
Fenced == active=1 /\ localView=0 => localUntil<=now
Live == issuerView=1 ~> active=1
=============================================================================
