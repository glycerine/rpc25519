import History
import Progress

namespace Hermes.Admission
open Hermes Hermes.Client
variable {n : Nat} {o : Nat → Fin n} {req : Nat → Op}

/-- A stable suffix starts after the pending request has been broadcast to
    all members. Each driver chooses the lowest outstanding request ID
    absent from its current image. A queued read may use its own reply
    driver and needs no candidate. -/
structure InputStep (s t : State (Fin n) Nat) (target : Nat) : Prop where
  rule : (∃ i p x, s.valid i=true ∧ s.tip i < p ∧ o p=i ∧ p ≤ s.tip i + 2*n ∧
          x ∉ s.image (s.tip i) ∧ (target ∉ s.image (s.tip i) → x ≤ target) ∧
          t=propose s i p x) ∨
         (∃ i p, s.issued p ∧ s.tip i ≤ p ∧ t=accept s i p) ∨
         (∃ i, (∀ j,s.ack j (s.tip i)) ∧ t=finish s i) ∨
         (∃ i,s.valMsg (s.tip i) ∧ t=validate s i) ∨ t=s

theorem underlying {s t x} (st : InputStep (o := o) s t x) : Step o s t := by
  rcases st.rule with ⟨i,p,id,hv,gt,own,_,_,_,rfl⟩ | ⟨i,p,hp,ge,rfl⟩ |
    ⟨i,ack,rfl⟩ | ⟨i,val,rfl⟩ | rfl
  · exact .propose s i p id hv gt own
  · exact .inv s i p hp ge
  · exact .finish s i ack
  · exact .val s i val
  · exact .idle _

/-- A finite prefix contains finitely many distinct request IDs. A stamp
    in slot k is at most 2*n*k, including after a view resets to slot 0. -/
def Limited (s : State (Fin n) Nat) (b : Nat) :=
  ∀ p, s.issued p → (s.image p).Nodup ∧ (∀ x ∈ s.image p, x ≤ b) ∧
                     p ≤ (s.image p).length * (2*n)

theorem limited_next {s t target h b} (st : InputStep (o := o) s t target)
    (safe : Safe o s h) (lim : Limited s b) (tb : target ≤ b)
    (waiting : target ∉ s.image h) : Limited t b := by
  rcases st.rule with ⟨i,p,x,hv,gt,own,cap,miss,prio,rfl⟩ | ⟨i,p,_,_,rfl⟩ |
    ⟨i,_,rfl⟩ | ⟨i,_,rfl⟩ | rfl
  · intro q known
    rcases known with rfl | old
    · obtain ⟨nd,ids,len⟩ := lim _ (safe.known i)
      have small : x ≤ b := Nat.le_trans (prio (by simpa [safe.readable i hv] using waiting)) tb
      simp only [propose,replace,ite_true,eq_self,List.length_cons,Nat.add_mul,Nat.one_mul]
      exact ⟨List.nodup_cons.mpr ⟨miss,nd⟩,fun k hk => (List.mem_cons.mp hk).elim
        (fun e => e ▸ small) (ids k),by omega⟩
    · have ne : q ≠ p := by
        intro e
        have := safe.ownerTip q old
        rw [e,own] at this
        omega
      simpa [propose,replace,ne] using lim q old
  all_goals exact lim

/-- Every finite execution prefix has a finite pool, even when the whole
    infinite workload has unboundedly many distinct IDs. -/
theorem finite_prefix {s t target h b} (st : InputStep (o := o) s t target)
    (safe : Safe o s h) (lim : Limited s b) : ∃ k, Limited t k := by
  rcases st.rule with ⟨i,p,x,_,gt,own,cap,miss,_,rfl⟩ | ⟨i,p,_,_,rfl⟩ |
    ⟨i,_,rfl⟩ | ⟨i,_,rfl⟩ | rfl
  · refine ⟨max b x,?_⟩
    intro q known
    rcases known with rfl | old
    · obtain ⟨nd,ids,len⟩ := lim _ (safe.known i)
      simp only [propose,replace,ite_true,eq_self,List.length_cons,Nat.add_mul,Nat.one_mul]
      refine ⟨List.nodup_cons.mpr ⟨miss,nd⟩,?_,by omega⟩
      intro j hj
      rcases List.mem_cons.mp hj with eqn | rest
      · omega
      · have := ids j rest
        omega
    · have ne : q ≠ p := by
        intro e
        have := safe.ownerTip q old
        rw [e,own] at this
        omega
      obtain ⟨nd,ids,cap⟩ := lim q old
      simp [propose,replace,ne]
      exact ⟨nd,fun j hj => Nat.le_trans (ids j hj) (Nat.le_max_left _ _),cap⟩
  all_goals exact ⟨b,lim⟩

theorem finite_tags {s : State (Fin n) Nat} (lim : Limited s b) :
    ∃ cap, ∀ p, s.issued p → p ≤ cap := by
  refine ⟨(b+1)*(2*n),?_⟩
  intro p issued
  obtain ⟨nd,ids,cap⟩ := lim p issued
  have sub : s.image p ⊆ List.range (b+1) := by
    intro x hx
    exact List.mem_range.mpr (by have := ids x hx; omega)
  have len := nd.length_le_of_subset sub
  simp only [List.length_range] at len
  exact Nat.le_trans cap (Nat.mul_le_mul_right _ len)

theorem finite_boot (xs : List Nat) (b : Nat) (nd : xs.Nodup) (ids : ∀ x ∈ xs, x ≤ b) :
    Limited (initial (N := Fin n) xs) b := by
  intro p hp
  have eqn : p=0 := hp
  exact ⟨nd,ids,by simp [eqn]⟩

/-- A waiting request reaches the committed history even with an infinite
    stream of competing clients. The pump condition expresses local
    scheduling of admission from Valid while that request remains
    outstanding. It need not choose the target itself. -/
theorem eventually_applied (r : Run n Nat) (peer : Fin n) (head : Nat → Nat) (x b : Nat)
    (safe : ∀ t, Safe o (r t) (head t))
    (steps : ∀ t, InputStep (o := o) (r t) (r (t+1)) x)
    (packets : PacketSchedule r) (prefixBound : Limited (r 0) b) (tb : x ≤ b)
    (pump : ∀ t p, (∀ u, t ≤ u → (r u).valid peer=true ∧ (r u).tip peer=p ∧
                      x ∉ (r u).image p) → ∃ u, t ≤ u ∧ p < (r (u+1)).tip peer) :
    ∃ t, x ∈ (r t).image (head t) := by
  apply Classical.byContradiction
  intro never
  have missing t : x ∉ (r t).image (head t) := fun m => never ⟨t,m⟩
  have lim t : Limited (r t) b := by
    induction t with
    | zero => exact prefixBound
    | succ t ih => exact limited_next (steps t) (safe t) ih tb (missing t)
  have bounded t i : (r t).tip i ≤ (b+1)*(2*n) := by
    obtain ⟨nd,ids,cap⟩ := lim t _ ((safe t).known i)
    have sub : (r t).image ((r t).tip i) ⊆ List.range (b+1) := by
      intro k hk
      exact List.mem_range.mpr (by have := ids k hk; omega)
    have len := nd.length_le_of_subset sub
    simp only [List.length_range] at len
    exact Nat.le_trans cap (Nat.mul_le_mul_right _ len)
  obtain ⟨t,p,steady⟩ := stable_readable r peer (fun t => underlying (steps t))
    (fairPackets_of_schedule packets) (fun t => ⟨_,safe t⟩) _ bounded
  obtain ⟨u,hu,advance⟩ := pump t p (fun u hu => by
    obtain ⟨atP,v⟩ := steady u hu peer
    have eqn := (safe u).readable peer v
    exact ⟨v,atP,by simpa [← eqn,atP] using missing u⟩)
  have := (steady (u+1) (by omega) peer).1
  omega

end Hermes.Admission

namespace Hermes.Admission
open Hermes Hermes.Client
variable {n : Nat} {o : Nat → Fin n}

/-- A quiescent sequence of Invalid replicas cannot hide all client
    responses. Without a Valid origin the finite pool of tags cannot
    grow. Replay therefore eventually exposes a readable replica. -/
theorem read_opportunity (r : Run n Nat) (peer : Fin n)
    (safe : ∀ t, ∃ h, Safe o (r t) h)
    (steps : ∀ t, Step o (r t) (r (t+1))) (packets : PacketSchedule r)
    (cap : Nat) (pool : ∀ p, (r 0).issued p → p ≤ cap) :
    ∃ t i, (r t).valid i=true := by
  apply Classical.byContradiction
  intro denied
  have fixed (t) : ∀ p, (r t).issued p → p ≤ cap := by
    induction t with
    | zero => exact pool
    | succ t ih =>
      have same {s u : State (Fin n) Nat} (st : Step o s u)
          (noValid : ∀ i, s.valid i ≠ true) : u.issued=s.issued := by
        cases st with
        | propose i _ _ hv _ _ => exact False.elim (noValid i hv)
        | inv | finish | val | idle => rfl
      rw [same (steps t) (fun i hv => denied ⟨t,i,hv⟩)]
      exact ih
  obtain ⟨t,_,H⟩ := stable_readable r peer steps (fairPackets_of_schedule packets) safe cap
    (fun t i => fixed t _ ((safe t).choose_spec.known i))
  exact denied ⟨t,peer,(H t (by omega) peer).2⟩

end Hermes.Admission

namespace Hermes.Admission
open Hermes Hermes.Client

/-- After retransmitted calls have reached every surviving member, a local
    handler records the answer at a readable point and retains it across
    further invalidations. Polls and cached replies use fair-loss links.
    'exchange' is a transport opportunity independent of reply contents. -/
structure ReplyDriver (r : Run n Nat) (eligible : List Nat → Prop) where
  cached : Nat → Fin n → Prop
  exchange : Nat → Fin n → Prop
  drain : ∀ t i, (r t).valid i=true → eligible ((r t).image ((r t).tip i)) → cached (t+1) i
  retain : ∀ t u i, t≤u → cached t i → cached u i
  poll : ∀ t i, ∃ u, t≤u ∧ exchange u i

/-- All three network inputs are suffix closed. 'cap' bounds previously
    issued tags at one finite instant, never the complete execution. -/
theorem eventually_replied {o : Nat → Fin n} (r : Run n Nat) (peer : Fin n)
    (head : Nat → Nat) (steps : ∀ t, Step o (r t) (r (t+1)))
    (safe : ∀ t, Safe o (r t) (head t)) (packets : ∀ t, PacketSchedule (fun u => r (t+u)))
    (finitePast : ∀ t, ∃ cap, ∀ p, (r t).issued p → p ≤ cap)
    {eligible : List Nat → Prop} (client : ReplyDriver r eligible)
    (ready : ∃ t, ∀ u, t≤u → eligible ((r u).image (head u))) :
    ∃ u i, client.exchange u i ∧ client.cached u i := by
  obtain ⟨t,can⟩ := ready
  obtain ⟨cap,bound⟩ := finitePast t
  obtain ⟨v,i,hv⟩ := read_opportunity (o := o) (fun u => r (t+u)) peer
    (fun u => ⟨_,safe (t+u)⟩) (fun u => steps (t+u)) (packets t) cap (by simpa using bound)
  have ok := client.drain (t+v) i hv (by rw [(safe _).readable i hv]; exact can _ (by omega))
  obtain ⟨u,after,poll⟩ := client.poll (t+v+1) i
  exact ⟨u,i,poll,client.retain _ _ _ after ok⟩

theorem rmw_live {o : Nat → Fin n} (r : Run n Nat) (peer : Fin n)
    (head : Nat → Nat) (x b : Nat) (safe : ∀ t, Safe o (r t) (head t))
    (steps : ∀ t, InputStep (o := o) (r t) (r (t+1)) x)
    (packets : ∀ t, PacketSchedule (fun u => r (t+u)))
    (prefixBound : Limited (r 0) b) (tb : x ≤ b)
    (pump : ∀ t p, (∀ u, t ≤ u → (r u).valid peer=true ∧ (r u).tip peer=p ∧
                      x ∉ (r u).image p) → ∃ u, t ≤ u ∧ p < (r (u+1)).tip peer)
    (prefixes : ∀ t u, t≤u → (r t).image (head t) ⊆ (r u).image (head u))
    (client : ReplyDriver r (x ∈ ·)) :
    ∃ u i, client.exchange u i ∧ client.cached u i := by
  obtain ⟨t,hit⟩ := eventually_applied r peer head x b safe steps
    (by simpa using packets 0) prefixBound tb pump
  have finite t : ∃ k, Limited (r t) k := by
    induction t with
    | zero => exact ⟨b,prefixBound⟩
    | succ t ih =>
      obtain ⟨k,lim⟩ := ih
      exact finite_prefix (steps t) (safe t) lim
  have finitePast t := finite_tags (finite t).choose_spec
  exact eventually_replied r peer head (fun u => underlying (steps u)) safe packets finitePast
    client ⟨t,fun u hu => prefixes t u hu hit⟩

end Hermes.Admission
