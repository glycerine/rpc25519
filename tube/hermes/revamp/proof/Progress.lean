import Replica

namespace Hermes

/-- A monotone bounded clock eventually stops changing. The proof needs
    no bound on the number of network stutters between advances. -/
private theorem settles (f : Nat → Nat) (mono : ∀ i j, i ≤ j → f i ≤ f j)
    (bound : Nat) (bounded : ∀ i, f i ≤ bound) :
    ∃ start, ∀ t, start ≤ t → f t = f start := by
  suffices ∀ fuel i, bound - f i ≤ fuel → ∃ s, ∀ t, s ≤ t → f t = f s by
    exact this bound 0 (by omega)
  intro fuel
  induction fuel with
  | zero =>
    intro i hf
    exact ⟨i, fun j hj => by have := mono i j hj; have := bounded j; omega⟩
  | succ fuel ih =>
    intro i hf
    by_cases steady : ∀ j, i ≤ j → f j = f i
    · exact ⟨i, steady⟩
    · obtain ⟨j, hj, different⟩ := Classical.not_forall.mp steady |> fun ⟨j,h⟩ =>
        Exists.intro j (Classical.not_imp.mp h)
      have := mono i j hj
      exact ih j (by omega)

private theorem commonTime {P : Nat → Nat → Prop} (n : Nat)
    (each : ∀ i, i < n → ∃ t, ∀ u, t ≤ u → P i u) :
    ∃ t, ∀ u, t ≤ u → ∀ i, i < n → P i u := by
  induction n with
  | zero => exact ⟨0, by simp⟩
  | succ n ih =>
    obtain ⟨s,hs⟩ := ih (fun i hi => each i (by omega))
    obtain ⟨t,ht⟩ := each n (by omega)
    refine ⟨max s t, ?_⟩
    intro u hu i hi
    by_cases e : i = n
    · exact e ▸ ht u (by omega)
    · exact hs u (by omega) i (by omega)

private theorem joint {n : Nat} {P : Fin n → Nat → Prop}
    (each : ∀ i, ∃ t, ∀ u, t ≤ u → P i u) :
    ∃ t, ∀ u, t ≤ u → ∀ i, P i u := by
  let Q (j t : Nat) := ∀ h : j < n, P ⟨j,h⟩ t
  have one (j : Nat) (h : j < n) : ∃ t, ∀ u, t ≤ u → Q j u := by
    obtain ⟨t,H⟩ := each ⟨j,h⟩
    exact ⟨t,fun u hu _ => H u hu⟩
  obtain ⟨t,H⟩ := commonTime n one
  exact ⟨t,fun u hu j => H u hu j.val j.isLt j.isLt⟩

variable {n : Nat} {Cmd : Type} {o : Nat → Fin n}
abbrev Run (n : Nat) (Cmd : Type) := Nat → State (Fin n) Cmd

theorem tip_grows {s t : State (Fin n) Cmd} (step : Step o s t) (j : Fin n) :
    s.tip j ≤ t.tip j := by
  cases step with
  | idle | finish | val => exact Nat.le_refl _
  | propose i p x _ gt _ => by_cases e : j = i <;> simp_all [propose, accept, replace] <;> omega
  | inv i p _ ge => by_cases e : j = i <;> simp_all [accept, replace]

/-- Fair-loss obligations at the packet interface in a stabilized view.
    A repeatedly advertised installed tag reaches a voter that has not
    already passed it. ACKs persist in the sent-message history. -/
structure FairPackets (r : Run n Cmd) : Prop where
  echo : ∀ i j p t, (∀ u, t ≤ u → (r u).tip i = p ∧ (r u).valid i = false ∧ (r u).tip j ≤ p) →
    ∃ u, t ≤ u ∧ (r u).ack j p
  -- Once a holder has a fixed tip and every ACK is available, timer
  -- retries deliver the certificate, or a matching VAL arrives.
  publish : ∀ i p t, (∀ u, t ≤ u → (r u).tip i = p ∧ (r u).valid i = false ∧ ∀ j, (r u).ack j p) →
    ∃ u, t ≤ u ∧ (r u).valid i = true

private theorem ack_persists {s t : State (Fin n) Cmd} (step : Step o s t)
    {j : Fin n} {p : Nat} (a : s.ack j p) : t.ack j p := by
  cases step with
  | propose | inv => exact Or.inr a
  | idle | val | finish => exact a

private theorem suffix {P : Nat → Prop} {t} (hp : P t) (next : ∀ u, P u → P (u+1)) :
    ∀ u, t ≤ u → P u := by
  intro u hu
  induction hu with
  | refl => exact hp
  | step _ ih => exact next _ ih

private theorem preserve {i : Fin n} {a b : State (Fin n) Cmd} (st : Step o a b)
    (eqn : b.tip i = a.tip i) (w : a.valid i = true) : b.valid i = true := by
  cases st with
  | idle => exact w
  | val j => by_cases e : i = j <;> simp_all [validate, replace]
  | finish j => by_cases e : i = j <;> simp_all [finish, replace]
  | propose j tag x _ _ _ => by_cases e : i = j <;> simp_all [propose, accept, replace]
  | inv j tag _ _ => by_cases e : i = j <;> simp_all [accept, replace]

/-- For a bounded workload, every surviving replica eventually reaches
    the same tag and becomes readable. This starts before the first ACK
    and allows arbitrary loss before the fair suffix. -/
theorem stable_readable (r : Run n Cmd) (peer : Fin n)
    (steps : ∀ t, Step o (r t) (r (t+1))) (fair : FairPackets r)
    (safe : ∀ t, ∃ h, Safe o (r t) h)
    (bound : Nat) (bounded : ∀ t i, (r t).tip i ≤ bound) :
    ∃ t p, ∀ u, t ≤ u → ∀ i, (r u).tip i = p ∧ (r u).valid i = true := by
  have monotone (i : Fin n) (t u : Nat) (hu : t ≤ u) : (r t).tip i ≤ (r u).tip i :=
    suffix (P := fun v => (r t).tip i ≤ (r v).tip i) (Nat.le_refl _)
      (fun v h => Nat.le_trans h (tip_grows (steps v) i)) u hu
  have steady (i : Fin n) := settles (fun t => (r t).tip i) (monotone i) bound (fun t => bounded t i)
  let start := fun i => (steady i).choose
  have fixed := fun i => (steady i).choose_spec
  obtain ⟨t,allFixed⟩ := joint (P := fun i u => (r u).tip i = (r (start i)).tip i)
    (fun i => ⟨start i, fixed i⟩)
  have stable (i : Fin n) (u) (hu : t ≤ u) : (r u).tip i = (r t).tip i :=
    (allFixed u hu i).trans (allFixed t (by omega) i).symm
  have above (i j : Fin n) (le : (r t).tip j ≤ (r t).tip i) : (r t).tip i ≤ (r t).tip j := by
    apply Classical.byContradiction
    intro smaller
    have invalid v (hv : t ≤ v) : (r v).valid i=false := by
      cases e : (r v).valid i with
      | false => rfl
      | true =>
        obtain ⟨_,H⟩ := safe v
        have h := H.readable i e
        have floor := H.floor j
        rw [stable i v hv] at h
        rw [stable j v hv] at floor
        omega
    obtain ⟨u,hu,vote⟩ := fair.echo i j _ t (fun v hv => ⟨stable i v hv,invalid v hv,by rw [stable j v hv]; exact le⟩)
    obtain ⟨h,H⟩ := safe u
    exact smaller (by simpa [stable j u hu] using H.voted _ _ vote)
  let p := (r t).tip peer
  have equal (i : Fin n) : (r t).tip i = p := by
    rcases Nat.le_total ((r t).tip i) p with left | right
    · exact Nat.le_antisymm left (above peer i left)
    · exact Nat.le_antisymm (above i peer right) right
  have atP i u (hu : t ≤ u) := (stable i u hu).trans (equal i)
  have ready (i : Fin n) : ∃ s, ∀ u, s ≤ u → (r u).tip i = p ∧ (r u).valid i = true := by
    have once : ∃ s, t ≤ s ∧ (r s).valid i=true := by
      apply Classical.byContradiction
      intro never
      have no v (hv : t ≤ v) : (r v).valid i=false := by
        cases e : (r v).valid i with
        | false => rfl
        | true => exact False.elim (never ⟨v,hv,e⟩)
      have votes (j : Fin n) : ∃ s, ∀ u, s ≤ u → (r u).ack j p := by
        obtain ⟨s,_,hs⟩ := fair.echo i j p t (fun v hv => ⟨atP _ _ hv,no v hv,Nat.le_of_eq (atP _ _ hv)⟩)
        exact ⟨s,suffix hs (fun v h => ack_persists (steps v) h)⟩
      obtain ⟨k,acked⟩ := joint votes
      obtain ⟨s,hs,v⟩ := fair.publish i p (max k t) (fun u hu =>
        ⟨atP _ _ (by omega),no u (by omega),acked u (by omega)⟩)
      exact never ⟨s,by omega,v⟩
    obtain ⟨s,hs,valid⟩ := once
    have stays (v) (hv : s ≤ v) (was : (r v).valid i = true) : (r (v+1)).valid i = true := by
      have eqn : (r (v+1)).tip i = (r v).tip i := (atP _ _ (by omega)).trans (atP _ _ (by omega)).symm
      exact preserve (steps v) eqn was
    refine ⟨s,fun u hu => ⟨atP _ _ (by omega), ?_⟩⟩
    exact (suffix (P := fun v => s ≤ v ∧ (r v).valid i = true) ⟨Nat.le_refl _,valid⟩
      (fun v h => ⟨by omega, stays v h.1 h.2⟩) u hu).2
  obtain ⟨s,hs⟩ := joint ready
  exact ⟨s,p,hs⟩

end Hermes

namespace Hermes
/-- The concrete driver need only keep scheduling packet handlers. These
    three conditions state fair delivery of a repeated INV, a repeated
    ACK to the collector, and a local timer tick. The tick's effect is a
    protocol rule. No fairness assumption mentions becoming Valid. -/
structure PacketSchedule {n : Nat} {Cmd : Type} (r : Run n Cmd) where
  received : Nat → Fin n → Fin n → Nat → Prop
  tick : Nat → Fin n → Prop
  invDelivery : ∀ i j p t, (∀ u, t ≤ u → (r u).tip i=p ∧ (r u).valid i=false ∧ (r u).tip j≤p) →
    ∃ u, t ≤ u ∧ (r u).ack j p
  ackDelivery : ∀ i j p t, (∀ u, t ≤ u → (r u).tip i=p ∧ (r u).valid i=false ∧ (r u).ack j p) →
    ∃ s, t ≤ s ∧ ∀ u, s ≤ u → received u i j p
  timers : ∀ t i, ∃ u, t ≤ u ∧ tick u i
  onTick : ∀ t i, tick t i → (r t).valid i=false → (∀ j, received t i j ((r t).tip i)) →
    (r (t+1)).valid i=true

theorem fairPackets_of_schedule {r : Run n Cmd} (s : PacketSchedule r) : FairPackets r := by
  refine ⟨s.invDelivery,?_⟩
  intro i p t enabled
  have one (j : Fin n) := s.ackDelivery i j p t (fun u hu =>
    ⟨(enabled u hu).1,(enabled u hu).2.1,(enabled u hu).2.2 j⟩)
  obtain ⟨k,hk⟩ := joint (P := fun j u => s.received u i j p)
    (fun j => ⟨(one j).choose,(one j).choose_spec.2⟩)
  obtain ⟨u,hu,tick⟩ := s.timers (max t k) i
  exact ⟨u+1,by omega,s.onTick u i tick (enabled u (by omega)).2.1 (by rw [(enabled u (by omega)).1]; exact hk u (by omega))⟩

end Hermes
