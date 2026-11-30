import History

namespace Hermes.O3
open Hermes

/-- Evidence can arrive before the payload. Wire events retain the original
    view even when buffers outlive an activation. Per-key model. -/
structure Wire (N Cmd : Type) where
  epoch : Nat
  core : State N Cmd
  -- envelope records the accepting voter, including an INV sender's
  -- implicit acceptance. A multicast creates one envelope per observer.
  sent : Nat → N → N → Nat → Prop
  inbox : N → N → Nat → Prop

variable {N Cmd : Type} [DecidableEq N] {o : Nat → N}

def Evidence (s : Wire N Cmd) :=
  (∀ n j p, s.sent s.epoch n j p → s.core.ack j p) ∧
  (∀ n j p, s.inbox n j p → s.core.ack j p)

def fresh (s : State N Cmd) (e : Nat) : Wire N Cmd :=
  ⟨e,s,fun _ _ _ _ => False,fun _ _ _ => False⟩

/-- Duplicate ACKs are set insertions. A sender has accepted its own tag
    before it can broadcast. Its own vote may be delivered locally. -/
def multicast (s : Wire N Cmd) (j : N) (p : Nat) : Wire N Cmd :=
  {s with sent := fun e n k q => (e=s.epoch ∧ k=j ∧ q=p) ∨ s.sent e n k q}

def collect (s : Wire N Cmd) (n j : N) (p : Nat) : Wire N Cmd :=
  {s with inbox := fun a b k => (a=n ∧ b=j ∧ k=p) ∨ s.inbox a b k}

omit [DecidableEq N] in
theorem emitted {s : Wire N Cmd} (ev : Evidence s) (j : N) (p : Nat)
    (accepted : s.core.ack j p) : Evidence (multicast s j p) := by
  refine ⟨?_,ev.2⟩
  intro n k q m
  rcases m with ⟨_,rfl,rfl⟩ | old
  · exact accepted
  · exact ev.1 _ _ _ old

omit [DecidableEq N] in
theorem received {s : Wire N Cmd} (ev : Evidence s) (e : Nat) (n j : N) (p : Nat)
    (view : e=s.epoch) (packet : s.sent e n j p) : Evidence (collect s n j p) := by
  subst e
  refine ⟨ev.1,?_⟩
  intro a b k v
  rcases v with ⟨rfl,rfl,rfl⟩ | old
  · exact ev.1 _ _ _ packet
  · exact ev.2 _ _ _ old

def SelfVote (s : State N Cmd) := ∀ i, s.tip i ≠ 0 → s.ack i (s.tip i)

omit [DecidableEq N] in
theorem self_initial (xs : List Cmd) : SelfVote (initial (N := N) xs) := by simp [SelfVote,initial]

theorem self_step {s t : State N Cmd} (v : SelfVote s) (st : Step o s t) : SelfVote t := by
  intro j hj
  cases st with
  | idle | val | finish => exact v j hj
  | propose i p x _ _ _ =>
    by_cases e : j=i
    · exact Or.inl ⟨e,by simp [propose,accept,replace,e]⟩
    · exact Or.inr (by simpa [propose,accept,replace,e] using
                          v j (by simpa [propose,accept,replace,e] using hj))
  | inv i p _ _ =>
    by_cases e : j=i
    · exact Or.inl ⟨e,by simp [accept,replace,e]⟩
    · exact Or.inr (by simpa [accept,replace,e] using
                          v j (by simpa [accept,replace,e] using hj))

theorem dataStep {s : Wire N Cmd} (ev : Evidence s) {t : State N Cmd} (st : Step o s.core t) :
    Evidence {s with core:=t} := by
  have keep {p j} (v : s.core.ack j p) : t.ack j p := by
    generalize h : s.core = a at st v
    cases st with
    | propose | inv => exact Or.inr v
    | idle | val | finish => exact v
  exact ⟨fun n j p vote => keep (ev.1 n j p vote),fun n j p vote => keep (ev.2 n j p vote)⟩

/-- This is the only O3 decision guard: look at my current tag and
    my own inbox. No global conflict test or coordinator state. -/
theorem follower_publish {s : Wire N Cmd} (ev : Evidence s) (n : N)
    (cert : ∀ j, s.inbox n j (s.core.tip n)) :
    Step o s.core (finish s.core n) :=
  .finish _ _ (fun j => ev.2 n j _ (cert j))

omit [DecidableEq N] in
/-- Reset local votes on handoff. Old wire envelopes can still arrive.
    All previous epochs are below the monotonically increasing new epoch. -/
theorem activate (s : Wire N Cmd) (t : State N Cmd) (newEpoch : Nat)
    (later : s.epoch < newEpoch) (issued : ∀ e n j p, s.sent e n j p → e ≤ s.epoch) :
    Evidence ⟨newEpoch,t,s.sent,fun _ _ _ => False⟩ := by
  refine ⟨?_,by simp⟩
  intro n j p v
  have := issued newEpoch n j p v
  omega

/-- A follower's local certificate produces exactly the same external
    trace refinement as coordinator completion, for genuine read/RMW histories. -/
theorem publish_refines {s : Wire N Nat} {req book h}
    (e : Evidence s) (m : Client.Matches o req ⟨s.core,book⟩ h) (n : N)
    (cert : ∀ j, s.inbox n j (s.core.tip n)) :
    ∃ k, Client.Matches o req ⟨finish s.core n,book⟩ k ∧
      Client.Atomic req (Client.abs ⟨s.core,book⟩ h) none
                        (Client.abs ⟨finish s.core n,book⟩ k) :=
  Client.simulation m (.finish _ n (fun j => e.2 n j _ (cert j)))

end Hermes.O3
