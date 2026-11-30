import Std

/- One key in one activated view. INV, ACK and VAL can be delivered any
   number of times after send. Dropping an individual copy stutters.
   A replica compares tags and checks its own collected ACKs. The proof's
   variable head never appears in a replica handler. -/
namespace Hermes

abbrev replace {α : Type} {β : Type} [DecidableEq α]
    (f : α → β) (i : α) (v : β) := fun j => if j = i then v else f j

structure State (N Cmd : Type) where
  tip : N → Nat
  valid : N → Bool
  issued : Nat → Prop
  ack : N → Nat → Prop
  valMsg : Nat → Prop
  -- Immutable INV payload, in reverse execution order. Implementations may
  -- transfer the equivalent state image with receipts.
  image : Nat → List Cmd

variable {N Cmd : Type} [DecidableEq N]

def initial (xs : List Cmd) : State N Cmd where
  tip := fun _ => 0
  valid := fun _ => true
  issued := (· = 0)
  ack := fun _ _ => False
  valMsg := (· = 0)
  image := fun _ => xs

def accept (s : State N Cmd) (i : N) (p : Nat) : State N Cmd :=
  { s with tip := replace s.tip i p,
           valid := replace s.valid i (s.valid i && decide (p = s.tip i)),
           ack := fun j k => (j = i ∧ k = p) ∨ s.ack j k }

def propose (s : State N Cmd) (i : N) (p : Nat) (x : Cmd) : State N Cmd :=
  { accept s i p with issued := fun k => k = p ∨ s.issued k,
                      image := replace s.image p (x :: s.image (s.tip i)) }

def finish (s : State N Cmd) (i : N) : State N Cmd :=
  { s with valid := replace s.valid i true,
           valMsg := fun k => k = s.tip i ∨ s.valMsg k }

def validate (s : State N Cmd) (i : N) : State N Cmd :=
  { s with valid := replace s.valid i true }

/-- The unforgeable origin owns its tag namespace. Local monotonicity plus
    the owner invariant below derive freshness without a global guard. -/
inductive Step (owner : Nat → N) : State N Cmd → State N Cmd → Prop
  | propose (s) (i) (p) (x) : s.valid i = true → s.tip i < p → owner p = i →
      Step owner s (Hermes.propose s i p x)
  | inv (s) (i) (p) : s.issued p → s.tip i ≤ p → Step owner s (accept s i p)
  | finish (s) (i) : (∀ j, s.ack j (s.tip i)) → Step owner s (Hermes.finish s i)
  | val (s) (i) : s.valMsg (s.tip i) → Step owner s (validate s i)
  | idle (s) : Step owner s s

structure Safe (owner : Nat → N) (s : State N Cmd) (head : Nat) : Prop where
  floor : ∀ i, head ≤ s.tip i
  readable : ∀ i, s.valid i = true → s.tip i = head
  known : ∀ i, s.issued (s.tip i)
  ownerTip : ∀ p, s.issued p → p ≤ s.tip (owner p)
  voted : ∀ i k, s.ack i k → k ≤ s.tip i
  blocker : ∀ p, s.issued p → head < p → ∀ k, head < k → s.ack (owner p) k → p ≤ k
  published : ∀ p, s.valMsg p → p ≤ head
  successor : ∀ p, s.issued p → head < p → ∃ x, s.image p = x :: s.image head

omit [DecidableEq N] in
theorem initial_safe (o : Nat → N) (xs : List Cmd) : Safe o (initial xs) 0 := by
  constructor <;> simp [initial]

omit [DecidableEq N] in
/-- Every competing candidate has a voter that could never have ACKed a
    smaller sibling. Thus a certificate pins the exact payload everywhere. -/
theorem certificate {o : Nat → N} {s : State N Cmd} {h p : Nat}
    (a : Safe o s h) (hp : h < p) (votes : ∀ i, s.ack i p) :
    (∀ q, s.issued q → q ≤ p) ∧ (∀ i, s.tip i = p) := by
  have ceiling : ∀ q, s.issued q → q ≤ p := by
    intro q hq
    by_cases above : h < q
    · exact a.blocker q hq above p hp (votes _)
    · omega
  exact ⟨ceiling, fun i => Nat.le_antisymm (ceiling _ (a.known i)) (a.voted i p (votes i))⟩

theorem accept_safe {o : Nat → N} {s : State N Cmd} {h : Nat}
    (a : Safe o s h) (i : N) (p : Nat) (ge : s.tip i ≤ p)
    (known : s.issued p) : Safe o (accept s i p) h := by
  have grows (j : N) : s.tip j ≤ (accept s i p).tip j := by
    by_cases e : j = i <;> simp_all [accept, replace]
  constructor
  · exact fun j => Nat.le_trans (a.floor j) (grows j)
  · intro j hj
    by_cases e : j = i
    · subst j
      simp [accept, replace] at hj ⊢
      exact hj.2.trans (a.readable i hj.1)
    · simpa [accept, replace, e] using a.readable j (by simpa [accept, replace, e] using hj)
  · intro j
    by_cases e : j = i <;> simp_all [accept, replace, a.known]
  · exact fun q hq => Nat.le_trans (a.ownerTip q hq) (grows _)
  · intro j k hk
    rcases hk with ⟨rfl, rfl⟩ | old
    · simp [accept, replace]
    · exact Nat.le_trans (a.voted _ _ old) (grows _)
  · intro q hq above k hk vote
    rcases vote with ⟨e, rfl⟩ | old
    · have := a.ownerTip q hq
      rw [e] at this
      omega
    · exact a.blocker q hq above k hk old
  · exact a.published
  · exact a.successor

theorem propose_safe {o : Nat → N} {s : State N Cmd} {h : Nat}
    (a : Safe o s h) (i : N) (p : Nat) (x : Cmd) (ready : s.valid i = true)
    (gt : s.tip i < p) (own : o p = i) : Safe o (propose s i p x) h := by
  have base := a.readable i ready
  have fresh : ¬ s.issued p := by
    intro yes
    have bound := a.ownerTip p yes
    rw [own] at bound
    omega
  have ge : h < p := by omega
  have grows (j : N) : s.tip j ≤ (propose s i p x).tip j := by
    by_cases e : j = i <;> simp_all [propose, accept, replace] <;> omega
  constructor
  · exact fun j => Nat.le_trans (a.floor j) (grows j)
  · intro j hj
    by_cases e : j = i
    · subst j
      simp [propose, accept, replace, Nat.ne_of_gt gt] at hj
    · simpa [propose, accept, replace, e] using a.readable j (by simpa [propose, accept, replace, e] using hj)
  · intro j
    by_cases e : j = i <;> simp_all [propose, accept, replace, a.known]
  · intro q hq
    rcases hq with rfl | old
    · simp [propose, accept, replace, own]
    · exact Nat.le_trans (a.ownerTip q old) (grows _)
  · intro j k hk
    rcases hk with ⟨rfl, rfl⟩ | old
    · simp [propose, accept, replace]
    · exact Nat.le_trans (a.voted _ _ old) (grows _)
  · intro q hq above k hk vote
    rcases vote with ⟨e, rfl⟩ | oldVote
    · rcases hq with rfl | old
      · exact Nat.le_refl _
      · have bound := a.ownerTip q old
        rw [e] at bound
        omega
    · rcases hq with rfl | old
      · have bound := a.voted _ _ oldVote
        rw [own] at bound
        omega
      · exact a.blocker q old above k hk oldVote
  · exact a.published
  · intro q hq above
    have ne : h ≠ p := Nat.ne_of_lt ge
    rcases hq with rfl | old
    · exact ⟨x, by simp [propose, replace, base, ne]⟩
    · have eqn : q ≠ p := fun e => fresh (e ▸ old)
      simpa [propose, replace, eqn, ne] using a.successor q old above

/-- A forward simulation. One local transition stutters or appends exactly
    one submitted command to the abstract sequential register history. -/
theorem refinement {o : Nat → N} {s t : State N Cmd} {h : Nat}
    (a : Safe o s h) (step : Step o s t) :
    ∃ b, Safe o t b ∧ (t.image b = s.image h ∨ ∃ x, t.image b = x :: s.image h) := by
  cases step with
  | idle => exact ⟨h, a, Or.inl rfl⟩
  | inv i p known ge => exact ⟨h, accept_safe a i p ge known, Or.inl rfl⟩
  | propose i p x valid gt own =>
    exact ⟨h, propose_safe a i p x valid gt own, Or.inl (by
      have := a.floor i
      simp [Hermes.propose, replace, show h ≠ p by omega])⟩
  | val i msg =>
    have eqn := Nat.le_antisymm (a.published _ msg) (a.floor i)
    refine ⟨h, { a with readable := ?_ }, Or.inl rfl⟩
    intro j hj
    by_cases e : j = i
    · simpa [validate, e] using eqn
    · exact a.readable _ (by simpa [validate, replace, e] using hj)
  | finish i votes =>
    let b := s.tip i
    have ge : h ≤ b := a.floor i
    by_cases same : b = h
    · refine ⟨h, { a with readable := ?_, published := ?_ }, Or.inl rfl⟩
      · intro j hj
        by_cases e : j = i
        · simpa [Hermes.finish, b, e] using same
        · exact a.readable _ (by simpa [Hermes.finish, replace, e] using hj)
      · intro p hp
        rcases hp with rfl | old
        · exact Nat.le_of_eq same
        · exact a.published _ old
    · have above : h < b := by omega
      obtain ⟨ceiling, allAt⟩ := certificate a above votes
      refine ⟨b, ?_, Or.inr (a.successor b (a.known i) above)⟩
      constructor
      · exact fun j => Nat.le_of_eq (allAt j).symm
      · exact fun j _ => allAt j
      · exact a.known
      · exact a.ownerTip
      · exact a.voted
      · intro q hq gt
        exact False.elim ((Nat.not_lt_of_ge (ceiling q hq)) gt)
      · intro p hp
        rcases hp with rfl | old
        · exact Nat.le_refl _
        · exact Nat.le_trans (a.published _ old) ge
      · intro q hq gt
        exact False.elim ((Nat.not_lt_of_ge (ceiling q hq)) gt)

end Hermes

namespace Hermes
variable {N M Cmd : Type}

/-- A sealed donor contains every published operation. At most one
    additional submitted command can become visible at activation. -/
theorem handoff {o : Nat → N} {s : State N Cmd} {h : Nat} (a : Safe o s h)
    (d : N) (newOwner : Nat → M) :
    Safe newOwner (initial (s.image (s.tip d))) 0 ∧
    (s.image (s.tip d) = s.image h ∨ ∃ x, s.image (s.tip d) = x :: s.image h) := by
  refine ⟨initial_safe _ _, ?_⟩
  by_cases same : s.tip d = h
  · exact Or.inl (congrArg _ same)
  · have floor := a.floor d
    exact Or.inr (a.successor _ (a.known d) (by omega))

/-- The receiver subtracts uncertainty before serving. A newer RM
    snapshot's issuer deadline bounds all deadlines in the source view.
    Activation waits until that sampled deadline plus uncertainty.
    Instants and clocks here use a common time unit. -/
theorem fenced {serve activate reader installer drift grant cap : Int}
    (readerBound : serve - drift ≤ reader) (installerBound : installer ≤ activate + drift)
    (lease : reader < grant - drift) (issuer : grant ≤ cap)
    (barrier : cap + drift ≤ installer) : serve < activate := by omega

end Hermes

namespace Hermes

/-- Embed the Go (round, incarnation) pair in Nat by the incarnation's
    zero-based rank in the sorted roster. Zero is the activation tag.
    This supplies the owner namespace and bounded increment used by
    the safety and admission proofs. -/
theorem allocate_tag {size round old rank : Nat} (oldRank : old < size)
    (newRank : rank < size) :
    let prev := round*size + old
    let next := (round+1)*size + rank
    prev < next ∧ next ≤ prev + 2*size ∧ next % size = rank := by
  dsimp only
  constructor
  · rw [Nat.add_mul,Nat.one_mul]
    omega
  constructor
  · rw [Nat.add_mul,Nat.one_mul]
    omega
  · simp [Nat.add_mod,Nat.mod_eq_of_lt newRank]

end Hermes
