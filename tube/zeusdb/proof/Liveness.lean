import Std
namespace Zeus.Progress

inductive Work where
  | expire | seal (disk : Nat) | fetch (disk : Nat) | manifest | openMember (member : Nat)
  | request (q : Nat)
  | freeze (q member : Nat)
  | inv (q origin slot member : Nat)
  | ack (q origin slot member : Nat)
  | publish (q origin slot : Nat)
  | val (q origin slot member : Nat)
  | receipt (q origin slot member : Nat)
  | retire (q origin slot : Nat)
  | freezeAck (q origin : Nat)
  | grant (q member : Nat)
  | turn (q : Nat)
  | release (q member : Nat)
  | pop (q : Nat)
  deriving DecidableEq, Repr
open Work

/-- Members and the finite stream tail for each origin at its freeze
    receipt. A tail includes any previous reserved write still in flight.
    q numbers admitted FIFO entries. Later entries need not be bounded. -/
structure Layout where
  tickets : Nat
  members : List Nat
  witnesses : List Nat
  authoritative : witnesses ≠ []
  tailLength : Nat → Nat → Nat
variable (l : Layout)
def prior (f : Nat → Work) : Nat → List Work
  | 0 => []
  | j+1 => [f j]

/-- A sufficient dependency set for each individual packet delivery or
    local action. A handler may have run before these facts all hold.
    Reserve-before-release and keep-processing-while-frozen are essential. -/
def needs : Work → List Work
  | .expire | .seal _ => []
  | .fetch d => [.expire,.seal d]
  | .manifest => l.witnesses.map .fetch
  | .openMember _ => [.manifest]
  | .request _ => l.members.map .openMember
  | .freeze q _ => .request q :: prior .pop q
  | .inv q o j n => prior (fun i => .inv q o i n) j
  | .ack q o j n => [.inv q o j n]
  | .publish q o j => (l.members.map fun n => .ack q o j n) ++ prior (.publish q o) j
  | .val q o j n => .publish q o j :: prior (fun i => .val q o i n) j
  | .receipt q o j n => [.val q o j n]
  | .retire q o j => (l.members.map fun n => .receipt q o j n) ++ prior (.retire q o) j
  | .freezeAck q o => .freeze q o :: prior (.retire q o) (l.tailLength q o)
  | .grant q _ => l.members.map (.freezeAck q)
  | .turn q => l.members.map (.grant q)
  | .release q _ => [.turn q]
  | .pop q => l.members.map (.release q)

/-- Only real members, admitted tickets and already issued slots
    participate in the fairness assumption. tickets covers the finite
    prefix through the client of interest. -/
def inScope : Work → Prop
  | .expire | .manifest => True
  | .seal d | .fetch d => d ∈ l.witnesses
  | .openMember n => n ∈ l.members
  | .request q | .turn q | .pop q => q < l.tickets
  | .freeze q n | .freezeAck q n | .grant q n | .release q n => q < l.tickets ∧ n ∈ l.members
  | .inv q o j n | .ack q o j n | .val q o j n | .receipt q o j n =>
      q < l.tickets ∧ o ∈ l.members ∧ j < l.tailLength q o ∧ n ∈ l.members
  | .publish q o j | .retire q o j => q < l.tickets ∧ o ∈ l.members ∧ j < l.tailLength q o

/-- Fairness concerns an individual packet/local dispatch while all
    enabling facts persist. One delivery suffices for the progress proof;
    repeated lost, duplicate and reordered packets can stutter. -/
structure Network (l : Layout) where
  doneAt : Work → Nat → Prop
  dispatch : Work → Nat → Prop
  keep : ∀ e t u, t ≤ u → doneAt e t → doneAt e u
  fair : ∀ e t, inScope l e → (∀ u, t ≤ u → (∀ d ∈ needs l e, doneAt d u) ∧ ¬ doneAt e u) →
      ∃ u, t ≤ u ∧ dispatch e u
  handle : ∀ e t, dispatch e t → (∀ d ∈ needs l e, doneAt d t) → doneAt e (t+1)

variable {l} (r : Network l)
def Eventually (w : Work) := ∃ t, r.doneAt w t

private theorem together (ds : List Work) (h : ∀ d ∈ ds, Eventually r d) :
    ∃ t, ∀ u, t ≤ u → ∀ d ∈ ds, r.doneAt d u := by
  induction ds with
  | nil => exact ⟨0,by simp⟩
  | cons x xs ih =>
    obtain ⟨t,hx⟩ := h x (by simp)
    obtain ⟨v,hv⟩ := ih (by intro d hd; exact h _ (List.mem_cons_of_mem _ hd))
    refine ⟨max t v,?_⟩
    intro u hu d hd
    rcases List.mem_cons.mp hd with he | he
    · subst d
      exact r.keep _ t u (by omega) hx
    · exact hv u (by omega) d he

private theorem deliver (w : Work) (deps : ∀ d ∈ needs l w, Eventually r d)
    (scope : inScope l w := by first | trivial | solve_by_elim | (simp only [inScope]; repeat' constructor <;> first | assumption | omega)) : Eventually r w := by
  apply Classical.byContradiction
  intro never
  obtain ⟨t,ready⟩ := together r _ deps
  obtain ⟨u,hu,dispatch⟩ := r.fair w t scope (by
    intro u hu
    exact ⟨ready u hu,fun h => never ⟨u,h⟩⟩)
  exact never ⟨u+1,r.handle w u dispatch (ready u hu)⟩

theorem recovery (n : Nat) (member : n ∈ l.members) : Eventually r (.openMember n) := by
  have he : Eventually r .expire := deliver r _ (by simp [needs])
  have hs d (hd : d ∈ l.witnesses) : Eventually r (.seal d) :=
    deliver r _ (by simp [needs])
  have hf d (hd : d ∈ l.witnesses) : Eventually r (.fetch d) :=
    deliver r _ (by simpa [needs] using And.intro he (hs d hd))
  have hm : Eventually r .manifest := deliver r _ (by simpa [needs] using hf)
  exact deliver r _ (by simpa [needs] using hm)

private theorem req (q : Nat) (ticket : q < l.tickets) : Eventually r (.request q) := by
  exact deliver r _ (by simpa [needs] using fun n (hn : n ∈ l.members) => recovery r n hn)

structure SlotDone (r : Network l) (q o j : Nat) : Prop where
  inv : ∀ n ∈ l.members, Eventually r (.inv q o j n)
  publish : Eventually r (.publish q o j)
  val : ∀ n ∈ l.members, Eventually r (.val q o j n)
  retire : Eventually r (.retire q o j)

theorem reliable_commit {q o : Nat} (ticket : q < l.tickets) (origin : o ∈ l.members) (j : Nat) (issued : j < l.tailLength q o) :
    SlotDone r q o j := by
  induction j with
  | zero =>
    have inv n (member : n ∈ l.members) : Eventually r (.inv q o 0 n) := deliver r _ (by simp [needs,prior])
    have ack n (member : n ∈ l.members) : Eventually r (.ack q o 0 n) := deliver r _ (by simpa [needs] using inv n member)
    have pub : Eventually r (.publish q o 0) := deliver r _ (by simpa [needs,prior] using fun n (hn : n ∈ l.members) => ack n hn)
    have vals n (member : n ∈ l.members) : Eventually r (.val q o 0 n) := deliver r _ (by simpa [needs,prior])
    have rc n (member : n ∈ l.members) : Eventually r (.receipt q o 0 n) := deliver r _ (by simpa [needs] using vals n member)
    exact ⟨inv,pub,vals,deliver r _ (by simpa [needs,prior] using fun n (hn : n ∈ l.members) => rc n hn)⟩
  | succ j ih =>
    have inv n (member : n ∈ l.members) : Eventually r (.inv q o (j+1) n) := deliver r _ (by simpa [needs,prior] using (ih (by omega)).inv n member)
    have ack n (member : n ∈ l.members) : Eventually r (.ack q o (j+1) n) := deliver r _ (by simpa [needs] using inv n member)
    have pub : Eventually r (.publish q o (j+1)) := deliver r _ (by
      intro d hd
      simp [needs,prior] at hd
      rcases hd with ⟨n,hn,rfl⟩ | rfl
      · exact ack n hn
      · exact (ih (by omega)).publish)
    have vals n (member : n ∈ l.members) : Eventually r (.val q o (j+1) n) := deliver r _ (by simpa [needs,prior] using And.intro pub ((ih (by omega)).val n member))
    have rc n (member : n ∈ l.members) : Eventually r (.receipt q o (j+1) n) := deliver r _ (by simpa [needs] using vals n member)
    exact ⟨inv,pub,vals,deliver r _ (by
      intro d hd
      simp [needs,prior] at hd
      rcases hd with ⟨n,hn,rfl⟩ | rfl
      · exact rc n hn
      · exact (ih (by omega)).retire)⟩

private theorem transfer {q : Nat} (ticket : q < l.tickets) (freeze : ∀ n ∈ l.members, Eventually r (.freeze q n)) :
    Eventually r (.turn q) ∧ Eventually r (.pop q) := by
  have vote n (hn : n ∈ l.members) : Eventually r (.freezeAck q n) := by
    apply deliver r _ _ (by exact ⟨ticket,hn⟩)
    cases h : l.tailLength q n with
    | zero => simpa [needs,prior,h] using freeze n hn
    | succ j => simpa [needs,prior,h] using And.intro (freeze n hn) (reliable_commit r ticket hn j (by omega)).retire
  have grant n (member : n ∈ l.members) : Eventually r (.grant q n) := deliver r _ (by simpa [needs] using fun n (hn : n ∈ l.members) => vote n hn)
  have turn : Eventually r (.turn q) := deliver r _ (by simpa [needs] using fun n (hn : n ∈ l.members) => grant n hn)
  have release n (member : n ∈ l.members) : Eventually r (.release q n) := deliver r _ (by simpa [needs])
  exact ⟨turn,deliver r _ (by simpa [needs] using fun n (hn : n ∈ l.members) => release n hn)⟩

/-- For each fixed FIFO ticket, even with an unbounded stream of later
    competitors, both the reserved invocation and the release occur. -/
theorem fifo_live (q : Nat) (ticket : q < l.tickets) : Eventually r (.turn q) ∧ Eventually r (.pop q) := by
  induction q with
  | zero => exact transfer r ticket (fun _ hn => deliver r _ (by simpa [needs,prior] using req r 0 ticket))
  | succ q ih => exact transfer r ticket (fun _ hn => deliver r _
      (by simpa [needs,prior] using And.intro (req r (q+1) ticket) (ih (by omega)).2))

end Zeus.Progress
