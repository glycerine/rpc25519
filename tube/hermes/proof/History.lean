import Replica

/- Forward simulation of observable traces. IDs describe immutable requests.
   A client may retry an outstanding update at several peers. Only the
   matching external return closes its invocation. Log lists are newest first. -/
namespace Hermes.Client
open Hermes

inductive Op
  | read
  | put (v : Nat)
  | add (v : Nat)
  | modify (f : Nat → Nat)
  | cas (expected replacement : Nat)

structure Result where
  before : Nat
  swapped : Bool
  deriving DecidableEq

def applyOp (op : Op) (v : Nat) : Nat × Result :=
  match op with
  | .read => (v,⟨v,false⟩)
  | .put w => (w,⟨v,false⟩)
  | .modify f => (f v,⟨v,false⟩)
  | .add d => (v+d,⟨v,false⟩)
  | .cas k w => if v=k then (w,⟨v,true⟩) else (v,⟨v,false⟩)

abbrev Log := List Nat
def value (req : Nat → Op) : Log → Nat
  | [] => 0
  | i :: l => (applyOp (req i) (value req l)).1

def receipt (req : Nat → Op) (id : Nat) : Log → Option Result
  | [] => none
  | i :: l => if i=id then some (applyOp (req i) (value req l)).2 else receipt req id l

inductive Event
  | invoke (id : Nat)
  | ret (id : Nat) (result : Result)
  deriving DecidableEq

structure Book where
  called : Nat → Prop
  returned : Nat → Prop

def emptyBook : Book := ⟨fun _ => False, fun _ => False⟩
def call (b : Book) (i : Nat) : Book := {b with called := fun j => j=i ∨ b.called j}
def reply (b : Book) (i : Nat) : Book := {b with returned := fun j => j=i ∨ b.returned j}

structure Abstract where
  log : Log
  book : Book

/-- Legal sequential witness with internal linearization points and visible
    invocation/response events. A Valid read samples at its response, or
    equivalently at response creation if delivery is delayed. -/
inductive Atomic (req : Nat → Op) : Abstract → Option Event → Abstract → Prop
  | idle s : Atomic req s none s
  | call s i : ¬s.book.called i →
      Atomic req s (.some (.invoke i)) ⟨s.log,Client.call s.book i⟩
  | apply s i : s.book.called i → ¬s.book.returned i → i ∉ s.log → req i ≠ .read →
      Atomic req s none ⟨i :: s.log,s.book⟩
  | result s i r : s.book.called i → ¬s.book.returned i → receipt req i s.log=some r →
      Atomic req s (.some (.ret i r)) ⟨s.log,reply s.book i⟩
  | read s i : req i=.read → s.book.called i → ¬s.book.returned i →
      Atomic req s (.some (.ret i ⟨value req s.log,false⟩)) ⟨s.log,reply s.book i⟩

variable {N : Type} [DecidableEq N]
structure Concrete (N : Type) where
  nodes : State N Nat
  book : Book

inductive Local (o : Nat → N) (req : Nat → Op) : Concrete N → Option Event → Concrete N → Prop
  | call s i : ¬s.book.called i → Local o req s (.some (.invoke i)) ⟨s.nodes,Client.call s.book i⟩
  | start s j p i : s.book.called i → req i ≠ .read → i ∉ s.nodes.image (s.nodes.tip j) →
      s.nodes.valid j=true → s.nodes.tip j < p → o p=j →
      Local o req s none ⟨propose s.nodes j p i,s.book⟩
  | inv s j p : s.nodes.issued p → s.nodes.tip j ≤ p →
      Local o req s none ⟨accept s.nodes j p,s.book⟩
  | finish s j : (∀ k, s.nodes.ack k (s.nodes.tip j)) →
      Local o req s none ⟨Hermes.finish s.nodes j,s.book⟩
  | val s j : s.nodes.valMsg (s.nodes.tip j) → Local o req s none ⟨validate s.nodes j,s.book⟩
  | result s j i r : s.nodes.valid j=true → s.book.called i → ¬s.book.returned i →
      receipt req i (s.nodes.image (s.nodes.tip j))=some r →
      Local o req s (.some (.ret i r)) ⟨s.nodes,reply s.book i⟩
  | read s j i : s.nodes.valid j=true → req i=.read → s.book.called i → ¬s.book.returned i →
      Local o req s (.some (.ret i ⟨value req (s.nodes.image (s.nodes.tip j)),false⟩))
        ⟨s.nodes,reply s.book i⟩
  | idle s : Local o req s none s

structure Matches (o : Nat → N) (req : Nat → Op) (s : Concrete N) (h : Nat) : Prop where
  safe : Safe o s.nodes h
  pending : ∀ p, s.nodes.issued p → h < p → ∃ i, s.nodes.image p=i :: s.nodes.image h ∧
    s.book.called i ∧ req i ≠ .read ∧ i ∉ s.nodes.image h
  done : ∀ i, s.book.returned i → req i=.read ∨ i ∈ s.nodes.image h

def abs (s : Concrete N) (h : Nat) : Abstract := ⟨s.nodes.image h, s.book⟩

private theorem receipt_mem {req l i r} (someR : receipt req i l=some r) : i ∈ l := by
  induction l with
  | nil => simp [receipt] at someR
  | cons x xs ih =>
    by_cases e : x=i
    · simp [e]
    · exact List.mem_cons_of_mem _ (ih (by simpa [receipt,e] using someR))

theorem simulation {o req} {s t : Concrete N} {h ev} (m : Matches o req s h)
    (st : Local o req s ev t) :
    ∃ k, Matches o req t k ∧ Atomic req (abs s h) ev (abs t k) := by
  cases st with
  | idle => exact ⟨h,m,.idle _⟩
  | call i fresh =>
    refine ⟨h, ⟨m.safe, ?_, m.done⟩, .call _ i fresh⟩
    intro p hp gt
    obtain ⟨x,img,c,op,miss⟩ := m.pending p hp gt
    exact ⟨x,img,Or.inr c,op,miss⟩
  | inv j p issued ge =>
    exact ⟨h,⟨accept_safe m.safe j p ge issued,m.pending,m.done⟩,.idle _⟩
  | val j msg =>
    have e := Nat.le_antisymm (m.safe.published _ msg) (m.safe.floor j)
    refine ⟨h,⟨{ m.safe with readable := ?_ },m.pending,m.done⟩,.idle _⟩
    intro i hv
    by_cases eqn : i=j
    · simpa [validate,eqn] using e
    · exact m.safe.readable _ (by simpa [validate,replace,eqn] using hv)
  | start j p i called op miss valid gt own =>
    have base := m.safe.readable j valid
    have ne : h ≠ p := by omega
    have root : (propose s.nodes j p i).image h=s.nodes.image h := by simp [propose,replace,ne]
    refine ⟨h, ⟨propose_safe m.safe j p i valid gt own,?_,?_⟩,?_⟩
    · intro q hq above
      rcases hq with rfl | prev
      · exact ⟨i,by simp [propose,replace,base,ne],called,op,by simpa [propose,replace,ne,base] using miss⟩
      · have other : q ≠ p := by
          intro eqn
          have := m.safe.ownerTip q prev
          rw [eqn,own] at this
          omega
        simpa [propose,replace,other,ne] using m.pending q prev above
    · intro x hx
      simpa [propose,replace,ne] using m.done x hx
    · simpa [abs,root] using Atomic.idle (req := req) (abs s h)
  | finish j votes =>
    let p := s.nodes.tip j
    have ge : h ≤ p := m.safe.floor j
    by_cases same : p=h
    · refine ⟨h,⟨{m.safe with readable := ?_, published := ?_},m.pending,m.done⟩,.idle _⟩
      · intro k hv
        by_cases e : k=j
        · simpa [Hermes.finish,p,e] using same
        · exact m.safe.readable _ (by simpa [Hermes.finish,replace,e] using hv)
      · intro k hk
        rcases hk with rfl | old
        · exact Nat.le_of_eq same
        · exact m.safe.published _ old
    · have gt : h < p := by omega
      obtain ⟨ceiling,atP⟩ := certificate m.safe gt votes
      obtain ⟨i,img,called,op,miss⟩ := m.pending p (m.safe.known j) gt
      have fresh : ¬s.book.returned i := fun hi => (m.done i hi).elim op miss
      have noAbove (q : Nat) (hq : s.nodes.issued q) (b : p < q) : False := by
        have := ceiling q hq
        omega
      refine ⟨p,⟨⟨fun k => Nat.le_of_eq (atP k).symm,fun k _ => atP k,
        m.safe.known,m.safe.ownerTip,m.safe.voted,fun q hq b => (noAbove q hq b).elim,
        ?_,fun q hq b => (noAbove q hq b).elim⟩,fun q hq b => (noAbove q hq b).elim,?_⟩,?_⟩
      · intro k hk
        rcases hk with rfl | old
        · exact Nat.le_refl _
        · exact Nat.le_trans (m.safe.published _ old) ge
      · intro k hk
        simpa [Hermes.finish,img] using (m.done k hk).imp_right (List.mem_cons_of_mem i)
      · simpa [abs,Hermes.finish,img] using Atomic.apply (req := req) (abs s h) i called fresh miss op
  | result j i r valid called waiting got =>
    rw [m.safe.readable j valid] at got
    refine ⟨h,⟨m.safe,m.pending,?_⟩,.result _ i r called waiting got⟩
    intro k hk
    rcases hk with rfl | old
    · exact Or.inr (receipt_mem got)
    · exact m.done k old
  | read j i valid op called waiting =>
    rw [m.safe.readable j valid]
    refine ⟨h,⟨m.safe,m.pending,?_⟩,.read _ i op called waiting⟩
    intro k hk
    rcases hk with rfl | old
    · exact Or.inl op
    · exact m.done k old

/-- The log is a specification witness. The concrete register retains only
    its materialized value, its revision and the reply at its head. -/
structure Head where
  val : Nat
  revision : Nat
  last : Option (Nat × Result)
  deriving DecidableEq

def compact (req : Nat → Op) : Log → Head
  | [] => ⟨0, 0, none⟩
  | id :: prior =>
    let (v, r) := applyOp (req id) (value req prior)
    ⟨v, prior.length + 1, some (id, r)⟩

def advance (req : Nat → Op) (id : Nat) (h : Head) : Head :=
  let (v, r) := applyOp (req id) h.val
  ⟨v, h.revision + 1, some (id, r)⟩

theorem compact_successor (req : Nat → Op) (id : Nat) (prior : Log) :
    advance req id (compact req prior) = compact req (id :: prior) := by
  cases prior <;> rfl

/-- winner b names the unique certified successor of base revision b.
    An invocation can change its base only after learning a different ID
    occupies that slot. A timeout or a later revision supplies no such proof. -/
inductive Attempts (winner : Nat → Nat) (id : Nat) : Nat → List Nat → Prop
  | start (base) : Attempts winner id base []
  | rebase {base retired} (next) : Attempts winner id base retired →
      winner base ≠ id → Attempts winner id next (base :: retired)

theorem only_current_base_can_win {winner id base retired}
    (attempts : Attempts winner id base retired) {b}
    (issued : b ∈ base :: retired) (won : winner b = id) : b = base := by
  induction attempts with
  | start => simpa using issued
  | rebase next _ lost ih =>
    rcases List.mem_cons.mp issued with eq | older
    · exact eq
    · exact False.elim (lost ((ih older) ▸ won))

end Hermes.Client

namespace Hermes.Client
open Hermes
variable {N M : Type}

theorem boot (o : Nat → N) (req : Nat → Op) :
    Matches o req ⟨initial [],emptyBook⟩ 0 := by
  constructor
  · exact initial_safe _ _
  · simp [initial]
  · simp [emptyBook]

/-- Install the one checkpoint chosen for the view (the accepted state of a
    sealed member, selected as a function of the members' reports). At this
    boundary all old readers have sealed or timed out. Peers that install
    late take no local steps before receiving the checkpoint. -/
theorem migrate {o req} {s : Concrete N} {h} (m : Matches o req s h)
    (d : N) (newOwner : Nat → M) :
    let dest : Concrete M := ⟨initial (s.nodes.image (s.nodes.tip d)),s.book⟩
    Matches newOwner req dest 0 ∧ Atomic req (abs s h) none (abs dest 0) := by
  dsimp only
  have ge := m.safe.floor d
  by_cases eqn : s.nodes.tip d=h
  · constructor
    · constructor
      · exact initial_safe _ _
      · simp [initial]
      · simpa [initial,eqn] using m.done
    · simpa [abs,initial,eqn] using Atomic.idle (req := req) (abs s h)
  · obtain ⟨i,img,called,op,miss⟩ := m.pending _ (m.safe.known d) (by omega)
    constructor
    · constructor
      · exact initial_safe _ _
      · simp [initial]
      · intro k hk
        simpa [initial,img] using (m.done k hk).imp_right (List.mem_cons_of_mem i)
    · simpa [abs,initial,img] using Atomic.apply (req := req) (abs s h) i called
        (fun returned => (m.done i returned).elim op miss) miss op

/-- Histories of a deployment with arbitrarily many views. Membership
    cardinality may shrink or grow at each successful handoff. -/
structure View where
  size : Nat
  owner : Nat → Fin size
  state : Concrete (Fin size)

inductive Transition (req : Nat → Op) : View → Option Event → View → Prop
  | localStep (n o s t ev) : Local o req s ev t →
      Transition req ⟨n,o,s⟩ ev ⟨n,o,t⟩
  | install (n o s d n' o') : Transition req ⟨n,o,s⟩ none
      ⟨n',o',⟨initial (s.nodes.image (s.nodes.tip d)),s.book⟩⟩

inductive Trace {S : Type} (step : S → Option Event → S → Prop) : S → List Event → S → Prop
  | nil s : Trace step s [] s
  | step s t u ev es : step s ev t → Trace step t es u →
      Trace step s (ev.toList ++ es) u

theorem linearizable_from {req s t es} (exec : Trace (Transition req) s es t) :
    ∀ h, Matches s.owner req s.state h → ∃ k, Matches t.owner req t.state k ∧
      Trace (Atomic req) (abs s.state h) es (abs t.state k) := by
  induction exec with
  | nil => exact fun h m => ⟨h,m,.nil _⟩
  | step _ _ _ _ _ first _ ih =>
    intro h m
    cases first with
    | localStep _ _ _ _ _ action =>
      obtain ⟨k,mk,a⟩ := simulation m action
      obtain ⟨last,ml,rest⟩ := ih k mk
      exact ⟨last,ml,.step _ _ _ _ _ a rest⟩
    | install _ _ _ d _ o' =>
      obtain ⟨mk,a⟩ := migrate m d o'
      obtain ⟨last,ml,rest⟩ := ih 0 mk
      exact ⟨last,ml,.step _ _ _ _ _ a rest⟩

theorem linearizable (n : Nat) (o : Nat → Fin n) (req : Nat → Op) {events last}
    (run : Trace (Transition req) ⟨n,o,⟨initial [],emptyBook⟩⟩ events last) :
    ∃ finish, Trace (Atomic req) ⟨[],emptyBook⟩ events finish := by
  obtain ⟨k,_,witness⟩ := linearizable_from run 0 (boot o req)
  exact ⟨_,witness⟩

end Hermes.Client

namespace Hermes.Client
open Hermes

/-- Observable replies may be delayed past later calls and other replies.
    Keep only the response ultimately delivered for each logical invocation;
    an undelivered copy can stutter indefinitely. Matching immutable retry
    results can be retransmitted from this buffer. -/
abbrev Outbox := Nat → Option Result

inductive Buffered {S : Type} (step : S → Option Event → S → Prop) :
    S × Outbox → Option Event → S × Outbox → Prop
  | internal b s t : step s none t → Buffered step (s,b) none (t,b)
  | invoke b s t i : step s (some (.invoke i)) t → Buffered step (s,b) (some (.invoke i)) (t,b)
  | sample b s t i r : step s (some (.ret i r)) t →
      Buffered step (s,b) none (t, replace b i (some r))
  | deliver b s i r : b i=some r → Buffered step (s,b) (some (.ret i r)) (s,replace b i none)

private theorem one {req s ev t h} (st : Transition req s ev t) (m : Matches s.owner req s.state h) :
    ∃ k, Matches t.owner req t.state k ∧ Atomic req (abs s.state h) ev (abs t.state k) := by
  cases st with
  | localStep _ _ _ _ _ action => exact simulation m action
  | install _ _ _ d _ o' => exact ⟨0,migrate m d o'⟩

private theorem buffered_from {req s t es} (run : Trace (Buffered (Transition req)) s es t) :
    ∀ h, Matches s.1.owner req s.1.state h →
    ∃ k, Matches t.1.owner req t.1.state k ∧
      Trace (Buffered (Atomic req)) (abs s.1.state h,s.2) es (abs t.1.state k,t.2) := by
  induction run with
  | nil => exact fun h m => ⟨h,m,.nil _⟩
  | step _ _ _ _ _ first _ ih =>
    intro h m
    cases first with
    | internal _ _ _ st =>
      obtain ⟨k,mk,a⟩ := one st m
      obtain ⟨last,ml,rest⟩ := ih k mk
      exact ⟨last,ml,.step _ _ _ _ _ (.internal _ _ _ a) rest⟩
    | invoke _ _ _ _ st =>
      obtain ⟨k,mk,a⟩ := one st m
      obtain ⟨last,ml,rest⟩ := ih k mk
      exact ⟨last,ml,.step _ _ _ _ _ (.invoke _ _ _ _ a) rest⟩
    | sample _ _ _ _ _ st =>
      obtain ⟨k,mk,a⟩ := one st m
      obtain ⟨last,ml,rest⟩ := ih k mk
      exact ⟨last,ml,.step _ _ _ _ _ (.sample _ _ _ _ _ a) rest⟩
    | deliver _ _ _ _ got =>
      obtain ⟨last,ml,rest⟩ := ih h m
      exact ⟨last,ml,.step _ _ _ _ _ (.deliver _ _ _ _ got) rest⟩

theorem network_linearizable (n : Nat) (o : Nat → Fin n) (req : Nat → Op) {events last}
    (exec : Trace (Buffered (Transition req))
        (⟨n,o,⟨initial [],emptyBook⟩⟩,fun _ => none) events last) :
    ∃ finish, Trace (Buffered (Atomic req)) (⟨[],emptyBook⟩,fun _ => none) events finish := by
  obtain ⟨k,_,witness⟩ := buffered_from exec 0 (boot o req)
  exact ⟨_,witness⟩

end Hermes.Client
