import Std

namespace Zeus
abbrev Key := Nat
abbrev Owner := Nat
abbrev Store (V : Type) := Key → V

/-- The evaluator only receives the declared projection. The patch covers
    the whole footprint, including read dependencies held by this owner. -/
structure Tx (V R : Type) where
  uses : Key → Bool
  eval : ((k : {k : Key // uses k = true}) → V) →
    R × ({k : Key // uses k = true} → V)

variable {V R : Type}
def result (t : Tx V R) (s : Store V) := t.eval (fun k => s k.val)
def applyTx (t : Tx V R) (s : Store V) : Store V := fun k =>
  if h : t.uses k = true then (result t s).2 ⟨k,h⟩ else s k

theorem result_local (t : Tx V R) {a b : Store V}
    (same : ∀ k, t.uses k = true → a k = b k) : result t a = result t b := by
  unfold result
  congr 1
  funext k
  exact same k k.property

theorem frame (t : Tx V R) (s : Store V) {k} (h : t.uses k = false) :
    applyTx t s k = s k := by simp [applyTx,h]

structure Epoch (V R : Type) where
  seed : Store V
  owner : Key → Owner
  program : Owner → Nat → Tx V R
  exclusive : ∀ o n k, (program o n).uses k = true → owner k = o

variable (e : Epoch V R)
def image (o : Owner) : Nat → Store V
  | 0 => e.seed
  | n+1 => applyTx (e.program o n) (image o n)

def stamp (o : Owner) : Nat → Key → Nat
  | 0, _ => 0
  | n+1, k => if (e.program o n).uses k then n+1 else stamp o n k

def mosaic (c : Owner → Nat) : Store V := fun k => image e (e.owner k) (c (e.owner k)) k
def bump (c : Owner → Nat) (o : Owner) := fun i => if i=o then c i+1 else c i
def receipt (o n : Nat) := (result (e.program o n) (image e o n)).1

theorem local_evaluation (c : Owner → Nat) (o : Owner) :
    result (e.program o (c o)) (mosaic e c) =
    result (e.program o (c o)) (image e o (c o)) := by
  apply result_local
  intro k use
  simp [mosaic,e.exclusive o (c o) k use]

/-- Publishing a prefix step in any pipeline refines one complete serial
    execution and returns exactly the reply buffered before replication. -/
theorem publication (c : Owner → Nat) (o : Owner) :
    mosaic e (bump c o) = applyTx (e.program o (c o)) (mosaic e c) ∧
    receipt e o (c o) = (result (e.program o (c o)) (mosaic e c)).1 := by
  have eqr := local_evaluation e c o
  refine ⟨?_, congrArg Prod.fst eqr.symm⟩
  funext k
  by_cases use : (e.program o (c o)).uses k = true
  · have own := e.exclusive o (c o) k use
    simp [mosaic,bump,own,image,applyTx,use,eqr]
  · by_cases own : e.owner k = o
    · simp [mosaic,bump,own,image,applyTx,use]
    · simp [mosaic,bump,own,applyTx,use]

/-- VAL records a published prefix. A speculative write above the
    published cut leaves a larger stamp and blocks the local read. -/
theorem unchanged_since (o k : Nat) {a b : Nat} (ab : a ≤ b)
    (clean : stamp e o b k ≤ a) : image e o b k = image e o a k := by
  induction b with
  | zero => have : a = 0 := by omega
            simp [this]
  | succ b ih =>
    by_cases eq : a=b+1
    · simp [eq]
    · have ab' : a ≤ b := by omega
      cases h : (e.program o b).uses k with
      | false => simp [image,frame _ _ h,ih ab' (by simpa [stamp,h] using clean)]
      | true => simp [stamp,h] at clean
                omega

theorem sample (accepted published validated : Owner → Nat) (keys : List Key)
    (installed : ∀ o, published o ≤ accepted o)
    (certified : ∀ o, validated o ≤ published o)
    (valid : ∀ k ∈ keys, stamp e (e.owner k) (accepted (e.owner k)) k ≤ validated (e.owner k)) :
    keys.map (mosaic e accepted) = keys.map (mosaic e published) := by
  apply List.map_congr_left
  intro k hk
  exact unchanged_since e _ k (installed _) (Nat.le_trans (valid k hk) (certified _))

inductive Event (V R : Type) where
  | write (tx : Tx V R) (reply : R)
  | read (keys : List Key) (reply : List V)

inductive Serial : Store V → List (Event V R) → Store V → Prop where
  | nil (s) : Serial s [] s
  | put (s : Store V) (tx : Tx V R) (xs : List (Event V R)) (tail : Serial (applyTx tx s) xs u) :
      Serial s (.write tx (result tx s).1 :: xs) u
  | get (s : Store V) (ks : List Key) (tail : Serial s xs u) :
      Serial s (.read ks (ks.map s) :: xs) u

/-- In physical event order append a write at publication, or a sample
    at its local event. Packet processing and response transport stutter. -/
inductive Observed (e : Epoch V R) : (Owner → Nat) → List (Event V R) → (Owner → Nat) → Prop where
  | nil (c) : Observed e c [] c
  | publish (c o) (tail : Observed e (bump c o) xs d) :
      Observed e c (.write (e.program o (c o)) (receipt e o (c o)) :: xs) d
  | sample (c a v : Owner → Nat) (ks : List Key)
      (installed : ∀ o, c o ≤ a o) (certified : ∀ o, v o ≤ c o)
      (valid : ∀ k ∈ ks, stamp e (e.owner k) (a (e.owner k)) k ≤ v (e.owner k))
      (tail : Observed e c xs d) : Observed e c (.read ks (ks.map (mosaic e a)) :: xs) d

theorem strict_serial {c d hist} (h : Observed e c hist d) :
    Serial (mosaic e c) hist (mosaic e d) := by
  induction h with
  | nil => exact .nil _
  | publish c o _ ih =>
    obtain ⟨step,reply⟩ := publication e c o
    rw [step] at ih
    rw [reply]
    exact .put _ _ _ ih
  | sample c a v ks hi hc hv _ ih =>
    rw [sample e a c v ks hi hc hv]
    exact .get _ _ ih

/-- Given any single donor's per-owner excess prefix lengths, enumerate
    exactly those pending transactions at the view boundary. -/
def adopt (e : Epoch V R) (c : Owner → Nat) : List Owner → List (Event V R) × (Owner → Nat)
  | [] => ([],c)
  | o::os =>
    let rest := adopt e (bump c o) os
    (.write (e.program o (c o)) (receipt e o (c o)) :: rest.1,rest.2)

theorem adoption (c : Owner → Nat) (os : List Owner) :
    Observed e c (adopt e c os).1 (adopt e c os).2 := by
  induction os generalizing c with
  | nil => exact .nil _
  | cons o os ih => exact .publish c o (ih _)

theorem adopted_count (c : Owner → Nat) (os : List Owner) (o : Owner) :
    (adopt e c os).2 o = c o + os.count o := by
  induction os generalizing c with
  | nil => simp [adopt]
  | cons i os ih =>
    change (adopt e (bump c i) os).2 o = _
    rw [ih,List.count_cons]
    by_cases h : i=o
    · subst i
      simp [bump]
      omega
    · have ne : o ≠ i := Ne.symm h
      simp [bump,h,ne]

theorem cutover_seed (c : Owner → Nat) (os : List Owner) (donor : Owner → Nat)
    (prefixes : ∀ o, donor o = c o + os.count o) :
    Serial (mosaic e c) (adopt e c os).1 (mosaic e donor) := by
  have eq : (adopt e c os).2 = donor := funext fun o => (adopted_count e c os o).trans (prefixes o).symm
  simpa [eq] using strict_serial e (adoption e c os)

/-- No outstanding old-view dependencies survive a drained ownership
    change; any choice of the new ownership function shares this seed. -/
theorem new_epoch : mosaic e (fun _ => 0) = e.seed := by rfl

/-- Extend the baseline to the pointwise maximum of the sealed reports.
    Full replication and contiguous receipts make this a union of whole
    transactions. A witness never loses an applied slot in this cut. -/
def merged (published : Owner → Nat) (witnesses : List (Owner → Nat)) (o : Owner) : Nat :=
  witnesses.foldr (fun w best => max (w o) best) (published o)

theorem preserves_baseline (p : Owner → Nat) (ws : List (Owner → Nat)) (o : Owner) :
    p o ≤ merged p ws o := by
  induction ws with
  | nil => exact Nat.le_refl _
  | cons w ws ih => exact Nat.le_trans ih (Nat.le_max_right _ _)

theorem preserves_witness (p : Owner → Nat) (ws : List (Owner → Nat)) (w : Owner → Nat)
    (hw : w ∈ ws) (o : Owner) : w o ≤ merged p ws o := by
  induction ws with
  | nil => simp at hw
  | cons x xs ih =>
    rcases List.mem_cons.mp hw with rfl | h
    · exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih h) (Nat.le_max_right _ _)

/-- A missing slot in the union has an identifiable witness with its
    whole R-INV. No witness could have retired that R-INV via R-VAL
    because the lagging baseline had never ACKed it. -/
theorem recoverable_slot (p base : Owner → Nat) (ws : List (Owner → Nat))
    (acked : ∀ o, p o ≤ base o) (o j : Nat)
    (missing : base o < j) (inCut : j ≤ merged p ws o) :
    ∃ w ∈ ws, p o < j ∧ j ≤ w o := by
  induction ws with
  | nil => simpa [merged] using (show False from by
             have h : j ≤ p o := inCut
             have := acked o
             omega)
  | cons x xs ih =>
    by_cases h : j ≤ x o
    · exact ⟨x,by simp,by have := acked o; omega,h⟩
    · have le : j ≤ max (x o) (merged p xs o) := inCut
      obtain ⟨w,hw,gt,wj⟩ := ih (by omega)
      exact ⟨w,List.mem_cons_of_mem _ hw,gt,wj⟩

def extensions (cs : List Owner) (p hi : Owner → Nat) : List Owner :=
  cs.flatMap fun o => List.replicate (hi o - p o) o

theorem extension_count (cs : List Owner) (p hi : Owner → Nat) (unique : cs.Nodup)
    (o : Owner) : (extensions cs p hi).count o = if o ∈ cs then hi o - p o else 0 := by
  induction cs with
  | nil => simp [extensions]
  | cons x xs ih =>
    obtain ⟨hn,ht⟩ := List.nodup_cons.mp unique
    change (List.replicate _ x ++ extensions xs p hi).count o = _
    rw [List.count_append,ih ht]
    by_cases h : x=o
    · subst x
      simp [hn]
    · simp [h,Ne.symm h,List.count_replicate]

theorem recovered_transactions (p : Owner → Nat) (ws : List (Owner → Nat)) (origins : List Owner)
    (unique : origins.Nodup) (outside : ∀ o, o ∉ origins → merged p ws o = p o) :
    Serial (mosaic e p) (adopt e p (extensions origins p (merged p ws))).1
      (mosaic e (merged p ws)) := by
  apply cutover_seed
  intro o
  rw [extension_count _ _ _ unique]
  by_cases mem : o ∈ origins
  · simp [mem]
    have := preserves_baseline p ws o
    omega
  · simp [mem,outside o mem]

theorem serial_append {a b c : Store V} {x y : List (Event V R)}
    (first : Serial a x b) (second : Serial b y c) : Serial a (x++y) c := by
  induction first with
  | nil => exact second
  | put s t xs _ ih => exact .put s t _ (ih second)
  | get s ks _ ih => exact .get s ks (ih second)

/-- Sample/publication is inside each successful call's interval. Sorting
    these points in event-loop order respects real-time precedence. -/
theorem real_time {callA pointA returnA callB pointB returnB : Nat}
    (_ : callA ≤ pointA) (a : pointA ≤ returnA) (before : returnA < callB)
    (b : callB ≤ pointB) (_ : pointB ≤ returnB) : pointA < pointB := by omega

end Zeus
