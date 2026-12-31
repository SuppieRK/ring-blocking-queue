---------------------------- MODULE RingRemoval ----------------------------
(* Removal from the middle of one array of RingBlockingQueue, next to       *)
(* consumers and producers that use the same slots again. Every action is   *)
(* one atomic access of the Java code. All elements are the same object. A  *)
(* slot therefore holds the position of its insertion, which the threads in *)
(* the model cannot compare. Growth, blocking and retry locks are left out. *)
EXTENDS Integers, FiniteSets
CONSTANTS Producers, Consumers, Removers, Capacity, Insertions, Laps, Fault
Threads == Producers \cup Consumers \cup Removers
None == -1
Positions == 0..(Cardinality(Producers) * Insertions)
VARIABLES head, tail, seq, item, removal, pc, pos, left, gone, wrong
vars == <<head,tail,seq,item,removal,pc,pos,left,gone,wrong>>
Slot(p) == p % Capacity
\* Sequences start again after so many laps. The Java code has 128 of them.
Free(p) == (2 * (p \div Capacity)) % (2 * Laps)
\* The signed distance between two sequences.
Lead(s,p) == LET d == (s - Free(p)) % (2 * Laps) IN IF d >= Laps THEN d - 2 * Laps ELSE d
\* One element is already there.
Init ==
  /\ head = 0 /\ tail = 1 /\ removal = None
  /\ seq = [s \in 0..Capacity-1 |-> IF s = 0 THEN 1 ELSE 0]
  /\ item = [s \in 0..Capacity-1 |-> IF s = 0 THEN 0 ELSE None]
  /\ pc = [t \in Threads |-> IF t \in Producers THEN "tail" ELSE "head"]
  /\ pos = [t \in Threads |-> 0] /\ left = [t \in Threads |-> Insertions]
  /\ gone = [p \in Positions |-> 0] /\ wrong = FALSE
Go(t,l) == pc' = [pc EXCEPT ![t] = l]
\* An operation has ended. The thread starts another one or stops.
Again(t,l) ==
  /\ left' = [left EXCEPT ![t] = @ - 1] /\ Go(t, IF left[t] = 1 THEN "done" ELSE l)
\* Producers. A full array ends the insertion, because this model does not grow.
Tail(t) ==
  /\ pc[t] = "tail" /\ pos' = [pos EXCEPT ![t] = tail] /\ Go(t,"free")
  /\ UNCHANGED <<head,tail,seq,item,removal,left,gone,wrong>>
IsFree(t) ==
  /\ pc[t] = "free"
  /\ LET lead == Lead(seq[Slot(pos[t])], pos[t]) IN
       Go(t, IF lead = 0 THEN "insert" ELSE IF lead < 0 THEN "full" ELSE "tail")
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,left,gone,wrong>>
Insert(t) ==
  /\ pc[t] = "insert"
  /\ IF tail = pos[t] THEN tail' = tail + 1 /\ Go(t,"write") ELSE Go(t,"tail") /\ UNCHANGED tail
  /\ UNCHANGED <<head,seq,item,removal,pos,left,gone,wrong>>
\* The array is only full if the tail has not moved.
Full(t) ==
  /\ pc[t] = "full" /\ Go(t, IF tail = pos[t] THEN "done" ELSE "tail")
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,left,gone,wrong>>
\* The slot must be empty.
Write(t) ==
  /\ pc[t] = "write" /\ item' = [item EXCEPT ![Slot(pos[t])] = pos[t]] /\ Go(t,"publish")
  /\ wrong' = (wrong \/ item[Slot(pos[t])] # None)
  /\ UNCHANGED <<head,tail,seq,removal,pos,left,gone>>
Publish(t) ==
  /\ pc[t] = "publish" /\ seq' = [seq EXCEPT ![Slot(pos[t])] = Free(pos[t]) + 1]
  /\ Again(t,"tail") /\ UNCHANGED <<head,tail,item,removal,pos,gone,wrong>>
\* Consumers and removers look at the head first. A remover may go on to a later position.
Head(t) ==
  /\ pc[t] = "head" /\ Go(t,"published")
  /\ \E p \in Positions:
       /\ p = head \/ (t \in Removers /\ p > head /\ p < tail)
       /\ pos' = [pos EXCEPT ![t] = p]
  /\ UNCHANGED <<head,tail,seq,item,removal,left,gone,wrong>>
IsPublished(t) ==
  /\ pc[t] = "published"
  /\ IF seq[Slot(pos[t])] = Free(pos[t]) + 1
     THEN /\ UNCHANGED left
          /\ Go(t, IF t \in Removers THEN "see" ELSE IF Fault = "earlycheck" THEN "wait" ELSE "claim")
     ELSE Again(t,"head")
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,gone,wrong>>
Claim(t) ==
  /\ pc[t] = "claim"
  /\ IF head = pos[t] THEN head' = head + 1 /\ Go(t, IF Fault = "earlycheck" THEN "take" ELSE "wait")
     ELSE Go(t,"head") /\ UNCHANGED head
  /\ UNCHANGED <<tail,seq,item,removal,pos,left,gone,wrong>>
Wait(t) ==
  /\ pc[t] = "wait" /\ removal # pos[t] /\ Go(t, IF Fault = "earlycheck" THEN "claim" ELSE "take")
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,left,gone,wrong>>
\* The slot must hold the own insertion, or nothing if a remover has taken it.
Take(t) ==
  /\ pc[t] = "take" /\ Go(t,"clear")
  /\ LET found == item[Slot(pos[t])] IN
       /\ wrong' = (wrong \/ (IF found = None THEN gone[pos[t]] # 1 ELSE found # pos[t]))
       /\ gone' = IF found = None THEN gone ELSE [gone EXCEPT ![pos[t]] = @ + 1]
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,left>>
Clear(t) ==
  /\ pc[t] = "clear" /\ item' = [item EXCEPT ![Slot(pos[t])] = None] /\ Go(t,"release")
  /\ UNCHANGED <<head,tail,seq,removal,pos,left,gone,wrong>>
Release(t) ==
  /\ pc[t] = "release" /\ seq' = [seq EXCEPT ![Slot(pos[t])] = Free(pos[t] + Capacity)]
  /\ Again(t,"head") /\ UNCHANGED <<head,tail,item,removal,pos,gone,wrong>>
\* Removers. The search reads the element first and the head second.
See(t) ==
  /\ pc[t] = "see"
  /\ IF item[Slot(pos[t])] = None THEN Again(t,"head") ELSE Go(t,"passed") /\ UNCHANGED left
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,gone,wrong>>
Passed(t) ==
  /\ pc[t] = "passed"
  /\ IF head > pos[t] THEN Again(t,"head") ELSE Go(t,"announce") /\ UNCHANGED left
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,gone,wrong>>
\* While another removal is announced, the remover waits or finds its element taken.
Announce(t) ==
  /\ pc[t] = "announce"
  /\ \/ (removal = None /\ removal' = pos[t] /\ UNCHANGED left
           /\ Go(t, IF Fault = "nohead" THEN "remove" ELSE "check"))
     \/ (removal # None /\ head > pos[t] /\ Again(t,"head") /\ UNCHANGED removal)
  /\ UNCHANGED <<head,tail,seq,item,pos,gone,wrong>>
Check(t) ==
  /\ pc[t] = "check" /\ Go(t, IF head > pos[t] THEN "withdraw" ELSE "remove")
  /\ UNCHANGED <<head,tail,seq,item,removal,pos,left,gone,wrong>>
Remove(t) ==
  /\ pc[t] = "remove" /\ Go(t,"withdraw")
  /\ LET found == item[Slot(pos[t])] IN
       IF found = None THEN UNCHANGED <<item,gone,wrong>>
       ELSE /\ item' = [item EXCEPT ![Slot(pos[t])] = None]
            /\ gone' = [gone EXCEPT ![found] = @ + 1]
            /\ wrong' = (wrong \/ found # pos[t])
  /\ UNCHANGED <<head,tail,seq,removal,pos,left>>
Withdraw(t) ==
  /\ pc[t] = "withdraw" /\ removal' = None /\ Again(t,"head")
  /\ UNCHANGED <<head,tail,seq,item,pos,gone,wrong>>
Step(t) ==
  \/ Tail(t) \/ IsFree(t) \/ Insert(t) \/ Full(t) \/ Write(t) \/ Publish(t)
  \/ Head(t) \/ IsPublished(t) \/ Claim(t) \/ Wait(t) \/ Take(t) \/ Clear(t) \/ Release(t)
  \/ See(t) \/ Passed(t) \/ Announce(t) \/ Check(t) \/ Remove(t) \/ Withdraw(t)
AllDone == \A t \in Threads: pc[t] = "done"
Next == (\E t \in Threads: Step(t)) \/ (AllDone /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
\* Every insertion leaves once, and only for the thread that found it at its position.
Own == ~wrong /\ \A p \in Positions: gone[p] <= 1
\* Nothing disappears. Consumers have passed the insertion, or it is still in its slot.
Kept == AllDone => \A p \in 0..tail-1:
  gone[p] = (IF p < head THEN 1 ELSE IF item[Slot(p)] = p THEN 0 ELSE 1)
=============================================================================
