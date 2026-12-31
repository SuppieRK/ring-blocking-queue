----------------------------- MODULE RingArrays -----------------------------
(* Growing and shrinking of RingBlockingQueue. Every action is one atomic    *)
(* access of the Java code. Retry locks and removal from the middle are left *)
(* out. The ghost variable order lists insertions by their claims.           *)
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Producers, Consumers, Shrinkers, Start, Minimum, MaxArrays, Fault
Threads == Producers \cup Consumers \cup Shrinkers
None == "none"
VARIABLES arr, made, produced, consumed, lock, pc, at, pos, got, polls, order, claims, sawEmpty
vars == <<arr,made,produced,consumed,lock,pc,at,pos,got,polls,order,claims,sawEmpty>>
Slots == 0..7
New(n) == [cap |-> n, head |-> 0, tail |-> 0, sealed |-> FALSE, next |-> 0,
           seq |-> [s \in Slots |-> 0], item |-> [s \in Slots |-> None]]
Slot(a,p) == p % arr[a].cap
\* Sequences: Base is free, Base + 1 is published, Base + 2 is free in the next lap.
Base(a,p) == 2 * (p \div arr[a].cap)
Init ==
  /\ arr = [a \in 1..MaxArrays |-> New(Start)] /\ made = 1
  /\ produced = 1 /\ consumed = 1 /\ lock = [a \in 1..MaxArrays |-> None]
  /\ pc = [t \in Threads |-> IF t \in Producers THEN "offer"
                             ELSE IF t \in Consumers THEN "poll" ELSE "shrink"]
  /\ at = [t \in Threads |-> 1] /\ pos = [t \in Threads |-> 0]
  /\ got = [t \in Threads |-> <<None>>] /\ polls = [c \in Consumers |-> 2]
  /\ order = <<>> /\ claims = 0 /\ sawEmpty = [c \in Consumers |-> FALSE]
Go(t,l) == pc' = [pc EXCEPT ![t] = l]
Ghost == UNCHANGED <<order,claims,sawEmpty>>
\* Producers
Offer(p) ==
  /\ pc[p] = "offer" /\ at' = [at EXCEPT ![p] = produced] /\ Go(p,"tail")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,pos,got,polls>> /\ Ghost
Tail1(p) ==
  /\ pc[p] = "tail" /\ pos' = [pos EXCEPT ![p] = arr[at[p]].tail]
  /\ Go(p, IF arr[at[p]].sealed THEN "lock" ELSE "seq")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,got,polls>> /\ Ghost
Seq1(p) ==
  /\ pc[p] = "seq"
  /\ LET lead == arr[at[p]].seq[Slot(at[p],pos[p])] IN
       Go(p, IF lead < Base(at[p],pos[p]) THEN "seal"
             ELSE IF lead = Base(at[p],pos[p]) THEN "claim" ELSE "tail")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Fresh(t) == arr[at[t]].tail = pos[t] /\ ~arr[at[t]].sealed
Seal(p) ==
  /\ pc[p] = "seal" /\ Go(p,"tail")
  /\ arr' = IF Fresh(p) THEN [arr EXCEPT ![at[p]].sealed = TRUE] ELSE arr
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Claim(p) ==
  /\ pc[p] = "claim"
  /\ IF Fresh(p)
     THEN /\ arr' = [arr EXCEPT ![at[p]].tail = @ + 1] /\ Go(p,"write")
          /\ order' = Append(order, <<at[p],pos[p],p>>)
     ELSE /\ Go(p,"tail") /\ UNCHANGED <<arr,order>>
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,got,polls,claims,sawEmpty>>
Write(p) ==
  /\ pc[p] = "write" /\ arr' = [arr EXCEPT ![at[p]].item[Slot(at[p],pos[p])] = p]
  /\ Go(p,"publish")
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Publish(p) ==
  /\ pc[p] = "publish"
  /\ arr' = [arr EXCEPT ![at[p]].seq[Slot(at[p],pos[p])] = Base(at[p],pos[p]) + 1]
  /\ Go(p,"done")
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
\* Each array has its own lock for producers. The thread that replaces the array holds it.
Lock(t) ==
  /\ pc[t] \in {"lock","slock"} /\ lock[at[t]] = None /\ lock' = [lock EXCEPT ![at[t]] = t]
  /\ Go(t, IF produced = at[t] THEN (IF pc[t] = "lock" THEN "link" ELSE "drained")
           ELSE "unlock")
  /\ UNCHANGED <<arr,made,produced,consumed,at,pos,got,polls>> /\ Ghost
\* The new array is allocated and linked in one step. Nobody else can see it before.
Link(t) ==
  /\ pc[t] = "link" /\ made' = made + 1 /\ Go(t,"install")
  /\ LET old == arr[at[t]]
         size == IF t \in Shrinkers THEN Minimum
                 ELSE IF old.tail - old.head > old.cap \div 2 THEN 2 * old.cap ELSE old.cap
     IN arr' = [arr EXCEPT ![made + 1] = New(size), ![at[t]].next = made + 1]
  /\ UNCHANGED <<produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Install(t) ==
  /\ pc[t] = "install" /\ produced' = arr[at[t]].next /\ Go(t,"unlock")
  /\ UNCHANGED <<arr,made,consumed,lock,at,pos,got,polls>> /\ Ghost
Unlock(t) ==
  /\ pc[t] = "unlock" /\ lock' = [lock EXCEPT ![at[t]] = None] /\ Go(t, IF t \in Producers THEN "offer" ELSE "done")
  /\ UNCHANGED <<arr,made,produced,consumed,at,pos,got,polls>> /\ Ghost
\* Shrinking
Shrink(s) ==
  /\ pc[s] = "shrink" /\ at' = [at EXCEPT ![s] = produced]
  /\ Go(s, IF arr[produced].cap <= Minimum THEN "done" ELSE "slock")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,pos,got,polls>> /\ Ghost
Drained(s) ==
  /\ pc[s] = "drained" /\ pos' = [pos EXCEPT ![s] = arr[at[s]].head] /\ Go(s,"sealdrained")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,got,polls>> /\ Ghost
SealDrained(s) ==
  /\ pc[s] = "sealdrained"
  /\ IF Fresh(s)
     THEN arr' = [arr EXCEPT ![at[s]].sealed = (Fault # "noseal")] /\ Go(s,"link")
     ELSE UNCHANGED arr /\ Go(s,"unlock")
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
\* Consumers
Poll(c) ==
  /\ pc[c] = "poll" /\ at' = [at EXCEPT ![c] = consumed] /\ Go(c,"head")
  /\ sawEmpty' = [sawEmpty EXCEPT ![c] = @ \/ claims = Len(order)]
  /\ UNCHANGED <<arr,made,produced,consumed,lock,pos,got,polls,order,claims>>
Head1(c) ==
  /\ pc[c] = "head" /\ pos' = [pos EXCEPT ![c] = arr[at[c]].head] /\ Go(c,"published")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,got,polls>> /\ Ghost
Published(c) ==
  /\ pc[c] = "published"
  /\ Go(c, IF arr[at[c]].seq[Slot(at[c],pos[c])] = Base(at[c],pos[c]) + 1
           THEN "take" ELSE "empty")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Take(c) ==
  /\ pc[c] = "take"
  /\ IF arr[at[c]].head = pos[c]
     THEN /\ arr' = [arr EXCEPT ![at[c]].head = @ + 1] /\ claims' = claims + 1
          /\ got' = [got EXCEPT ![c] = order[claims + 1]]
          /\ sawEmpty' = [x \in Consumers |-> sawEmpty[x] \/ claims + 1 = Len(order)]
          /\ Go(c,"release")
     ELSE Go(c,"poll") /\ UNCHANGED <<arr,claims,got,sawEmpty>>
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,polls,order>>
\* The first claimed insertion must be the one removed, with its payload.
Release(c) ==
  /\ pc[c] = "release" /\ Go(c,"free")
  /\ got' = [got EXCEPT ![c] =
       IF @ = <<at[c],pos[c],arr[at[c]].item[Slot(at[c],pos[c])]>> THEN <<"ok">> ELSE <<"wrong">>]
  /\ arr' = [arr EXCEPT ![at[c]].item[Slot(at[c],pos[c])] = None]
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,polls>> /\ Ghost
Finish(c,result) ==
  /\ polls' = [polls EXCEPT ![c] = @ - 1] /\ got' = [got EXCEPT ![c] = result]
  /\ sawEmpty' = [sawEmpty EXCEPT ![c] = FALSE]
  /\ Go(c, IF polls[c] = 1 THEN "done" ELSE "poll")
Free(c) ==
  /\ pc[c] = "free" /\ Finish(c,got[c])
  /\ arr' = [arr EXCEPT ![at[c]].seq[Slot(at[c],pos[c])] = Base(at[c],pos[c]) + 2]
  /\ UNCHANGED <<made,produced,consumed,lock,at,pos,order,claims>>
Empty(c) ==
  /\ pc[c] = "empty" /\ Go(c, IF arr[at[c]].tail = pos[c] THEN "follow" ELSE "poll")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Follow(c) ==
  /\ pc[c] = "follow" /\ UNCHANGED <<arr,made,produced,consumed,lock,at,pos,order,claims>>
  /\ IF arr[at[c]].next = 0 THEN Finish(c, IF sawEmpty[c] THEN <<"null">> ELSE <<"wrong">>)
     ELSE /\ Go(c, IF Fault = "norecheck" THEN "move" ELSE "recheck")
          /\ UNCHANGED <<got,polls,sawEmpty>>
Recheck(c) ==
  /\ pc[c] = "recheck" /\ Go(c, IF arr[at[c]].head = arr[at[c]].tail THEN "move" ELSE "poll")
  /\ UNCHANGED <<arr,made,produced,consumed,lock,at,pos,got,polls>> /\ Ghost
Move(c) ==
  /\ pc[c] = "move" /\ Go(c,"poll")
  /\ consumed' = IF consumed = at[c] THEN arr[at[c]].next ELSE consumed
  /\ UNCHANGED <<arr,made,produced,lock,at,pos,got,polls>> /\ Ghost
Step(t) ==
  \/ (t \in Producers /\ (Offer(t) \/ Tail1(t) \/ Seq1(t) \/ Seal(t) \/ Claim(t)
       \/ Write(t) \/ Publish(t)))
  \/ (t \in Shrinkers /\ (Shrink(t) \/ Drained(t) \/ SealDrained(t)))
  \/ Lock(t) \/ Link(t) \/ Install(t) \/ Unlock(t)
  \/ (t \in Consumers /\ (Poll(t) \/ Head1(t) \/ Published(t) \/ Take(t) \/ Release(t)
       \/ Free(t) \/ Empty(t) \/ Follow(t) \/ Recheck(t) \/ Move(t)))
AllDone == \A t \in Threads: pc[t] = "done"
Next == (\E t \in Threads: Step(t)) \/ (AllDone /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
\* Elements leave once, in claim order, with their payload. Null needs an empty moment.
Fifo == \A c \in Consumers: got[c] # <<"wrong">>
Bounded == made < MaxArrays /\ \A a \in 1..made: arr[a].head <= arr[a].tail
\* Everything that was not taken is still reachable from the consumers' array.
RECURSIVE Rest(_)
Rest(a) == arr[a].tail - arr[a].head + (IF arr[a].next = 0 THEN 0 ELSE Rest(arr[a].next))
Kept == AllDone => Rest(consumed) = Len(order) - claims
=============================================================================
