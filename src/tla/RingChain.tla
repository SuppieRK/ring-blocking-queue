----------------------------- MODULE RingChain -----------------------------
(* The chain of arrays in RingBlockingQueue when elements are removed from   *)
(* the middle. Insertion and removal inside one array are single steps here. *)
(* RingArrays and RingRemoval check them in detail. Every access to a link   *)
(* between arrays is a step of its own.                                      *)
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Producers, Consumers, Removers, Bulk, Capacity, Insertions, Removals, Polls, Fault
Threads == Producers \cup Consumers \cup Removers
Arrays == 1..(Cardinality(Producers) * Insertions + 1)
\* Bulk removers are removers that look for empty arrays once at the end instead of every time.
VARIABLES head, tail, sealed, next, gone, made, produced, consumed, order, taken, pc, at, pred, succ, after, left, wrong, owes
vars == <<head,tail,sealed,next,gone,made,produced,consumed,order,taken,pc,at,pred,succ,after,left,wrong,owes>>
Data == <<head,tail,sealed,next,gone,made,produced,consumed,order,taken>>
Own == <<at,pred,succ,after,left>>
Init ==
  /\ head = [a \in Arrays |-> 0] /\ tail = [a \in Arrays |-> 0]
  /\ sealed = [a \in Arrays |-> FALSE] /\ next = [a \in Arrays |-> 0]
  /\ gone = {} /\ made = 1 /\ produced = 1 /\ consumed = 1 /\ order = <<>> /\ taken = {}
  /\ pc = [t \in Threads |-> IF t \in Producers THEN "offer" ELSE IF t \in Consumers THEN "poll" ELSE "remove"]
  /\ at = [t \in Threads |-> 1] /\ pred = at /\ succ = at /\ after = at
  /\ left = [t \in Threads |-> IF t \in Producers THEN Insertions
                               ELSE IF t \in Consumers THEN Polls ELSE Removals]
  /\ wrong = FALSE /\ owes = [t \in Threads |-> FALSE]
Go(t,l) == pc' = [pc EXCEPT ![t] = l]
Start(t) == IF t \in Producers THEN "offer" ELSE IF t \in Consumers THEN "poll" ELSE "remove"
Live(e) == e \notin gone /\ e \notin taken
Exhausted(a) == head[a] = tail[a]
Gap(a) == next[a] \notin {0,a}
\* Producers
Offer(p) ==
  /\ pc[p] = "offer" /\ left[p] > 0 /\ at' = [at EXCEPT ![p] = produced] /\ Go(p,"insert")
  /\ UNCHANGED <<Data,pred,succ,after,left,wrong>>
Insert(p) ==
  /\ pc[p] = "insert"
  /\ LET a == at[p] IN
     IF sealed[a] THEN Go(p,"link") /\ UNCHANGED <<tail,sealed,order,left>>
     ELSE IF tail[a] - head[a] = Capacity
     THEN sealed' = [sealed EXCEPT ![a] = TRUE] /\ Go(p,"link") /\ UNCHANGED <<tail,order,left>>
     ELSE /\ tail' = [tail EXCEPT ![a] = @ + 1] /\ order' = Append(order,<<a,tail[a]>>)
          /\ left' = [left EXCEPT ![p] = @ - 1] /\ Go(p,"offer") /\ UNCHANGED sealed
  /\ UNCHANGED <<head,next,gone,made,produced,consumed,taken,at,pred,succ,after,wrong>>
\* The producer lock lets one thread replace the array. The others wait for it.
Link(p) ==
  /\ pc[p] = "link"
  /\ IF next[at[p]] = 0
     THEN made' = made + 1 /\ next' = [next EXCEPT ![at[p]] = made + 1] /\ Go(p,"install")
     ELSE produced # at[p] /\ Go(p,"offer") /\ UNCHANGED <<made,next>>
  /\ UNCHANGED <<head,tail,sealed,gone,produced,consumed,order,taken,Own,wrong>>
Install(p) ==
  /\ pc[p] = "install" /\ produced' = made
  /\ Go(p, IF Fault = "nolinkcheck" THEN "offer" ELSE "advance")
  /\ UNCHANGED <<head,tail,sealed,next,gone,made,consumed,order,taken,Own,wrong>>
\* Removers
Remove(r) ==
  /\ pc[r] = "remove" /\ left[r] > 0
  /\ \E i \in 1..Len(order):
       Live(order[i]) /\ gone' = gone \cup {order[i]} /\ at' = [at EXCEPT ![r] = order[i][1]]
  /\ left' = [left EXCEPT ![r] = @ - 1] /\ Go(r,"advance")
  /\ UNCHANGED <<head,tail,sealed,next,made,produced,consumed,order,taken,pred,succ,after,wrong>>
\* Pass over removed elements at the head of the array.
Advance(t) ==
  /\ pc[t] = "advance"
  /\ LET a == at[t] IN
     IF Exhausted(a) THEN Go(t,"first") /\ UNCHANGED head
     ELSE IF <<a,head[a]>> \in gone THEN head' = [head EXCEPT ![a] = @ + 1] /\ UNCHANGED pc
     ELSE Go(t,Start(t)) /\ UNCHANGED head
  /\ UNCHANGED <<tail,sealed,next,gone,made,produced,consumed,order,taken,Own,wrong>>
\* Move the consumers to an element. An array that links to itself needs no search for empty ones.
First(t) ==
  /\ pc[t] = "first"
  /\ LET a == consumed IN
     IF Exhausted(a) /\ next[a] # 0
     THEN /\ pred' = [pred EXCEPT ![t] = a] /\ succ' = [succ EXCEPT ![t] = next[a]]
          /\ Go(t,"move") /\ UNCHANGED head
     ELSE /\ UNCHANGED <<pred,succ>>
          /\ IF ~Exhausted(a) /\ <<a,head[a]>> \in gone
             THEN head' = [head EXCEPT ![a] = @ + 1] /\ UNCHANGED pc
             ELSE Go(t, IF t \in Bulk \/ ~Gap(at[t]) THEN Start(t) ELSE "sweep") /\ UNCHANGED head
  /\ UNCHANGED <<tail,sealed,next,gone,made,produced,consumed,order,taken,at,after,left,wrong>>
Move(t) ==
  /\ pc[t] = "move"
  /\ IF consumed = pred[t] THEN consumed' = succ[t] /\ Go(t,"retire")
     ELSE UNCHANGED consumed /\ Go(t, IF t \in Consumers THEN "poll" ELSE "first")
  /\ UNCHANGED <<head,tail,sealed,next,gone,made,produced,order,taken,Own,wrong>>
Retire(t) ==
  /\ pc[t] = "retire" /\ next' = [next EXCEPT ![pred[t]] = pred[t]]
  /\ Go(t, IF t \in Consumers THEN "poll" ELSE "first")
  /\ UNCHANGED <<head,tail,sealed,gone,made,produced,consumed,order,taken,Own,wrong>>
\* Unlink empty arrays behind the first one.
Sweep(t) ==
  /\ pc[t] = "sweep" /\ pred' = [pred EXCEPT ![t] = consumed] /\ Go(t,"follow")
  /\ UNCHANGED <<Data,at,succ,after,left,wrong>>
Follow(t) ==
  /\ pc[t] = "follow" /\ succ' = [succ EXCEPT ![t] = next[pred[t]]]
  /\ Go(t, IF next[pred[t]] = 0 THEN Start(t) ELSE "look")
  /\ UNCHANGED <<Data,at,pred,after,left,wrong>>
Look(t) ==
  /\ pc[t] = "look" /\ after' = [after EXCEPT ![t] = next[succ[t]]] /\ Go(t,"check")
  /\ UNCHANGED <<Data,at,pred,succ,left,wrong>>
Check(t) ==
  /\ pc[t] = "check"
  /\ IF succ[t] = pred[t] \/ after[t] = succ[t] THEN Go(t,"sweep") /\ UNCHANGED pred
     ELSE IF after[t] = 0 \/ ~Exhausted(succ[t])
     THEN pred' = [pred EXCEPT ![t] = succ[t]] /\ Go(t,"follow")
     ELSE UNCHANGED pred /\ Go(t,"unlink")
  /\ UNCHANGED <<Data,at,succ,after,left,wrong>>
\* The next step looks at the new successor of the same array.
Unlink(t) ==
  /\ pc[t] = "unlink" /\ Go(t,"follow")
  /\ next' = IF next[pred[t]] = succ[t]
             THEN [next EXCEPT ![pred[t]] = after[t]] ELSE next
  /\ pred' = IF Fault = "moveon" THEN [pred EXCEPT ![t] = after[t]] ELSE pred
  /\ UNCHANGED <<head,tail,sealed,gone,made,produced,consumed,order,taken,at,succ,after,left,wrong>>
\* Consumers. An element must be the oldest one, and null needs an empty queue.
Poll(c) ==
  /\ pc[c] = "poll" /\ left[c] > 0 /\ at' = [at EXCEPT ![c] = consumed] /\ Go(c,"take")
  /\ UNCHANGED <<Data,pred,succ,after,left,wrong>>
Take(c) ==
  /\ pc[c] = "take"
  /\ LET a == at[c]
         e == <<a,head[a]>> IN
     IF ~Exhausted(a)
     THEN /\ head' = [head EXCEPT ![a] = @ + 1] /\ Go(c,"poll") /\ UNCHANGED <<pred,succ>>
          /\ IF e \in gone THEN UNCHANGED <<taken,left,wrong>>
             ELSE /\ taken' = taken \cup {e} /\ left' = [left EXCEPT ![c] = @ - 1]
                  /\ wrong' = (wrong \/ \E i,j \in 1..Len(order): i < j /\ order[j] = e /\ Live(order[i]))
     ELSE /\ UNCHANGED <<head,taken>>
          /\ IF next[a] = 0
             THEN /\ left' = [left EXCEPT ![c] = @ - 1] /\ Go(c,"poll") /\ UNCHANGED <<pred,succ>>
                  /\ wrong' = (wrong \/ \E i \in 1..Len(order): Live(order[i]))
             ELSE /\ pred' = [pred EXCEPT ![c] = a] /\ succ' = [succ EXCEPT ![c] = next[a]]
                  /\ Go(c,"move") /\ UNCHANGED <<left,wrong>>
  /\ UNCHANGED <<tail,sealed,next,gone,made,produced,consumed,order,at,after>>
\* A bulk removal can end after any element, also because of an exception.
Finish(t) ==
  /\ pc[t] = "remove" /\ owes[t] /\ owes' = [owes EXCEPT ![t] = FALSE]
  /\ Go(t, IF Fault = "nofinish" THEN "remove" ELSE "sweep")
  /\ UNCHANGED <<Data,Own,wrong>>
Note(t) == owes' = [owes EXCEPT ![t] = @ \/ (t \in Bulk /\ pc'[t] = "remove" /\ Gap(at[t]))]
Step(t) ==
  \/ /\ \/ (t \in Producers /\ (Offer(t) \/ Insert(t) \/ Link(t) \/ Install(t)))
        \/ (t \in Removers /\ Remove(t)) \/ (t \in Consumers /\ (Poll(t) \/ Take(t)))
        \/ Advance(t) \/ Move(t) \/ Retire(t)
        \/ Sweep(t) \/ Follow(t) \/ Look(t) \/ Check(t) \/ Unlink(t)
     /\ UNCHANGED owes
  \/ (First(t) /\ Note(t))
  \/ Finish(t)
Idle == \A t \in Threads: pc[t] = Start(t) /\ ~owes[t]
Next == (\E t \in Threads: Step(t)) \/ (Idle /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
Fifo == ~wrong
\* The arrays that consumers can still reach.
RECURSIVE Chain(_)
Chain(a) == IF next[a] \in {0,a} THEN {a} ELSE {a} \cup Chain(next[a])
Kept == \A i \in 1..Len(order): Live(order[i]) => order[i][1] \in Chain(consumed)
\* While nobody is at work, every array behind the first element holds one as well, except the last.
\* Consumers pass over empty arrays in front of the first element on their own.
Lean == Idle => \A a \in Chain(consumed): \A b \in Chain(a) \ {a}:
                  Exhausted(a) \/ next[b] = 0 \/ ~Exhausted(b)
=============================================================================
