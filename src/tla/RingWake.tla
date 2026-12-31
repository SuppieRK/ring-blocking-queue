------------------------------ MODULE RingWake ------------------------------
(* Wake-up protocol of RingBlockingQueue. The ring is an atomic FIFO here.   *)
(* Each action is one atomic step of the Java code. Any thread may stop      *)
(* between two steps for as long as the others need.                         *)
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Producers, Consumers, Quitters, Limit, Offers, Fault
Threads == Producers \cup Consumers
\* sel holds the threads whose selection is outstanding, by[c] the thread that selected c.
VARIABLES items, sel, by, left, list, waiter, token, pc, got, ret
vars == <<items,sel,by,left,list,waiter,token,pc,got,ret>>
Init ==
  /\ items = 0 /\ sel = {} /\ by = [c \in Consumers |-> "none"]
  /\ left = [p \in Producers |-> Offers] /\ list = <<>>
  /\ waiter = [c \in Consumers |-> "none"] /\ token = [c \in Consumers |-> FALSE]
  /\ pc = [t \in Threads |-> IF t \in Producers THEN "offer" ELSE "poll"]
  /\ got = 0 /\ ret = [t \in Threads |-> IF t \in Producers THEN "offer" ELSE "done"]
Go(t,l) == pc' = [pc EXCEPT ![t] = l]
Offer(t) ==
  /\ pc[t]="offer"
  /\ IF left[t]=0 THEN Go(t,"done") /\ UNCHANGED <<items,left>>
     ELSE items'=items+1 /\ left'=[left EXCEPT ![t]=@-1] /\ Go(t,"signal")
  /\ UNCHANGED <<sel,by,list,waiter,token,got,ret>>
\* wakeConsumer: leave if nobody is listed.
Signal(t) ==
  /\ pc[t]="signal"
  /\ Go(t, IF list = <<>> THEN ret[t] ELSE "reserve")
  /\ UNCHANGED <<by,left,items,sel,list,waiter,token,got,ret>>
\* One step here. The Java code reads the entries one after another and skips the wake-up
\* only after it has seen a taken one. That selection ends later, so its owner still looks.
Reserve(t) ==
  /\ pc[t]="reserve"
  /\ UNCHANGED <<by,left,items,list,waiter,token,got,ret>>
  /\ IF t \in sel \/ Cardinality(sel)>=Limit THEN (Go(t,ret[t]) /\ UNCHANGED sel)
     ELSE (sel'=sel \cup {t} /\ Go(t,"pick"))
Pick(t) ==
  /\ pc[t]="pick"
  /\ UNCHANGED <<left,items,sel,got,ret>>
  /\ IF list = <<>> THEN Go(t,"back") /\ UNCHANGED <<by,list,waiter,token>>
     ELSE /\ list'=Tail(list)
          /\ IF waiter[Head(list)]="live"
             THEN waiter'=[waiter EXCEPT ![Head(list)]="chosen"]
                  /\ by'=[by EXCEPT ![Head(list)]=t]
                  /\ token'=[token EXCEPT ![Head(list)]=TRUE] /\ Go(t,ret[t])
             ELSE UNCHANGED <<by,waiter,token>> /\ Go(t,"pick")
Back(t) ==
  /\ pc[t]="back"
  /\ sel'=sel \ {t}
  /\ Go(t, IF Fault="norecheck" THEN ret[t] ELSE "recheck")
  /\ UNCHANGED <<by,left,items,list,waiter,token,got,ret>>
Recheck(t) ==
  /\ pc[t]="recheck"
  /\ Go(t, IF list = <<>> THEN ret[t] ELSE "recheck2")
  /\ UNCHANGED <<by,left,items,sel,list,waiter,token,got,ret>>
Recheck2(t) ==
  /\ pc[t]="recheck2"
  /\ Go(t, IF items=0 THEN ret[t] ELSE "signal")
  /\ UNCHANGED <<by,left,items,sel,list,waiter,token,got,ret>>
Take(c,hit,miss) == IF items>0 THEN items'=items-1 /\ got'=got+1 /\ Go(c,hit)
                    ELSE UNCHANGED <<items,got>> /\ Go(c,miss)
Poll(c) ==
  /\ pc[c]="poll"
  /\ Take(c,"done","announce")
  /\ UNCHANGED <<by,left,sel,list,waiter,token,ret>>
Announce(c) ==
  /\ pc[c]="announce"
  /\ waiter'=[waiter EXCEPT ![c]="live"] /\ Go(c,"list")
  /\ UNCHANGED <<by,left,items,sel,list,token,got,ret>>
List(c) ==
  /\ pc[c]="list"
  /\ list'=Append(list,c)
  /\ Go(c, IF Fault="nopoll" THEN "wait" ELSE "poll2")
  /\ UNCHANGED <<by,left,items,sel,waiter,token,got,ret>>
Poll2(c) ==
  /\ pc[c]="poll2"
  /\ ret'=[ret EXCEPT ![c]=IF items>0 THEN "done" ELSE @]
  /\ Take(c,"leave","wait") /\ UNCHANGED <<by,left,sel,list,waiter,token>>
Wait(c) ==
  /\ pc[c]="wait"
  /\ UNCHANGED <<by,left,items,sel,list,waiter,token,got,ret>>
  /\ Go(c, IF waiter[c]="live"
       THEN (IF Fault="blocking" THEN "shrink" ELSE "park") ELSE "poll3")
\* The Java code shrinks between these steps. It must not block there. Waiting for a
\* lock could use up the permit of an unpark.
Shrink(c) ==
  /\ pc[c]="shrink"
  /\ token' \in {token, [token EXCEPT ![c]=FALSE]}
  /\ Go(c,"park")
  /\ UNCHANGED <<by,left,items,sel,list,waiter,got,ret>>
Park(c) ==
  /\ pc[c]="park"
  /\ token[c]
  /\ token'=[token EXCEPT ![c]=FALSE]
  /\ Go(c,"wait")
  /\ UNCHANGED <<by,left,items,sel,list,waiter,got,ret>>
\* An interrupt ends the wait without looking for an element. After a timeout the Java
\* code looks once more. Leaving at once is the harder case.
Quit(c) == c \in Quitters /\ pc[c] \in {"wait","shrink","park","poll3"} /\ Go(c,"leave")
  /\ ret'=[ret EXCEPT ![c]="done"]
  /\ UNCHANGED <<by,left,items,sel,list,waiter,token,got>>
Poll3(c) ==
  /\ pc[c]="poll3"
  /\ ret'=[ret EXCEPT ![c]=IF items>0 THEN "done" ELSE "announce"]
  /\ Take(c,"leave","leave") /\ UNCHANGED <<by,left,sel,list,waiter,token>>
Leave(c) ==
  /\ pc[c]="leave"
  /\ IF waiter[c]="chosen" THEN Go(c,"release") ELSE Go(c,"unlist")
  /\ waiter'=[waiter EXCEPT ![c]=IF @="chosen" THEN "chosen" ELSE "none"]
  /\ UNCHANGED <<by,left,items,sel,list,token,got,ret>>
Unlist(c) ==
  /\ pc[c]="unlist"
  /\ list'=SelectSeq(list,LAMBDA x: x#c)
  /\ Go(c,ret[c])
  /\ UNCHANGED <<by,left,items,sel,waiter,token,got,ret>>
Release(c) ==
  /\ pc[c]="release"
  /\ sel'=sel \ {by[c]}
  /\ waiter'=[waiter EXCEPT ![c]="none"] /\ Go(c, IF Fault="nochain" THEN ret[c] ELSE "chain")
  /\ UNCHANGED <<by,left,items,list,token,got,ret>>
Chain(c) ==
  /\ pc[c]="chain"
  /\ Go(c, IF items=0 THEN ret[c] ELSE "signal")
  /\ UNCHANGED <<by,left,items,sel,list,waiter,token,got,ret>>
Step(t) == Signal(t) \/ Reserve(t) \/ Pick(t) \/ Back(t) \/ Recheck(t) \/ Recheck2(t)
  \/ (t \in Producers /\ Offer(t))
  \/ (t \in Consumers /\ (Poll(t) \/ Announce(t) \/ List(t) \/ Poll2(t) \/ Wait(t)
      \/ Shrink(t) \/ Park(t) \/ Poll3(t) \/ Leave(t) \/ Unlist(t) \/ Release(t) \/ Chain(t)))
Next == (\E t \in Threads: Step(t)) \/ (\E c \in Quitters: Quit(c))
  \/ ((\A t \in Threads: pc[t] \in {"done","park"}) /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ \A t \in Threads: WF_vars(Step(t))
Bounds == Cardinality(sel) <= Limit /\ items + got <= Offers * Cardinality(Producers)
\* When nobody can move, no element is left while a consumer sleeps, every selection has
\* been returned and only sleeping consumers are listed.
Stuck == \A t \in Threads: pc[t]="done" \/ (pc[t]="park" /\ ~token[t])
NoStranded == Stuck =>
  /\ items=0 \/ \A c \in Consumers: pc[c]="done"
  /\ sel={} /\ {list[i]: i \in 1..Len(list)}={c \in Consumers: pc[c]="park"}
\* Progress even while other threads run.
Served == []<>(items=0 \/ \A c \in Consumers: pc[c]="done")
=============================================================================
