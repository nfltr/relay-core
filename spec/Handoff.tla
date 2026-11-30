------------------------------- MODULE Handoff -------------------------------
(* Which transport a session of one agent takes: the agent link (sessions  *)
(* on connections bound with a primary stream's token) or the primary's    *)
(* frame streams; what a primary's end, a resumed link and a link that     *)
(* drops or goes silent do to the sessions; what the relay counts as the   *)
(* agent carrying sessions (spec/README.md "Handoff.tla"). No bytes: a     *)
(* session's bytes are link's (Link.tla) or AgentLink's.                    *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Sess,    \* client sessions
    MaxGen,  \* primary streams over the run (each reconnect is the next)
    Mutant,  \* "none" or a bug put back
    NetMoves \* 1: the agent's host may lose its address once (NetChange); 0: never

Gens == 1..MaxGen
NoTok == 0

VARIABLES
    prim,     \* [Gens -> {"none", "up", "ended"}]: the relay's primary streams
    aend,     \* [Gens -> BOOLEAN]: the agent saw primary g end (its stream context)
    tok,      \* [Gens -> Gens \cup {NoTok}]: g's bind token (the primary that minted it)
    resumed,  \* [Gens -> BOOLEAN]: linkUse.resumed (a newer primary took g's connections)
    bound,    \* [Gens -> Gens \cup {NoTok}]: TCPDispatcher.bound, token -> primary
    conn,     \* [Gens -> BOOLEAN]: agentLink.Conns[token] has a connection
    dial,     \* [Gens -> BOOLEAN]: linkUse.dial: a dial request of primary g is out
    lz,       \* the agent's lazyLink of its current primary: [st |-> "none"|"dialing"|"up", t |-> token]
    pk,       \* the token of the agent's parked link (linkPark), NoTok for none
    pkg,      \* the primary whose end parked pk
    pend,     \* [t, g]: the up link of primary g, whose end the agent saw, not yet parked (lazyLink.end); t = NoTok: none
    asked,    \* [Gens -> Gens \cup {NoTok}]: the parked link's token primary g asked the relay to resume
    hdr,      \* the token the relay echoed as resumed to the agent's newest primary, not yet adopted; NoTok
    tcpUp,    \* the agent's TCP path works (frame streams, link/TCP); UDP (QUIC) is another path
    sil,      \* [Gens -> BOOLEAN]: a link silence ended g's path (agentLink.silent): g must end
    sst,      \* [Sess -> {"idle", "arrived", "wait", "open", "done", "lost", "cut", "refused"}]
    via,      \* [Sess -> {"", "link", "grpc"}]
    on,       \* [Sess -> Gens \cup {NoTok}]: the primary (grpc, wait) or the token (link)
    by,       \* [Sess -> Gens \cup {NoTok}]: the primary a link session opened through (agentLink.open's p)
    grace,    \* [Gens -> BOOLEAN]: token t's live connections, kept after its primary ended unresumed, for the next primary to resume (G7)
    endcut,   \* a primary's end cut a session on a live link (finding 5; G7's ResumeNotCut)
    dead,     \* [Gens -> BOOLEAN]: token t has TCP connections the agent closed after its host's
              \* address went (NetChange) that the relay still holds: their close never reached it
    dd,       \* [Sess -> BOOLEAN]: a link session is on such a dead connection of on[s]
    told,     \* the agent closed TCP connections since its last primary registered: its next
              \* primary says so (x-nfltr-agent-link-gone)
    pdead,    \* [Gens -> BOOLEAN]: primary g was the agent's before its address went (its TCP path is dead)
    livecut,  \* a resume cut a session on a live connection (ResumeKeepsLive)
    moved,    \* the host's address went once (one change per run bounds the model)
    dropped   \* 0: no resume dropped dead connections; 1: one did; 2: one did with a live session kept beside

nvars == <<dead, dd, told, pdead, livecut, moved, dropped>>
vars == <<prim, aend, tok, resumed, bound, conn, dial, lz, pk, pkg, pend, asked, hdr, tcpUp, sil, sst, via, on, by, grace, endcut, nvars>>

Init ==
    /\ prim = [g \in Gens |-> "none"]
    /\ aend = [g \in Gens |-> FALSE]
    /\ tok = [g \in Gens |-> NoTok]
    /\ resumed = [g \in Gens |-> FALSE]
    /\ bound = [t \in Gens |-> NoTok]
    /\ conn = [t \in Gens |-> FALSE]
    /\ dial = [g \in Gens |-> FALSE]
    /\ lz = [st |-> "none", t |-> NoTok]
    /\ pk = NoTok
    /\ pkg = NoTok
    /\ pend = [t |-> NoTok, g |-> NoTok]
    /\ asked = [g \in Gens |-> NoTok]
    /\ hdr = NoTok
    /\ tcpUp = TRUE
    /\ sil = [g \in Gens |-> FALSE]
    /\ sst = [s \in Sess |-> "idle"]
    /\ via = [s \in Sess |-> ""]
    /\ on = [s \in Sess |-> NoTok]
    /\ by = [s \in Sess |-> NoTok]
    /\ grace = [t \in Gens |-> FALSE]
    /\ endcut = FALSE
    /\ dead = [t \in Gens |-> FALSE]
    /\ dd = [s \in Sess |-> FALSE]
    /\ told = FALSE
    /\ pdead = [g \in Gens |-> FALSE]
    /\ livecut = FALSE
    /\ moved = FALSE
    /\ dropped = 0

\* The newest primary that is up: TCPDispatcher.Streams (leaveRotationLocked
\* falls back to the latest primary left).
Cur == IF \E g \in Gens : prim[g] = "up" THEN CHOOSE g \in Gens : prim[g] = "up" /\ \A h \in Gens : prim[h] = "up" => h <= g ELSE NoTok

\* RegisterStream with resumeToken: the agent names its parked link's
\* token; the relay resumes it when that primary is here and the agent's
\* (one agent here: the agent check is TestResumeTokenRefusesAnotherAgent),
\* not ended, not resumed, and its link has a connection, or when the
\* token's primary ended and its live connections are in their resume
\* grace (G7); else a new token.
\* The header echoes it (hdr); the agent adopts it later (Adopt) or drains
\* its park (AdoptRefused). dialNow asks for a link when none is up.
\* A resumed token's connections count whether live or dead (upLocked: the
\* relay cannot tell). When the agent closed TCP connections since its last
\* primary (told: x-nfltr-agent-link-gone), the relay closes the resumed
\* token's TCP connections bound before the agent closed them (dead), their
\* sessions cut at once; those bound since (the link's redial from the new
\* address) stay. The bugs: keep-dead (the code before: the dead ones kept,
\* their sessions wait for the liveness bound, which then ends the new
\* primary), drop-all (every TCP connection of the token closed).
Register(g) ==
    /\ prim[g] = "none" /\ tcpUp
    /\ IF g = 1 THEN TRUE ELSE aend[g - 1]
    \* The next primary connects once the end has parked the link
    \* (runTCPTunnel waits for lazyLink.end); the bug (end-async): end ran
    \* in its own goroutine, so the next primary could ask before the park.
    /\ pend.t = NoTok \/ Mutant = "end-async"
    /\ asked' = [asked EXCEPT ![g] = pk]
    /\ LET r == pk
           old == IF r # NoTok THEN bound[r] ELSE NoTok
           has == r # NoTok /\ (conn[r] \/ dead[r])
           live == old # NoTok /\ prim[old] = "up" /\ ~resumed[old] /\ has
           graced == r # NoTok /\ grace[r] /\ has
           ok == live \/ graced
           t == IF ok THEN r ELSE g
           drop == ok /\ told /\ Mutant # "keep-dead"
           all == drop /\ Mutant = "drop-all"
           cut == {s \in Sess : drop /\ sst[s] = "open" /\ via[s] = "link" /\ on[s] = r /\ (dd[s] \/ all)}
           conn2 == IF all THEN [conn EXCEPT ![r] = FALSE] ELSE conn
       IN /\ prim' = [prim EXCEPT ![g] = "up"]
          /\ dead' = IF drop THEN [dead EXCEPT ![r] = FALSE] ELSE dead
          /\ conn' = conn2
          /\ sst' = [s \in Sess |-> IF s \in cut THEN "cut" ELSE sst[s]]
          /\ livecut' = (livecut \/ \E s \in cut : ~dd[s])
          /\ dropped' = IF ~drop THEN dropped
                        ELSE IF \E s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ on[s] = r /\ ~dd[s] THEN 2
                        ELSE IF dropped = 0 THEN 1 ELSE dropped
          /\ told' = FALSE
          /\ tok' = [tok EXCEPT ![g] = t]
          /\ resumed' = IF live THEN [resumed EXCEPT ![old] = TRUE] ELSE resumed
          /\ grace' = IF graced THEN [grace EXCEPT ![r] = FALSE] ELSE grace
          /\ bound' = [bound EXCEPT ![t] = g]
          /\ dial' = [dial EXCEPT ![g] = ~conn2[t]]
          /\ hdr' = IF ok THEN t ELSE NoTok
    /\ lz' = [st |-> "none", t |-> NoTok]
    /\ UNCHANGED <<aend, pk, pkg, pend, tcpUp, sil, via, on, by, endcut, dd, pdead, moved>>

\* The agent reads its new primary's header (relay client tcp.go): it
\* adopts the parked link the relay resumed (lazyLink.adopt) while the park
\* still holds it and no dial of its own is out.
Adopt ==
    /\ hdr # NoTok /\ pk = hdr /\ lz.st = "none"
    /\ lz' = [st |-> "up", t |-> hdr] /\ pk' = NoTok /\ hdr' = NoTok
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, pkg, pend, asked, tcpUp, sil, sst, via, on, by, grace, endcut, nvars>>

\* A link connection of token t closes; its sessions are cut. redial: the
\* agent's up link redials it (its peerlink Node, linkBackoff), so its
\* lazy link is dialling again (finding HO-6: a trace). all: its dead
\* connections too (the relay closes every connection of t); else only
\* the live ones, a close the agent's side sees.
DropAll(t, redial, all) ==
    /\ conn' = [conn EXCEPT ![t] = FALSE]
    /\ dead' = IF all THEN [dead EXCEPT ![t] = FALSE] ELSE dead
    /\ sst' = [s \in Sess |-> IF sst[s] = "open" /\ via[s] = "link" /\ on[s] = t /\ (all \/ ~dd[s]) THEN "cut" ELSE sst[s]]
    /\ lz' = IF lz.t # t THEN lz
             ELSE IF redial /\ lz.st = "up" THEN [lz EXCEPT !.st = "dialing"]
             ELSE [st |-> "none", t |-> NoTok]
    /\ pk' = IF pk = t THEN NoTok ELSE pk
    /\ pend' = IF pend.t = t THEN [t |-> NoTok, g |-> NoTok] ELSE pend
    /\ grace' = IF dead'[t] THEN grace ELSE [grace EXCEPT ![t] = FALSE] \* nothing left to resume

DropAs(t, redial) == DropAll(t, redial, FALSE)
DropBody(t) == DropAs(t, FALSE)

\* adopt refused (a dial of the new primary is out: lazyLink.adopt's
\* dialing), or the park's TTL passed first: the parked link drains
\* (drainNow), its sessions cut; a later session asks for a dial.
AdoptRefused ==
    /\ hdr # NoTok /\ (pk # hdr \/ lz.st # "none")
    /\ hdr' = NoTok
    /\ IF pk # NoTok THEN DropBody(pk) ELSE UNCHANGED <<conn, sst, lz, pk, pend, grace, dead>>
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, dial, pkg, asked, tcpUp, sil, via, on, by, endcut, dd, told, pdead, livecut, moved, dropped>>

\* The agent dials on the request (lazyLink.open, run); the relay verifies
\* and binds the connection (agentLink.verify, bind), waking the waiters.
Dial(g) ==
    /\ prim[g] # "none" /\ ~aend[g] /\ dial[g] /\ lz.st = "none"
    /\ lz' = [st |-> "dialing", t |-> tok[g]]
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, pk, pkg, pend, asked, hdr, tcpUp, sil, sst, via, on, by, grace, endcut, nvars>>

Bind ==
    /\ lz.st = "dialing"
    /\ LET p == bound[lz.t] IN
         IF p # NoTok /\ prim[p] = "up"
            THEN /\ conn' = [conn EXCEPT ![lz.t] = TRUE]
                 /\ dial' = [dial EXCEPT ![p] = FALSE]
                 /\ lz' = [lz EXCEPT !.st = "up"]
            ELSE /\ lz' = [st |-> "none", t |-> NoTok]  \* refused: the agent gives up on this primary
                 /\ UNCHANGED <<conn, dial, grace, endcut>>
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, pk, pkg, pend, asked, hdr, tcpUp, sil, sst, via, on, by, grace, endcut, nvars>>

\* The agent's primary stream ends (its context): lazyLink.end takes an up
\* link off the primary (pend), then Park puts it in the park for the next
\* primary; a link parked before closes, its sessions cut.
AgentEnd(g) ==
    /\ prim[g] # "none" /\ ~aend[g]
    /\ \A h \in Gens : h > g => prim[h] = "none"
    /\ aend' = [aend EXCEPT ![g] = TRUE]
    /\ pend' = IF lz.st = "up" THEN [t |-> lz.t, g |-> g] ELSE pend
    /\ lz' = [st |-> "none", t |-> NoTok]
    /\ hdr' = NoTok \* an ended primary adopts nothing
    /\ UNCHANGED <<prim, tok, resumed, bound, conn, dial, pk, pkg, asked, tcpUp, sil, sst, via, on, by, grace, endcut, nvars>>

Park ==
    /\ pend.t # NoTok
    /\ pk' = pend.t /\ pkg' = pend.g
    /\ pend' = [t |-> NoTok, g |-> NoTok]
    /\ conn' = IF pk # NoTok /\ pk # pend.t THEN [conn EXCEPT ![pk] = FALSE] ELSE conn
    /\ sst' = [s \in Sess |-> IF sst[s] = "open" /\ via[s] = "link" /\ pk # NoTok /\ pk # pend.t /\ on[s] = pk /\ ~dd[s]
                                 THEN "cut" ELSE sst[s]]
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, dial, lz, asked, hdr, tcpUp, sil, via, on, by, grace, endcut, nvars>>

\* The relay's primary ends (unregister -> primaryEnded, CloseAll): its
\* frame-stream sessions are lost; its waiters wake. Its token's live
\* connections, unless a newer primary resumed them, are kept for a resume
\* grace (G7): the agent's next primary resumes them (Register), or the
\* grace's end closes them (GraceEnd). The code before (close-at-end,
\* finding 5) closed them here, cutting the sessions of a live link when
\* the agent's own end of the primary reached the relay first.
PrimEnd(g) ==
    /\ prim[g] = "up"
    /\ prim' = [prim EXCEPT ![g] = "ended"]
    /\ bound' = IF bound[tok[g]] = g THEN [bound EXCEPT ![tok[g]] = NoTok] ELSE bound
    /\ dial' = [dial EXCEPT ![g] = FALSE]
    /\ LET t == tok[g]
           mine == ~resumed[g] /\ Mutant # "keep-conns"
           keep == mine /\ (conn[t] \/ dead[t]) /\ Mutant # "close-at-end"
           close == mine /\ ~keep
           cut == {s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ on[s] = t /\ close}
       IN
         /\ conn' = IF close THEN [conn EXCEPT ![t] = FALSE] ELSE conn
         /\ dead' = IF close THEN [dead EXCEPT ![t] = FALSE] ELSE dead
         /\ grace' = IF keep THEN [grace EXCEPT ![t] = TRUE] ELSE grace
         /\ endcut' = (endcut \/ cut # {})
         /\ sst' = [s \in Sess |->
                      IF sst[s] = "open" /\ via[s] = "grpc" /\ on[s] = g THEN "lost"
                      ELSE IF s \in cut THEN "cut"
                      ELSE sst[s]]
    /\ UNCHANGED <<aend, tok, resumed, lz, pk, pkg, pend, asked, hdr, tcpUp, sil, via, on, by, dd, told, pdead, livecut, moved, dropped>>

\* The resume grace of token t ends with no primary resuming it
\* (primaryEnded's timer): its connections close, their sessions cut.
GraceEnd(t) ==
    /\ grace[t]
    /\ DropAll(t, FALSE, TRUE)
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, dial, pkg, asked, hdr, tcpUp, sil, via, on, by, endcut, dd, told, pdead, livecut, moved, dropped>>

\* A link connection closes: the park's TTL, the agent's stop, the network.
LinkDrop(t) ==
    /\ conn[t] /\ \E redial \in BOOLEAN : DropAs(t, redial)
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, dial, pkg, asked, hdr, tcpUp, sil, via, on, by, endcut, dd, told, pdead, livecut, moved, dropped>>

\* A link connection dead past its liveness timeout (link.ErrDeadPeer on
\* TCP, QUIC's idle timeout). A silent TCP link means the agent's TCP path
\* is dead, its frame streams with it: agentLink.silent ends the primary
\* bound to the token (sil; SilentEnds). A QUIC link rides UDP, another
\* path: its silence only unbinds it, and the frame streams' own liveness
\* (heartbeats again once no link vouches for them) judges TCP.
Silent(t, tr) ==
    /\ conn[t] /\ DropBody(t)
    /\ tr = "tcp" => ~tcpUp
    /\ sil' = IF (tr = "tcp" \/ Mutant = "quic-silent-ends") /\ bound[t] # NoTok
                 THEN [sil EXCEPT ![bound[t]] = TRUE] ELSE sil
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, dial, pkg, asked, hdr, tcpUp, via, on, by, endcut, dd, told, pdead, livecut, moved, dropped>>

\* The relay's dead connections of token t go silent past their liveness
\* timeout (link.ErrDeadPeer): closed, their sessions cut, and
\* agentLink.silent ends the primary bound to t, whichever it is now.
DeadSilent(t) ==
    /\ dead[t]
    /\ dead' = [dead EXCEPT ![t] = FALSE]
    /\ sst' = [s \in Sess |-> IF sst[s] = "open" /\ via[s] = "link" /\ on[s] = t /\ dd[s] THEN "cut" ELSE sst[s]]
    /\ sil' = IF bound[t] # NoTok THEN [sil EXCEPT ![bound[t]] = TRUE] ELSE sil
    /\ grace' = IF conn[t] THEN grace ELSE [grace EXCEPT ![t] = FALSE]
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, lz, pk, pkg, pend, asked, hdr, tcpUp, via, on, by, endcut, dd, told, pdead, livecut, moved, dropped>>

\* The agent's host loses the address its TCP connections to the relay
\* left from (relay client watchNet, lane NATREBIND): the agent closes
\* them all (CloseRelayConnsNotOn), but no close reaches the relay, which
\* keeps them (dead) and the sessions on them. The agent's up link
\* redials from the new address (its peerlink Node), its primaries' paths
\* are dead (pdead), and its next primary says so (told). The agent link
\* here is TCP: a QUIC link migrates, nothing of it dies.
NetChange ==
    /\ NetMoves = 1 /\ tcpUp /\ ~moved
    /\ moved' = TRUE /\ told' = TRUE
    /\ dead' = [t \in Gens |-> dead[t] \/ conn[t]]
    /\ conn' = [t \in Gens |-> FALSE]
    /\ dd' = [s \in Sess |-> dd[s] \/ (sst[s] = "open" /\ via[s] = "link")]
    /\ pdead' = [g \in Gens |-> pdead[g] \/ prim[g] # "none"]
    /\ lz' = IF lz.st = "up" THEN [lz EXCEPT !.st = "dialing"] ELSE lz
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, dial, pk, pkg, pend, asked, hdr, tcpUp, sil, sst, via, on, by, grace, endcut, livecut, dropped>>

\* The agent's TCP path dies, for the rest of the run (no reconnect over it).
PathDown ==
    /\ tcpUp /\ tcpUp' = FALSE
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, lz, pk, pkg, pend, asked, hdr, sil, sst, via, on, by, grace, endcut, nvars>>

Arrive(s) ==
    /\ sst[s] = "idle"
    /\ sst' = [sst EXCEPT ![s] = "arrived"]
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, lz, pk, pkg, pend, asked, hdr, tcpUp, sil, via, on, by, grace, endcut, nvars>>

\* attach: the session on primary p's frame streams, or, when p takes no
\* more (addSession refuses an ending stream), on the newest primary; none
\* left: refused offline.
Attach(s, p) ==
    /\ LET q == IF prim[p] = "up" \/ Mutant = "attach-ended" THEN p ELSE Cur IN
       IF q = NoTok
          THEN sst' = [sst EXCEPT ![s] = "refused"] /\ UNCHANGED <<via, on, grace, endcut, dd>>
          ELSE /\ sst' = [sst EXCEPT ![s] = "open"]
               /\ via' = [via EXCEPT ![s] = "grpc"]
               /\ on' = [on EXCEPT ![s] = q]
               /\ UNCHANGED dd
    /\ UNCHANGED by

\* agentLink.open on p's token: the link, counted on p; or, when node.Open
\* fails (the connection draining after GOAWAY or closing, the dial wait),
\* the frame streams (handleLocalConn's attach). The agent answers a link
\* session in its own context, also on a link in the park (newLinkSessions:
\* park.ctx); the bug (park-primary-ctx, RECONNFLAKE): it dialled the
\* target in its ended primary's context and refused the open.
OnLinkOr(s, p) ==
    \/ /\ sst' = [sst EXCEPT ![s] = IF Mutant = "park-primary-ctx" /\ pk = tok[p] THEN "refused" ELSE "open"]
       /\ via' = [via EXCEPT ![s] = "link"]
       /\ on' = [on EXCEPT ![s] = tok[p]]
       /\ by' = [by EXCEPT ![s] = p]
       \* on a live connection of the token or a dead one (the relay cannot tell)
       /\ \E d \in {x \in BOOLEAN : IF x THEN dead[tok[p]] ELSE conn[tok[p]]} : dd' = [dd EXCEPT ![s] = d]
    \/ Attach(s, p)

\* handleLocalConn -> agentLink.open on the current primary p: the link when
\* p's token has a connection; else ask the agent to dial (once) and wait.
Place(s) ==
    /\ sst[s] = "arrived"
    /\ LET p == Cur IN
         IF p = NoTok
            THEN /\ sst' = [sst EXCEPT ![s] = "refused"]
                 /\ UNCHANGED <<dial, via, on, by, grace, endcut, dd>>
         ELSE IF conn[tok[p]] \/ dead[tok[p]]
            THEN OnLinkOr(s, p) /\ UNCHANGED dial
         ELSE /\ sst' = [sst EXCEPT ![s] = "wait"]
              /\ on' = [on EXCEPT ![s] = p]
              /\ dial' = [dial EXCEPT ![p] = TRUE]
              /\ UNCHANGED <<via, by, grace, endcut, dd>>
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, lz, pk, pkg, pend, asked, hdr, tcpUp, sil, grace, endcut, dead, told, pdead, livecut, moved, dropped>>

\* The wait ends: a connection bound or the primary ended (the request
\* closed), or agentLinkDialWait passed. Then the link of p's token if it
\* has a connection, else attach.
Wake(s) ==
    /\ sst[s] = "wait"
    /\ LET p == on[s] IN
         /\ ~dial[p] \/ Mutant # "wait-forever"
         /\ IF conn[tok[p]] \/ dead[tok[p]] THEN OnLinkOr(s, p) ELSE Attach(s, p)
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, lz, pk, pkg, pend, asked, hdr, tcpUp, sil, grace, endcut, dead, told, pdead, livecut, moved, dropped>>

End(s) ==
    /\ sst[s] = "open"
    /\ sst' = [sst EXCEPT ![s] = "done"]
    /\ UNCHANGED <<prim, aend, tok, resumed, bound, conn, dial, lz, pk, pkg, pend, asked, hdr, tcpUp, sil, via, on, by, grace, endcut, nvars>>

Next ==
    \/ \E g \in Gens : Register(g) \/ Dial(g) \/ AgentEnd(g) \/ PrimEnd(g)
    \/ Bind \/ Park \/ Adopt \/ AdoptRefused \/ PathDown \/ NetChange
    \/ \E t \in Gens : LinkDrop(t) \/ GraceEnd(t) \/ DeadSilent(t) \/ \E tr \in {"tcp", "quic"} : Silent(t, tr)
    \/ \E s \in Sess : Arrive(s) \/ Place(s) \/ Wake(s) \/ End(s)

Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ \A s \in Sess : WF_vars(Place(s)) /\ WF_vars(Wake(s))
                 /\ \A g \in Gens : WF_vars(sil[g] /\ PrimEnd(g))
                 /\ \A t \in Gens : WF_vars(GraceEnd(t))

-----------------------------------------------------------------------------
\* A session runs on frame streams only of a primary that is up (one that
\* ended lost them), on the link only through a connection that is there.
PlacedOnLive ==
    \A s \in Sess : sst[s] = "open" =>
        IF via[s] = "grpc" THEN prim[on[s]] = "up"
        ELSE IF dd[s] THEN dead[on[s]] ELSE conn[on[s]]

\* A relay link connection belongs to a token an up primary holds, or to
\* one in its resume grace (G7).
NoOrphanLink == \A t \in Gens : conn[t] \/ dead[t] => grace[t] \/ \E g \in Gens : tok[g] = t /\ prim[g] = "up"

\* What the relay counts as the agent carrying sessions (carriesSessions:
\* a rebalance moves only an agent carrying none, agent_rebalance.go
\* moveAgent): every primary of the agent here, the sessions on its frame
\* streams, and the link sessions of the token it holds (bound), whichever
\* primary they opened through. The bugs (finding HO-3): link sessions
\* counted on the primary they opened through, which a resume leaves
\* behind (count-per-primary); the newest primary only (carries-newest).
CarriesOn(g) ==
    \E s \in Sess :
        /\ sst[s] = "open"
        /\ \/ via[s] = "grpc" /\ on[s] = g
           \/ /\ via[s] = "link"
              /\ IF Mutant = "count-per-primary" THEN by[s] = g
                 ELSE on[s] = tok[g] /\ bound[tok[g]] = g
\* A graced token's link sessions count too (G7; the bug carries-no-grace:
\* only tokens a primary holds).
CarriesGraced ==
    Mutant # "carries-no-grace" /\ \E s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ grace[on[s]]
Carries ==
    IF Mutant = "carries-newest" THEN Cur # NoTok /\ CarriesOn(Cur)
    ELSE CarriesGraced \/ \E g \in Gens : prim[g] = "up" /\ CarriesOn(g)
CarriesExact == Carries <=> \E s \in Sess : sst[s] = "open"

\* An open the relay placed on the link is answered by the agent: only
\* one with no stream for it is refused (finding 42).
LinkOpensAnswered == \A s \in Sess : sst[s] = "refused" => via[s] # "link"

\* A primary ends for its link's silence only when its TCP path is dead:
\* a QUIC link's silence says nothing of TCP (finding HO-2).
\* After the agent's address went, the path of its primaries from before is
\* dead while its new one is up (pdead).
SilenceOnDeadPath == \A g \in Gens : sil[g] => ~tcpUp \/ pdead[g]

\* The agent offers its parked link to every primary after the one whose
\* end parked it: a newer primary that did not ask to resume it left it to
\* drain at the park's TTL, its sessions cut (end-async).
ParkOffered == pk # NoTok => \A h \in Gens : h > pkg /\ prim[h] # "none" => asked[h] = pk

\* A primary's end never cuts the sessions of a live link: the link waits
\* for the agent's next primary in its grace (G7; close-at-end: finding 5).
ResumeNotCut == ~endcut

\* After the agent's address went: a primary of its new path never holds a
\* token whose dead connections the relay still holds, so a session on one
\* ends at the resume, not at the liveness bound, and that bound never
\* ends the new primary (keep-dead).
DeadRetired == \A t \in Gens : dead[t] => \A g \in Gens : prim[g] = "up" /\ tok[g] = t => pdead[g]

\* A resume cuts no session on a live connection: one the link redialled
\* from the new address goes on (drop-all).
ResumeKeepsLive == ~livecut

\* A grace ends: resumed, dropped or timed out.
GraceEnds == \A t \in Gens : grace[t] ~> ~grace[t]

Placed == \A s \in Sess : sst[s] = "arrived" ~> sst[s] \notin {"arrived", "wait"}

\* A silent link's primary ends (sendLoop's errAgentLinkSilent).
SilentEnds == \A g \in Gens : sil[g] ~> prim[g] = "ended"

\* Witnesses (make spec-mutants): each must be violated, so the states the
\* invariant named beside it guards are reached.
WitnessLinkOpen == ~\E s \in Sess : sst[s] = "open" /\ via[s] = "link"                 \* PlacedOnLive
WitnessResumed == ~\E g \in Gens : resumed[g] /\ prim[g] = "ended" /\ conn[tok[g]]     \* NoOrphanLink
WitnessCarryOld == ~\E s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ prim[by[s]] = "ended" \* CarriesExact
WitnessFallback == ~\E s \in Sess : sst[s] = "open" /\ via[s] = "grpc" /\ conn[tok[on[s]]] \* PlacedOnLive (HO-4)
WitnessSilent == ~\E g \in Gens : sil[g]                                                \* SilenceOnDeadPath
WitnessEndUnparked == pend.t = NoTok                                                   \* ParkOffered
WitnessGraceResumed == ~\E s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ prim[by[s]] = "ended" /\ ~resumed[by[s]] /\ bound[on[s]] # NoTok \* ResumeNotCut
WitnessDeadOpen == ~\E s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ dd[s]           \* DeadRetired
WitnessDropKeptLive == dropped # 2                                                     \* ResumeKeepsLive
WitnessParkedOpen == ~\E s \in Sess : sst[s] = "open" /\ via[s] = "link" /\ on[s] = pk   \* LinkOpensAnswered
=============================================================================
