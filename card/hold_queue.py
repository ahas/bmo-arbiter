"""The hold's queue (docs/node-arbiter.md, 「The hold」): the tickets asked, whose turn it is and when it
passes."""

from __future__ import annotations

import asyncio
import os
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

from occupants import ANY, DESKTOP, Occupants, declared_service, lock_holders, lock_waiters, rank_names, say, start_tick

# How long an answer of the hold (docs/node-arbiter.md, 「The hold」) is held open for a waiter before it says
# the ticket still waits.
TURN_HOLD_OPEN_S = float(os.environ.get("CARD_TURN_HOLD_OPEN_S", "20"))
# How often a held answer looks again at a lock that may have freed with nobody giving a ticket back, and at
# its asker's connection.
TURN_LOOK_S = 0.25
# How often the queue is looked over with nobody asking.
TURN_TIDY_S = 1.0
# How often a waiter in this process asks again.
TURN_POLL_S = 0.5
# What a hold is counted at before a service has held the card here.
DEFAULT_HOLD_S = 10.0
# What a ticket waits behind a resting turn that said nothing of how long letting go takes it.
REST_GIVE_WAY_S = 1.0
# How long the places of the master's demands stand once it stops handing them (docs/node-arbiter.md, 「Places
# of the master's demands」).
PLACES_LAPSE_S = 10.0


class AskerGone(Exception):
    """A held-open answer reaches nobody: its asker closed the connection, its ticket given back, or the
    process its new ticket named ended."""


@dataclass(frozen=True)
class Process:
    """The process a ticket ends with: its pid, and the tick it started at."""
    pid: int
    tick: int


@dataclass
class Ticket:
    """One occupant waiting for the card, or given its turn: who, where it stands, when it asked, and when its
    turn came."""
    id: int
    service: str
    asked: float
    granted: float | None = None
    # Whether its holder has been seen holding the lock since its turn came: letting it go then ends the turn.
    took: bool = False
    # A ticket of this process's own — the desktop's, a lent hold's — which takes the lock at once when
    # its turn comes and is given back by this process, never dropped for silence.
    local: bool = False
    # What the occupant said it will use and its own reference, shown in the state and weighing nothing.
    need: dict | None = None
    ref: str | None = None
    # The seconds the occupant takes to let go once told, where its turn gives way (docs/node-arbiter.md,
    # 「Giving way」); None for a turn held to its end.
    gives_way_s: float | None = None
    # A ticket asked with no request in hand, only to rest on a free card (docs/node-arbiter.md, 「Resting」).
    rest: bool = False
    # A ticket for work nobody waits for: it stands behind every request and gives its turn up to one
    # (docs/node-arbiter.md, 「Background tickets」).
    background: bool = False
    # A turn with nothing left to serve, its weights kept on the card, since when; and since when the turn
    # has been in use, from its grant or from the request that ended its rest.
    resting: bool = False
    rested_at: float | None = None
    busy_since: float | None = None
    # A claimant's ticket: whether it may claim, no longer waiting behind the master's demands that came before
    # it (docs/node-arbiter.md, 「Claimants」).
    admitted: bool = False
    # None for a ticket that outlives whoever asked for it.
    process: Process | None = None
    # A turn held until the process it names ends, never resting (docs/node-arbiter.md, 「A service that stands on the card」).
    until_exit: bool = False


@dataclass(frozen=True)
class Place:
    """A demand of the master's in the card's line (docs/node-arbiter.md, 「Places of the master's demands」): its
    service, its demand's id, when it arrived by this node's clock, and whether it holds the card or waits."""
    service: str
    demand: int
    asked: float
    granted: bool

    def shown(self, now: float) -> dict:
        return {"serviceName": self.service, "demandId": self.demand, "waitedMs": to_ms(now - self.asked),
                "granted": self.granted}


def handed_places(body: object) -> list[tuple[str, int, float, bool]]:
    """The places a `PUT /card/places` hands, each its service, its demand's id, how long it has waited in
    seconds, and whether it is granted; ValueError where the body is not that shape."""
    if not isinstance(body, dict) or not isinstance(body.get("places"), list):
        raise ValueError("the body is not an object of places")
    handed = []
    for one in body["places"]:
        if not isinstance(one, dict):
            raise ValueError("a place is not an object")
        service, demand, waited, granted = one.get("serviceName"), one.get("demandId"), one.get("waitedMs"), one.get("granted")
        if not isinstance(service, str) or not service:
            raise ValueError("a place's serviceName is not a service's name")
        if not isinstance(demand, int) or isinstance(demand, bool):
            raise ValueError("a place's demandId is not a whole number")
        if not isinstance(granted, bool):
            raise ValueError("a place's granted is not true or false")
        handed.append((service, demand, asked_ms(waited, "waitedMs") or 0.0, granted))
    return handed


class Turns:
    """The queue every occupant waits in for the card (docs/node-arbiter.md, 「The hold」). The head of the
    queue, by the occupants' order, then a service seated here, then by who asked first, is given its turn once no claim stands and
    nothing holds the lock; it then takes the lock itself and gives the ticket back once it has let go. No
    silence drops a ticket: it stands until it is given back, its asker or the process it named is found
    gone, or its holder lets the lock go; a turn given stays its ticket's however long it goes untaken. How
    long a wait will be is counted from how long each service has held the card before.

    The queue is one of requests (docs/node-arbiter.md, 「One queue of requests」): a ticket stands by the arrival
    of the request it is for, and a holder asks after each request whether its next one still stands
    first. A waiter may have its answer held open until its turn is given, which happens the moment the
    holder gives its ticket back (「Handing on」). Within one rank nothing passes a turn on time: it passes at
    its holder's request boundary, its rest or its giving the ticket back (「One rank taking turns」).

    A claimant's tickets stand apart (docs/node-arbiter.md, 「Claimants」): while one is in the queue nobody else is
    given a turn, and every one is granted once `claim_holds` says the lock is held for the claim. The lock
    is the arbiter's, so such a ticket never passes on for a lock not taken, and it stands until its agent
    gives it back or the process it named ends.

    A turn with nothing left to serve rests (docs/node-arbiter.md, 「Resting」): it keeps the lock with its weights on
    the card and gives way to any ticket that waits for a request, whatever its rank, and to a process
    waiting for the lock under a service that has a place. A ticket asked only to rest stands after every
    other, is granted only to a card nobody else wants, and makes nobody give way.

    A background ticket (docs/node-arbiter.md, 「Background tickets」) stands behind every request's, is given
    no turn while any place stands, and its turn gives way to any request or place.

    The master's demands stand in the line by the places it hands (docs/node-arbiter.md, 「Places of the
    master's demands」): a waiting place is never granted, holds back every ticket behind it, ends a turn's
    keep and a rest as a waiting ticket would, and a claimant's ticket waits behind the places of demands
    asked before it until they are gone or its claimant's bound passes. A service with a granted place is
    seated: no waiting place holds it back, it stands first of its rank, and its rest gives way only to a
    higher rank, another seated service or a claim. Places lapse once the master stops handing them."""

    def __init__(self, occupants: Occupants, lock: Path, claimed: Callable[[], str | None],
                 holders: Callable[[Path, int], list[int]] | None = None, clock: Callable[[], float] = time.monotonic,
                 claim_holds: Callable[[], bool] = lambda: False, hold_open_s: float = TURN_HOLD_OPEN_S,
                 waiters: Callable[[Path, int], list[int]] | None = None,
                 declared: Callable[[int], str | None] = declared_service,
                 started: Callable[[int], int | None] = start_tick,
                 yields_by_process: Callable[[], frozenset[str]] = frozenset) -> None:
        self.occupants = occupants
        self.lock = lock
        # The claimant whose claim stands, or None.
        self.claimed = claimed
        self.claim_holds = claim_holds
        self.holders = holders or lock_holders
        # The processes waiting for the lock: a service that asks for no turn, asking for the card.
        self.waiters = waiters or lock_waiters
        self.declared = declared
        self.started = started
        self.yields_by_process = yields_by_process
        self.clock = clock
        self.hold_open_s = hold_open_s
        self.tickets: dict[int, Ticket] = {}
        self.typical: dict[str, float] = {}
        # The last ticket id given: each next one larger, and never below the epoch milliseconds it is given at.
        self.last_id = 0
        self.guard = threading.Lock()
        # Woken whenever a turn may have changed hands, so an answer held open goes out at once.
        self.changed = threading.Condition(self.guard)
        # The arbiter is stopping: no turn is given any more, and every answer held open goes out as its
        # ticket stands (docs/api.md, 「A stop」).
        self.draining = False
        # The places of the master's demands as last handed, and when.
        self.places: list[Place] = []
        self.places_at: float | None = None

    def _order(self) -> list[Ticket]:
        """The queue in its order: the ticket whose turn it is first, then by each one's place in line, the
        background tickets after every request's and those asked only to rest after every other."""
        def where(ticket: Ticket) -> tuple[int, int, tuple[int, bool, float]]:
            behind = 0 if ticket.granted is not None else 2 if ticket.rest else 1 if ticket.background else 0
            return (0 if ticket.granted is not None else 1, behind, self._line(ticket.service, ticket.asked))
        return sorted(self.tickets.values(), key=where)

    def _tidy(self) -> None:
        """Ends the tickets nobody will give back: one whose process has gone, and a turn whose holder took
        the lock and let it go. A turn given whose lock is still held stays, since the command it wraps may
        hold the lock past its process. Nothing is dropped for silence (docs/node-arbiter.md, 「The hold」)."""
        held = bool(self.holders(self.lock, os.getpid()))
        ended = False
        for ticket in list(self.tickets.values()):
            # This process's own tickets end only by being given back.
            if ticket.local:
                continue
            claimant = self.occupants.claims_by_ticket(ticket.service)
            # A claimant's lock is the arbiter's own, so it says nothing of the claimant's process.
            locked = ticket.granted is not None and held and not claimant
            if ticket.process is not None and not locked and self.started(ticket.process.pid) != ticket.process.tick:
                used = ticket.took or (claimant and ticket.granted is not None)
                self._drop(ticket, f"process {ticket.process.pid} is gone", used)
                ended = True
            elif claimant or ticket.granted is None:
                continue
            elif held:
                ticket.took = True
            elif ticket.took:
                self._drop(ticket, "it let the lock go without giving the ticket back", used=True)
                ended = True
        if ended:
            self.changed.notify_all()

    def _drop(self, ticket: Ticket, why: str, used: bool) -> None:
        """A ticket ended without being given back, and the record of it. Called under the guard."""
        if ticket.granted is not None:
            stood = "using the card" if used else "given its turn and never using it"
        else:
            stood = "asking to rest" if ticket.rest else "waiting"
        # A turn that never used the card says nothing of how long its service holds it.
        if not used:
            ticket.busy_since = None
        self._end(ticket)
        say(f"turns: ticket {ticket.id} of {ticket.service}, {stood}, ended: {why}")

    async def run(self) -> None:
        """The queue looked over with nobody asking, so a ticket nobody will give back holds nobody up."""
        while True:
            with self.guard:
                self._tidy()
                self._grant()
            await asyncio.sleep(TURN_TIDY_S)

    def _asking(self) -> list[Ticket]:
        """The tickets waiting for a turn for a request, in the queue's order: those asked only to rest wait
        for nobody, nor does a background ticket, and a claimant's ticket not yet admitted waits behind the
        master's demands."""
        return [ticket for ticket in self._standing()
                if ticket.granted is None and not ticket.rest and not ticket.background]

    def _standing(self) -> list[Ticket]:
        """The queue in its order but for a claimant's tickets not yet admitted."""
        return [ticket for ticket in self._order() if not self._held_claimant(ticket)]

    def _held_claimant(self, ticket: Ticket) -> bool:
        return self.occupants.claims_by_ticket(ticket.service) and not ticket.admitted

    def _live_places(self) -> list[Place]:
        """The places as last handed, none once they have lapsed."""
        if self.places_at is None or self.clock() - self.places_at > PLACES_LAPSE_S:
            return []
        return self.places

    def _rank(self, service: str) -> int:
        """Where the service stands in the occupants' order, one with no place there after every one that has."""
        rank = self.occupants.rank(service)
        return len(self.occupants.order) + 1 if rank is None else rank

    def _seated(self) -> set[str]:
        """The services a demand of the master's holds the card for."""
        return {place.service for place in self._live_places() if place.granted}

    def _line(self, service: str, asked: float) -> tuple[int, bool, float]:
        """Where a request stands in line: by its service's rank, a seated service first, then by arrival."""
        return (self._rank(service), service not in self._seated(), asked)

    def _waiting_places(self, service: str) -> list[Place]:
        """The waiting places of another service than this one with a place among the occupants, in line order;
        none for a seated service, whose demand no waiting one is granted over."""
        if service in self._seated():
            return []
        waiting = [place for place in self._live_places() if not place.granted and place.service != service
                   and self.occupants.rank(place.service) is not None]
        return sorted(waiting, key=lambda place: self._line(place.service, place.asked))

    def _places_ahead(self, ticket: Ticket) -> list[Place]:
        """The places a ticket stands behind: for a background ticket every one, waiting or granted, its own
        service's too; else the waiting ones, all where it asks only to rest, or those ahead of it in line."""
        if ticket.background:
            return self._live_places()
        mine = self._line(ticket.service, ticket.asked)
        return [place for place in self._waiting_places(ticket.service)
                if ticket.rest or self._line(place.service, place.asked) < mine]

    def _places_before(self, ticket: Ticket) -> list[Place]:
        """The places, waiting or granted, of demands of another service asked before the ticket: what a
        claimant's ticket waits behind."""
        return [place for place in self._live_places() if place.service != ticket.service and place.asked < ticket.asked]

    def _admit(self) -> None:
        """Each claimant's ticket admitted once its claim stands already, no place asked before it stands, or
        its claimant's bound has passed since it was asked (docs/node-arbiter.md, 「Claimants」)."""
        now = self.clock()
        for ticket in self.tickets.values():
            if not self._held_claimant(ticket):
                continue
            if (self.claimed() == ticket.service or not self._places_before(ticket)
                    or now - ticket.asked >= self.occupants.waits_behind_s(ticket.service)):
                ticket.admitted = True
                self.changed.notify_all()

    def waits_for(self, ticket: Ticket) -> list[str]:
        """The services of the places a waiting ticket is held behind, each once."""
        if ticket.granted is not None:
            return []
        behind = self._places_before(ticket) if self._held_claimant(ticket) else self._places_ahead(ticket)
        return list(dict.fromkeys(place.service for place in behind))

    def hand_places(self, handed: list[tuple[str, int, float, bool]]) -> list[dict]:
        """The places the master hands, replacing those it handed before; the places as kept."""
        with self.guard:
            now = self.clock()
            self.places = [Place(service, demand, now - max(0.0, waited_s), granted)
                           for service, demand, waited_s, granted in handed]
            self.places_at = now
            self._grant()
            self.changed.notify_all()
            return [place.shown(now) for place in self.places]

    def _grant(self) -> None:
        self._admit()
        if self.draining:
            return
        claiming = [ticket for ticket in self.tickets.values()
                    if self.occupants.claims_by_ticket(ticket.service) and ticket.admitted]
        if claiming:
            if self.claim_holds():
                now = self.clock()
                for ticket in claiming:
                    if ticket.granted is None:
                        ticket.granted = now
            return
        if self.claimed() is not None or any(ticket.granted is not None for ticket in self.tickets.values()):
            return
        if self.holders(self.lock, os.getpid()):
            return
        now = self.clock()
        # A ticket asked only to rest has the card only where nobody asks for it for a request.
        order = self._asking() or [ticket for ticket in self._standing()
                                   if not (ticket.background and self._places_ahead(ticket))]
        # A waiting place of the master's demands ahead of the head holds the whole line behind it.
        if order and not self._places_ahead(order[0]):
            granted = order[0]
            granted.granted = now
            if granted.rest:
                granted.resting, granted.rested_at, granted.busy_since = True, now, None
            else:
                granted.busy_since = now
            self.changed.notify_all()

    def _keeps(self, ticket: Ticket, next_waited_s: float) -> bool:
        """Whether a holder's next request still stands first in the queue: no claim stands, and no waiting
        ticket or place stands ahead of it in line (docs/node-arbiter.md, 「One queue of requests」, 「One rank
        taking turns」). How long the turn has been in use does not count."""
        if ticket.granted is None or self.claimed() is not None:
            return False
        if ticket.background:
            return self._give_way_for(ticket) is None
        mine = self._line(ticket.service, self.clock() - max(0.0, next_waited_s))
        if any(self._line(place.service, place.asked) < mine for place in self._waiting_places(ticket.service)):
            return False
        waiting = [other for other in self._asking() if other is not ticket]
        return all(self._line(other.service, other.asked) >= mine for other in waiting)

    def standing_service(self) -> str | None:
        """The service that stays on the card until its process ends (docs/node-arbiter.md, 「A service
        that stands on the card」): one yielding by its process whose turn is held until its process ends
        and does not rest, or, where no turn is given, one whose process holds the lock with no ticket of
        its own in line. A background ticket, or one naming a process that holds no lock, is another's
        asking under its name. Called under the guard."""
        listed = self.yields_by_process()
        granted = [ticket for ticket in self.tickets.values() if ticket.granted is not None]
        if granted:
            return next((ticket.service for ticket in granted
                         if ticket.until_exit and not ticket.resting and ticket.service in listed), None)
        holders = self.holders(self.lock, os.getpid())
        for pid in holders:
            service = self.declared(pid)
            if service in listed and not any(
                    ticket.service == service and not ticket.background
                    and (ticket.process is None or ticket.process.pid in holders)
                    for ticket in self.tickets.values()):
                return service
        return None

    def _blocked_by(self, ticket: Ticket) -> dict | None:
        """Why a waiting ticket can never have its turn, and None where it can: a service stands on the
        card and nothing makes it go down for this ticket. `askAs` names whom it would go down for, the
        earliest tier first; a service yielding by its process is not among them, since it takes the card
        over and does not give it back. A service's own process waiting to run, one that declares the name its
        ticket is asked under and asks no background one, waits as long as it takes and is never told so."""
        if ticket.granted is not None or ticket.rest or self.occupants.claims_by_ticket(ticket.service):
            return None
        if not ticket.background and ticket.process is not None and self.declared(ticket.process.pid) == ticket.service:
            return None
        standing = self.standing_service()
        if standing is None or not (ticket.background or ticket.service == standing
                                    or self.occupants.later(ticket.service, standing)):
            return None
        left_out = {ANY, DESKTOP, standing, *self.yields_by_process()}
        return {"serviceName": standing,
                "askAs": [name for name in self.occupants.names()
                          if name not in left_out and not self.occupants.is_claimant(name)
                          and not self.occupants.later(name, standing)]}

    def _held_open(self, ticket: Ticket, wait_s: float, holding: bool = False,
                   gone: Callable[[], bool] | None = None, was_blocked: bool = False) -> None:
        """The answer held until there is news for it or the wait passes: for a waiting ticket its turn given,
        looking again at a lock that may have freed with nobody saying so, or its turn found never to come
        where it was not so already (`was_blocked`); for a turn that gives way and was
        already `holding` when asked after, the moment it is to give way (docs/node-arbiter.md, 「Handing on」).
        An asker whose connection closes meanwhile (`gone`) gives its ticket back there and then, and hears
        AskerGone. Called under the guard, which the wait gives up meanwhile."""
        deadline = time.monotonic() + min(max(0.0, wait_s), self.hold_open_s)

        def nothing_new() -> bool:
            # A stop answers every answer held open as its ticket stands, rather than wait out the turn.
            if self.draining or self.tickets.get(ticket.id) is not ticket:
                return False
            if not holding:
                return ticket.granted is None and (was_blocked or self._blocked_by(ticket) is None)
            return (ticket.gives_way_s is not None or ticket.resting) and self._give_way_for(ticket) is None

        while nothing_new():
            left = deadline - time.monotonic()
            if left <= 0:
                return
            self.changed.wait(min(TURN_LOOK_S, left))
            if gone is not None and gone() and self.tickets.get(ticket.id) is ticket:
                self._end(ticket)
                self._grant()
                self.changed.notify_all()
                raise AskerGone()
            self._tidy()
            self._grant()

    def _above(self, ticket: Ticket, other: Ticket) -> bool:
        """Whether a ticket's occupant stands above another's."""
        mine, theirs = self.occupants.rank(ticket.service), self.occupants.rank(other.service)
        return mine is not None and (theirs is None or mine < theirs)

    def _rest_yields(self, holder: Ticket, service: str) -> bool:
        """Whether a resting turn gives way to this service: any one, unless its holder is seated, then only a
        seated one or one of a higher rank."""
        seated = self._seated()
        return holder.service not in seated or service in seated or self._rank(service) < self._rank(holder.service)

    def _give_way_for(self, ticket: Ticket) -> str | None:
        """Who a turn that gives way, or one resting, is to let go for: the claimant whose claim stands, else
        for a resting turn the first occupant waiting for a request that it gives way to, and for a turn that
        gives way the highest occupant above it waiting; never one of its own rank in the middle of a request
        (docs/node-arbiter.md, 「One rank taking turns」). A background turn gives way to any request or place,
        and a resting one to a background ticket too while no place stands. None where it keeps the card."""
        if ticket.granted is None or (ticket.gives_way_s is None and not ticket.resting):
            return None
        claimant = self.claimed()
        if claimant is not None:
            return claimant
        if ticket.background:
            wanting = [*self._asking(), *self._live_places()]
            return wanting[0].service if wanting else None
        waiting = [other for other in self._asking()
                   if (self._rest_yields(ticket, other.service) if ticket.resting else self._above(other, ticket))]
        if waiting:
            return waiting[0].service
        mine = self._rank(ticket.service)
        places = [place for place in self._waiting_places(ticket.service)
                  if ticket.resting or self._rank(place.service) < mine]
        if places:
            return places[0].service
        # A rest gives way to a process waiting for the lock too: a service that asks for no turn asks for
        # the card in the kernel's table (docs/node-arbiter.md, 「The shared card lock」, 「Resting」).
        if ticket.resting:
            for pid in self.waiters(self.lock, os.getpid()):
                service = self.declared(pid)
                if (service is not None and service != ticket.service and self.occupants.rank(service) is not None
                        and self._rest_yields(ticket, service)):
                    return service
            # A place holds every background ticket back, so letting go for one would leave the card empty.
            if not self._live_places():
                return next((other.service for other in self._standing()
                             if other.background and other.granted is None), None)
        return None

    def passes_to(self, ticket_id: int) -> str | None:
        """Who a turn in use is to pass to at its request boundary (docs/node-arbiter.md, 「One rank taking turns」,
        「Lending」): the first of its rank whose request waits in line, however short the turn has been in use;
        None where it rests, a claim stands or none of its rank waits, a seated holder passing to a seated one
        alone."""
        with self.guard:
            ticket = self.tickets.get(ticket_id)
            if ticket is None or ticket.granted is None or ticket.resting or self.claimed() is not None:
                return None
            seated = self._seated()
            rank = self._rank(ticket.service)
            alike = [other for other in self._asking()
                     if other is not ticket and self._rank(other.service) == rank
                     and (ticket.service not in seated or other.service in seated)]
            alike += [place for place in self._waiting_places(ticket.service) if self._rank(place.service) == rank]
            if not alike:
                return None
            return min(alike, key=lambda one: self._line(one.service, one.asked)).service

    def _wait_s(self, ticket: Ticket, order: list[Ticket]) -> float:
        now = self.clock()
        ahead = order[:order.index(ticket)]

        def held_for(other: Ticket) -> float:
            # A turn that gives way to this ticket, or one resting, holds it up for as long as it takes to let go.
            if other.granted is not None and other.background and not ticket.background and not ticket.rest:
                return other.gives_way_s
            if other.granted is not None and other.resting and (
                    not self._live_places() if ticket.background else self._rest_yields(other, ticket.service)):
                return other.gives_way_s if other.gives_way_s is not None else REST_GIVE_WAY_S
            if (other.granted is not None and other.gives_way_s is not None and not ticket.background
                    and self._above(ticket, other)):
                return other.gives_way_s
            return max(0.0, self.typical.get(other.service, DEFAULT_HOLD_S) - (now - other.granted if other.granted else 0.0))
        wait = sum(held_for(other) for other in ahead)
        # A holder of the lock that asked for no turn holds it for as long as a hold is counted at.
        if not any(other.granted is not None for other in self.tickets.values()) and self.holders(self.lock, os.getpid()):
            wait += DEFAULT_HOLD_S
        return max(1.0, round(wait, 1))

    def answer(self, ticket: Ticket) -> dict:
        """A ticket as every route answers it (docs/api.md, 「Tickets」)."""
        order = self._order()
        granted = ticket.granted is not None
        giving_way_for = self._give_way_for(ticket) if granted else None
        return {"id": ticket.id, "serviceName": ticket.service, "turn": granted, "inUse": granted and not ticket.resting,
                "resting": granted and ticket.resting, "giveWay": giving_way_for is not None, "giveWayFor": giving_way_for,
                "position": None if granted else order.index(ticket) + 1,
                "waitMs": None if granted else to_ms(self._wait_s(ticket, order)), "claimantName": self.claimed(),
                "waitedMs": to_ms(self.clock() - ticket.asked), "need": ticket.need, "ref": ticket.ref, "rest": ticket.rest,
                "background": ticket.background, "keep": None, "waitsFor": self.waits_for(ticket) or None,
                "blockedBy": self._blocked_by(ticket)}

    def _new_id(self) -> int:
        self.last_id = max(self.last_id + 1, int(time.time() * 1000))
        return self.last_id

    def ask(self, service: str, local: bool = False, need: dict | None = None, ref: str | None = None,
            gives_way_s: float | None = None, waited_s: float = 0.0, wait_s: float = 0.0, rest: bool = False,
            gone: Callable[[], bool] | None = None, background: bool = False,
            process: Process | None = None, until_exit: bool = False) -> dict | None:
        """A new ticket for a service, standing by when its request arrived, `waited_s` ago, or asked only to
        rest on a free card (`rest`); answered at once, or once its turn is given within `wait_s`, given back
        where its asker leaves meanwhile (`gone`, AskerGone) and ended with `process` (AskerGone where that
        happens before the answer). A turn that will never come is answered without the wait. None where the
        service has no place on the node."""
        if self.occupants.rank(service) is None:
            return None
        with self.guard:
            now = self.clock()
            ticket = Ticket(self._new_id(), service, now - max(0.0, waited_s), local=local, need=need, ref=ref,
                            gives_way_s=gives_way_s, rest=rest, background=background, process=process,
                            until_exit=until_exit)
            self.tickets[ticket.id] = ticket
            # A turn that gives way, its answer held open, hears at once that somebody now waits.
            self.changed.notify_all()
            self._tidy()
            self._grant()
            self._held_open(ticket, wait_s, gone=gone)
            if self.tickets.get(ticket.id) is not ticket:
                raise AskerGone()
            return self.answer(ticket)

    def again(self, ticket_id: int, wait_s: float = 0.0, next_waited_s: float | None = None, rest: bool = False,
              gone: Callable[[], bool] | None = None) -> dict | None:
        """A ticket asked after; None where it is no longer held. A waiting one may be answered once
        its turn is given or found never to come within `wait_s`, given back where its asker leaves meanwhile (`gone`, AskerGone); a
        turn asked with its next request's wait is told whether it keeps the card for that request, which ends
        its rest where it does; a turn asked with `rest` rests from then on."""
        with self.guard:
            self._tidy()
            ticket = self.tickets.get(ticket_id)
            if ticket is None:
                return None
            now = self.clock()
            holding = ticket.granted is not None
            if rest and holding and not ticket.resting:
                ticket.resting, ticket.rested_at = True, now
            self._grant()
            self._held_open(ticket, wait_s, holding, gone, was_blocked=self._blocked_by(ticket) is not None)
            # Given back or ended while its answer was held open: no ticket to answer for any more.
            if self.tickets.get(ticket_id) is not ticket:
                return None
            kept = None
            if next_waited_s is not None and ticket.granted is not None:
                kept = self._keeps(ticket, next_waited_s)
                if kept and ticket.resting:
                    ticket.resting, ticket.busy_since = False, self.clock()
            answered = self.answer(ticket)
            if kept is not None:
                answered["keep"] = kept
            return answered

    def done(self, ticket_id: int) -> bool:
        """A ticket given back, its hold over; how long it held the card is counted for the next waits, and
        the next in line is given its turn there and then."""
        with self.guard:
            ticket = self.tickets.get(ticket_id)
            if ticket is None:
                return False
            self._end(ticket)
            self._grant()
            self.changed.notify_all()
            return True

    def stop(self) -> None:
        """The arbiter is stopping: no turn is given any more, and every answer held open goes out as it
        stands (docs/api.md, 「A stop」)."""
        with self.guard:
            self.draining = True
            self.changed.notify_all()

    def _end(self, ticket: Ticket) -> None:
        """A ticket over, how long it held the card in use counted for the next waits, its rest left out; a turn
        that only rested used it for nothing, and a background turn's use is not counted. Called under the guard."""
        del self.tickets[ticket.id]
        if ticket.busy_since is not None and not ticket.background:
            ended = ticket.rested_at if ticket.resting and ticket.rested_at is not None else self.clock()
            held = max(0.0, ended - ticket.busy_since)
            before = self.typical.get(ticket.service)
            self.typical[ticket.service] = held if before is None else 0.7 * before + 0.3 * held

    def follow_use(self, ticket_id: int, in_use: bool) -> None:
        """A turn this process holds for another's engine, in use or resting as that engine's use says: a turn
        coming into use is busy from now, one going quiet rests from now, and every answer held open hears it."""
        with self.guard:
            ticket = self.tickets.get(ticket_id)
            if ticket is None or ticket.granted is None or ticket.resting != in_use:
                return
            now = self.clock()
            if in_use:
                ticket.resting, ticket.busy_since = False, now
            else:
                ticket.resting, ticket.rested_at = True, now
            self._grant()
            self.changed.notify_all()

    def claim_asked(self, name: str) -> bool:
        """Whether a ticket of this claimant stands: the claim it makes lasts while one does."""
        with self.guard:
            self._tidy()
            self._admit()
            return self.occupants.claims_by_ticket(name) and any(
                ticket.service == name and ticket.admitted for ticket in self.tickets.values())

    def state(self) -> dict:
        """The queue as the card shows it (docs/api.md, 「The card」), the claim standing by its claimant's name."""
        with self.guard:
            self._tidy()
            self._grant()
            order = self._order()
            claim = self.claimed()
            held_by = self.holders(self.lock, os.getpid())
            granted = [ticket for ticket in order if ticket.granted is not None]
            # In use: a claim, a request, a background ticket or a place waiting, a turn being used, or the lock
            # held by anyone but a resting turn.
            now = self.clock()
            places = self._live_places()
            busy = (claim is not None or bool(self._asking()) or any(not ticket.resting for ticket in granted)
                    or (bool(held_by) and not granted) or any(not place.granted for place in places)
                    or any(ticket.background and ticket.granted is None for ticket in order))
            return {
                "occupants": self.occupants.names(),
                "ranks": [rank_names(word) for word in self.occupants.order],
                "tiers": dict(self.occupants.tiered),
                "claim": claim,
                "lockHeldBy": held_by,
                "standing": self.standing_service(),
                "busy": busy,
                "queue": [self.answer(ticket) for ticket in order],
                "places": [place.shown(now) for place in places],
                "typicalHoldMs": {service: to_ms(held) for service, held in self.typical.items()},
            }

    async def wait(self, service: str, on_queued: Callable[[dict], Awaitable[None]] | None = None,
                   gives_way_s: float | None = None, waited_s: float = 0.0,
                   need: dict | None = None) -> int | None:
        """A turn waited for in this process, asked after every poll, giving way in `gives_way_s` where it
        does, and standing by a request that has waited `waited_s`; the ticket, or None where the service has
        no place on the node. `on_queued` hears each answer that is not yet a turn. `need` names the unit the
        ticket asks for, which the master places by the rules. A ticket no longer held is asked for afresh with
        the same need."""
        answered = self.ask(service, local=True, need=need, gives_way_s=gives_way_s, waited_s=waited_s)
        try:
            while answered is not None and not answered["turn"]:
                if on_queued is not None:
                    await on_queued(answered)
                await asyncio.sleep(TURN_POLL_S)
                answered = (self.again(answered["id"])
                            or self.ask(service, local=True, need=need, gives_way_s=gives_way_s, waited_s=waited_s))
        except BaseException:
            if answered is not None:
                self.done(answered["id"])
            raise
        return None if answered is None else answered["id"]


def to_ms(seconds: float) -> int:
    """Seconds as the wire's whole milliseconds."""
    return round(seconds * 1000)


def epoch_ms(seconds: float | None) -> int | None:
    """Seconds since the epoch as the wire's epoch milliseconds, None kept."""
    return None if seconds is None else to_ms(seconds)


def asked_ms(millis: object, name: str) -> float | None:
    """A span asked in milliseconds in a body or a query, in seconds: none where it was not given, else a
    whole number not below nought; anything else is not understood."""
    if millis is None:
        return None
    if isinstance(millis, bool) or isinstance(millis, float):
        raise ValueError(f"{name} is not a whole number of milliseconds")
    try:
        value = int(millis)  # type: ignore[call-overload]
    except (TypeError, ValueError):
        raise ValueError(f"{name} is not a whole number of milliseconds") from None
    if value < 0:
        raise ValueError(f"{name} is not a whole number of milliseconds")
    return value / 1000
