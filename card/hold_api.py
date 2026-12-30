"""The HTTP API the hold and the units are asked through on the loopback (docs/node-arbiter.md,
「The hold」), and how it stops."""

from __future__ import annotations

import asyncio
import json
import math
import os
import select
import socket
import threading
import time
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, unquote

import units as units_mod
from hold_queue import AskerGone, Process, Turns, asked_ms, epoch_ms, handed_places
from occupants import say

if TYPE_CHECKING:
    from card import Card

# How long a stop waits for the calls in hand before it cuts them (docs/api.md, 「A stop」).
DRAIN_S = float(os.environ.get("CARD_DRAIN_MS", "5000")) / 1000


def asked_need(need: object) -> dict | None:
    """A ticket's `need` as the card shows it: `gpus` and `vramMiB`, each a whole number, and `unitName`, the
    unit asked for, which the master places by the rules (docs/placement.md); a null or missing one left
    out, anything else a body not understood."""
    if need is None:
        return None
    if not isinstance(need, dict):
        raise ValueError("need is not an object")
    kept: dict = {}
    if need.get("unitName") is not None:
        if not isinstance(need["unitName"], str) or not need["unitName"].strip():
            raise ValueError("need.unitName is not a unit name")
        kept["unitName"] = need["unitName"].strip()
    for name in ("gpus", "vramMiB"):
        value = need.get(name)
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"need.{name} is not a whole number")
        kept[name] = value
    return kept or None


def asked_process(pid: object, started: Callable[[int], int | None]) -> Process | None:
    """A ticket's `pid` as the process it ends with, none where it was not given; anything but a running
    process's number is not understood."""
    if pid is None:
        return None
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        raise ValueError("pid is not a process's number")
    tick = started(pid)
    if tick is None:
        raise ValueError(f"no process {pid} is running")
    return Process(pid, tick)


def asked_gives_way(millis: object) -> float | None:
    """A ticket's `givesWayMs` in seconds: the positive time the occupant takes to let go, or None for a turn
    held to its end; anything else a body not understood."""
    if millis is None:
        return None
    if isinstance(millis, bool) or not isinstance(millis, int) or not millis > 0:
        raise ValueError("givesWayMs is not a positive whole number of milliseconds")
    return millis / 1000


class UnitsApi:
    """What the slave answers of its units (docs/placement.md, 「Master and slaves」): the card, the units,
    the store, the host memory their dumps take, the claim standing, the queue and the rules as pushed,
    read in the hold API's threads; and a move asked of it, carried out on the arbiter's own loop. The rules
    it reads are handed to the card, whose claimants and placing they are."""

    def __init__(self, card: Card, turns: Turns, store: units_mod.Store | None, rules_path: Path, version: str,
                 memory: units_mod.CardMemory | None = None, desktop: bool = False,
                 owners: units_mod.Owners | None = None) -> None:
        self.card = card
        # The owners besides the card's borrower, whose units are shown and moved beside the lent ones.
        self.owners = owners
        self.desktop = desktop
        self.turns = turns
        self.store = store
        self.rules_path = rules_path
        self.version = version
        self.memory = memory
        self.loop: asyncio.AbstractEventLoop | None = None
        self.rules: dict | None = None
        self.rules_read: float | None = None
        self.rules_error: str | None = None
        # Nothing read yet, which a missing file is not: it too is read once, and declares no claimant.
        self.rules_mtime: float | None = -1.0

    def state(self) -> dict:
        """The card as `GET /card` answers it (docs/api.md, 「The card」)."""
        card = self.card
        claim = card.claimed()
        since = card.claims.get(claim) if claim is not None else None
        available = units_mod.memory_available()
        placing = card.placing()
        state = self.turns.state()
        stage = card.units.stage if card.units is not None else units_mod.Stage()
        return {
            **state,
            "claim": None if claim is None else {
                "claimantName": claim,
                "claimedAt": None if since is None else epoch_ms(time.time() - (time.monotonic() - since))},
            "version": self.version,
            "desktop": self.desktop,
            "units": self.units(),
            "device": self.card_shown(),
            # the lent owner's door alone; every other owner's stands on its own units as `door`
            "stage": stage.shown(),
            "store": self.store.state() if self.store is not None else None,
            "ram": {"dumpsMiB": round(card.dumps_bytes() / 2**20),
                    "availableMiB": None if available is None else round(available / 2**20),
                    "maxMiB": None if placing.ram_max_bytes is None else round(placing.ram_max_bytes / 2**20),
                    "floorMiB": None if placing.floor_bytes >= units_mod.NO_RAM else round(placing.floor_bytes / 2**20),
                    "dump": placing.default},
            "rules": {"loadedAt": epoch_ms(self.rules_read), "error": self.rules_error},
        }

    def units(self) -> list[dict]:
        """Every unit on the card: the lent owner's, then every other owner's."""
        units = self.card.units
        return (units.shown() if units is not None else []) + (self.owners.shown() if self.owners is not None else [])

    def card_shown(self) -> dict | None:
        """The card as the driver says it, with every process on it and the service each is known as."""
        read = self.memory.read() if self.memory is not None else None
        if read is None:
            return None
        return {**read, "processes": units_mod.processes_shown(self.memory.processes(), self.card.service_of)}

    def move_one(self, name: str, to: str, reason: str, keeps_turn: bool = False) -> tuple[int, dict]:
        """One unit moved, `evicted` off the card or `resident` back onto it, answered as the unit stands after
        (docs/api.md, 「Card units」), or refused in the wire's error shape. A lent hold keeps its lock and turn
        after an unload where the asker says more of its units follow (`keeps_turn`)."""
        if not any(unit["name"] == name for unit in self.units()):
            return HTTPStatus.NOT_FOUND, refusal("not-found", f"no unit {name} stands on this card")
        if self.loop is None:
            return HTTPStatus.SERVICE_UNAVAILABLE, refusal("not-ready", "the arbiter is starting")
        verb = "evict" if to == units_mod.EVICTED else "restore"
        try:
            outcomes = asyncio.run_coroutine_threadsafe(self.move(verb, [name], reason, not keeps_turn), self.loop).result()
        except units_mod.NoRoom as why:
            return HTTPStatus.CONFLICT, refusal("conflict", f"no room: {why}")
        except Exception as fault:  # noqa: BLE001 - said to the asker rather than ending the thread
            return HTTPStatus.INTERNAL_SERVER_ERROR, refusal("failed", f"{type(fault).__name__}: {fault}")
        failed = [one for one in outcomes if not one["ok"]]
        if verb == "evict" and failed:
            return HTTPStatus.CONFLICT, refusal("conflict", f"not unloaded: {units_mod.outcome_line(failed)}")
        after = next((unit for unit in self.units() if unit["name"] == name), None)
        if after is None:
            return HTTPStatus.NOT_FOUND, refusal("not-found", f"{name} left the card's units while it moved")
        return HTTPStatus.OK, after

    async def move(self, verb: str, names: list[str] | None, reason: str, hand_on: bool = True) -> list[dict]:
        """The units named moved: the lent ones through the card's hold, each other owner's through its own socket.
        Nothing is loaded back onto a card a claim stands on."""
        lent, others = self.owners.split(names) if self.owners is not None else (names, {})
        outcomes: list[dict] = []
        if lent is None or lent:
            outcomes += await (self.card.evict(lent, reason, hand_on=hand_on) if verb == "evict" else self.card.restore(lent))
        for service, named in others.items():
            owner = self.owners.units[service] if self.owners is not None else None
            if owner is None:
                continue
            if verb == "evict":
                outcomes += await owner.evict(named, reason, self.card.placing(service=service))
            elif self.card.claims:
                raise units_mod.NoRoom(f"{self.card.claimed()} claims this node")
            else:
                outcomes += await owner.restore(named)
        return outcomes

    def read_rules(self) -> None:
        """The node's part of the rules read again where it changed, and the change kept in rules.log."""
        try:
            mtime = self.rules_path.stat().st_mtime
        except OSError:
            mtime = None
        if mtime == self.rules_mtime:
            return
        self.rules_mtime = mtime
        rules, self.rules_read, self.rules_error = units_mod.read_rules(self.rules_path)
        # Rules that cannot be read leave those read before standing, the claimants with them.
        if self.rules_error is None:
            try:
                units_mod.claimants_of(rules)
            except units_mod.RulesRefused as fault:
                self.rules_error = str(fault)
            else:
                self.rules = rules
                self.card.take_rules(rules)
        line = f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {'read' if self.rules_error is None else 'not read: ' + self.rules_error}"
        try:
            with self.rules_path.with_name("rules.log").open("a") as log:
                log.write(line + "\n")
        except OSError:
            pass
        say(f"rules: {self.rules_path} {line.split(' ', 1)[1]}")

    async def run(self) -> None:
        """The units read from their owner every two seconds while a hold stands, the store checked once a
        minute, and the rules looked at every second."""
        self.loop = asyncio.get_running_loop()
        checked = 0.0
        while True:
            if self.store is not None and time.monotonic() - checked > 60:
                self.store.check()
                checked = time.monotonic()
            self.read_rules()
            if self.card.units is not None and (self.card.held or self.card.units.connected):
                await self.card.units.refresh()
                self.card.follow_use()
            if self.owners is not None:
                await self.owners.refresh()
            await asyncio.sleep(2.0 if self.card.held else 1.0)


def refusal(code: str, error: str) -> dict:
    """The wire's one error shape: a kebab-case code and an English sentence (docs/api.md, 「The wire format」)."""
    return {"code": code, "error": error}


def card_answer(turns: Turns, units_api: UnitsApi | None, version: str) -> dict:
    """The card as `GET /card` answers it; with the hold alone, its queue and every other part empty."""
    if units_api is not None:
        return units_api.state()
    state = turns.state()
    claim = state["claim"]
    return {**state, "claim": None if claim is None else {"claimantName": claim, "claimedAt": None},
            "version": version, "desktop": False, "units": [], "device": None,
            "stage": units_mod.Stage().shown(), "store": None,
            "ram": {"dumpsMiB": 0, "availableMiB": None, "maxMiB": None, "floorMiB": None, "dump": units_mod.TO_DISK},
            "rules": {"loadedAt": None, "error": None}}


def turns_handler(turns: Turns, units_api: UnitsApi | None = None, version: str = "") -> type[BaseHTTPRequestHandler]:
    """The node arbiter's routes on the node's loopback (docs/api.md, 「What the node arbiter serves」): its
    health, the card, a ticket asked for, asked after, rested and given back (docs/node-arbiter.md, 「The
    hold」), and the card's units read and moved one at a time (docs/placement.md)."""

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, body: dict | None, retry_after: int | None = None) -> None:
            data = b"" if body is None else json.dumps(body).encode()
            self.send_response(status)
            if body is not None:
                self.send_header("content-type", "application/json")
            if retry_after is not None:
                self.send_header("retry-after", str(retry_after))
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _refuse(self, status: int, code: str, error: str) -> None:
            self._send(status, refusal(code, error))

        def _body(self) -> object:
            raw = self.rfile.read(int(self.headers.get("content-length") or 0))
            return json.loads(raw) if raw else None

        def _route(self) -> tuple[list[str], dict[str, list[str]]]:
            path, _, query = self.path.partition("?")
            return [unquote(part) for part in path.strip("/").split("/")], parse_qs(query)

        def _ticket_id(self, word: str) -> int | None:
            try:
                return int(word)
            except ValueError:
                self._refuse(HTTPStatus.BAD_REQUEST, "bad-request", f"{word} is not a ticket's id")
                return None

        def _no_route(self) -> None:
            self._refuse(HTTPStatus.NOT_FOUND, "no-route", "no route answers this method and path")

        def _gone(self) -> bool:
            """Whether the asker has closed its end of the connection, so a held-open answer reaches nobody:
            its socket reads as at its end. A request is read whole before it is answered, and nothing comes
            after it on a connection that ends with its answer."""
            try:
                readable, _, _ = select.select([self.connection], [], [], 0)
                return bool(readable) and self.connection.recv(1, socket.MSG_PEEK) == b""
            except OSError:
                return True

        def _left(self, service: str) -> None:
            say(f"turns: {service} left while its answer was held open; its ticket is given back")

        def _ticket_answer(self, answered: dict, status: int, retry_after: int | None = None) -> None:
            try:
                self._send(status, answered, retry_after)
            except (BrokenPipeError, ConnectionResetError):
                # the asker left while its answer was held open: nobody takes this turn, so it is given back
                turns.done(answered["id"])
                say(f"turns: {answered['serviceName']} left before its ticket {answered['id']} was answered; given back")

        def do_GET(self) -> None:  # noqa: N802
            parts, query = self._route()
            if parts == ["health"]:
                ready = units_api is None or units_api.loop is not None
                return self._send(HTTPStatus.OK, {"ready": ready, "reason": None if ready else "the arbiter is starting",
                                                  "version": units_api.version if units_api is not None else version})
            if parts == ["card"]:
                return self._send(HTTPStatus.OK, card_answer(turns, units_api, version))
            if parts == ["card-units"]:
                return self._send(HTTPStatus.OK, {"items": units_api.units() if units_api is not None else [], "more": False})
            if len(parts) == 2 and parts[0] == "tickets":
                ticket_id = self._ticket_id(parts[1])
                if ticket_id is None:
                    return None
                try:
                    wait_s = asked_ms(query.get("waitMs", [None])[0], "waitMs")
                    next_waited_s = asked_ms(query.get("nextWaitedMs", [None])[0], "nextWaitedMs")
                except ValueError as why:
                    return self._refuse(HTTPStatus.BAD_REQUEST, "bad-request", str(why))
                try:
                    answered = turns.again(ticket_id, wait_s=wait_s or 0.0, next_waited_s=next_waited_s, gone=self._gone)
                except AskerGone:
                    return self._left(f"the asker of ticket {ticket_id}")
                if answered is None:
                    return self._refuse(HTTPStatus.NOT_FOUND, "not-found", f"no ticket {ticket_id} is held; ask for a new one")
                return self._ticket_answer(answered, HTTPStatus.OK)
            self._no_route()

        def do_POST(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if parts != ["tickets"]:
                return self._no_route()
            try:
                body = self._body()
                if not isinstance(body, dict):
                    raise ValueError("the body is not an object")
                service = body["serviceName"]
                if not isinstance(service, str) or not service:
                    raise ValueError("serviceName is not a service's name")
                need = asked_need(body.get("need"))
                gives_way_s = asked_gives_way(body.get("givesWayMs"))
                waited_s = asked_ms(body.get("waitedMs"), "waitedMs")
                wait_s = asked_ms(body.get("waitMs"), "waitMs")
                rest = body.get("rest", False)
                if rest is None:
                    rest = False
                if not isinstance(rest, bool):
                    raise ValueError("rest is true or false")
                background = body.get("background", False)
                if background is None:
                    background = False
                if not isinstance(background, bool):
                    raise ValueError("background is true or false")
                if background and (gives_way_s is None or need is not None or rest):
                    raise ValueError("a background ticket names givesWayMs, and neither need nor rest")
                until_exit = body.get("untilExit", False)
                if until_exit is None:
                    until_exit = False
                if not isinstance(until_exit, bool):
                    raise ValueError("untilExit is true or false")
                if until_exit and (body.get("pid") is None or gives_way_s is not None or rest or background):
                    raise ValueError("an untilExit ticket names pid, and neither givesWayMs, rest nor background")
                process = asked_process(body.get("pid"), turns.started)
            except (ValueError, KeyError, TypeError) as why:
                return self._refuse(HTTPStatus.BAD_REQUEST, "bad-request",
                                    f"a body of serviceName and need, ref, givesWayMs, waitedMs, waitMs, rest, background, pid and untilExit "
                                    f"is wanted: {why}")
            ref = None if body.get("ref") is None else str(body["ref"])
            try:
                answered = turns.ask(service, need=need, ref=ref, gives_way_s=gives_way_s, waited_s=waited_s or 0.0,
                                     wait_s=wait_s or 0.0, rest=rest, gone=self._gone, background=background,
                                     process=process, until_exit=until_exit)
            except AskerGone:
                return self._left(service)
            if answered is None:
                return self._refuse(HTTPStatus.UNPROCESSABLE_ENTITY, "no-place", f"{service} has no place among this node's occupants")
            if answered["turn"]:
                return self._ticket_answer(answered, HTTPStatus.CREATED)
            self._ticket_answer(answered, HTTPStatus.ACCEPTED, max(1, math.ceil(answered["waitMs"] / 1000)))

        def do_PATCH(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if len(parts) == 2 and parts[0] == "tickets":
                ticket_id = self._ticket_id(parts[1])
                if ticket_id is None:
                    return None
                try:
                    body = self._body()
                except ValueError:
                    body = None
                if not isinstance(body, dict) or not isinstance(body.get("resting"), bool):
                    return self._refuse(HTTPStatus.BAD_REQUEST, "bad-request", "a body {\"resting\": true} is wanted")
                if ticket_id not in turns.tickets:
                    return self._refuse(HTTPStatus.NOT_FOUND, "not-found", f"no ticket {ticket_id} is held; ask for a new one")
                if not body["resting"]:
                    return self._refuse(HTTPStatus.CONFLICT, "conflict", "a rest ends only by asking with nextWaitedMs")
                answered = turns.again(ticket_id, rest=True)
                if answered is None:
                    return self._refuse(HTTPStatus.NOT_FOUND, "not-found", f"no ticket {ticket_id} is held; ask for a new one")
                return self._send(HTTPStatus.OK, answered)
            if len(parts) == 2 and parts[0] == "card-units" and units_api is not None:
                try:
                    body = self._body()
                except ValueError:
                    body = None
                to = body.get("state") if isinstance(body, dict) else None
                reason = body.get("reason") if isinstance(body, dict) else None
                keeps_turn = body.get("keepsTurn") if isinstance(body, dict) else None
                if (to not in (units_mod.EVICTED, units_mod.RESIDENT) or not (reason is None or isinstance(reason, str))
                        or not (keeps_turn is None or isinstance(keeps_turn, bool))):
                    return self._refuse(HTTPStatus.BAD_REQUEST, "bad-request",
                                        "a body {\"state\": \"evicted\" or \"resident\", \"reason\"?, \"keepsTurn\"?} is wanted")
                return self._send(*units_api.move_one(parts[1], to, reason or "asked", bool(keeps_turn)))
            if len(parts) == 2 and parts[0] == "card-units":
                return self._refuse(HTTPStatus.NOT_FOUND, "not-found", f"no unit {parts[1]} stands on this card")
            self._no_route()

        def do_DELETE(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if len(parts) != 2 or parts[0] != "tickets":
                return self._no_route()
            ticket_id = self._ticket_id(parts[1])
            if ticket_id is None:
                return None
            if turns.done(ticket_id):
                return self._send(HTTPStatus.NO_CONTENT, None)
            self._refuse(HTTPStatus.NOT_FOUND, "not-found", f"no ticket {ticket_id} is held")

        def do_PUT(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if parts != ["card", "places"]:
                return self._no_route()
            try:
                handed = handed_places(self._body())
            except ValueError as why:
                return self._refuse(HTTPStatus.BAD_REQUEST, "bad-request",
                                    f"a body of places, each serviceName, demandId, waitedMs and granted, is wanted: {why}")
            self._send(HTTPStatus.OK, {"places": turns.hand_places(handed)})

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    return Handler


class HoldServer(ThreadingHTTPServer):
    """The hold API's listener, counting the calls in hand: a stop closes it to new calls, and the calls
    already in hand are answered before the process ends, or cut when the drain's deadline passes
    (docs/api.md, 「A stop」)."""

    daemon_threads = True

    def __init__(self, address: tuple[str, int], handler: type[BaseHTTPRequestHandler]) -> None:
        super().__init__(address, handler)
        self.in_hand = 0
        self.in_hand_changed = threading.Condition()

    def process_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        with self.in_hand_changed:
            self.in_hand += 1
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._answered()
            raise

    def process_request_thread(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._answered()

    def _answered(self) -> None:
        with self.in_hand_changed:
            self.in_hand -= 1
            self.in_hand_changed.notify_all()

    def stop_listening(self) -> None:
        """The listener closed and its serving thread ended: no new call is accepted, and a connection
        already open that carries no call is closed with it."""
        self.shutdown()
        self.server_close()

    def drain(self, timeout_s: float) -> bool:
        """Wait until every call in hand is answered, or the deadline passes: whether every call ended."""
        with self.in_hand_changed:
            return self.in_hand_changed.wait_for(lambda: self.in_hand == 0, max(0.0, timeout_s))


class Stop:
    """A stop of the arbiter (docs/api.md, 「A stop」): no new call is accepted, the answers held open go out
    as they stand, the calls in hand are waited for within the deadline, and then the holds end, which
    stops each rpc-server and lets go of the lock (docs/node-arbiter.md, 「Lending」)."""

    def __init__(self, deadline_s: float = DRAIN_S) -> None:
        self.deadline_s = deadline_s
        self.turns: Turns | None = None
        self.event = asyncio.Event()
        # The hold API's listeners, the lend address's server, and the connections in hand on it.
        self.servers: list[HoldServer] = []
        self.lend_server: asyncio.AbstractServer | None = None
        self.card_tasks: set[asyncio.Task] = set()

    def signal(self) -> None:
        """The signal a stop sends, taken in the loop the drain runs in."""
        self.event.set()

    def holds(self, serve: Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]
              ) -> Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]:
        """A lend connection's handler whose call the stop ends before the process does."""
        async def held(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            task = asyncio.current_task()
            if task is not None:
                self.card_tasks.add(task)
            try:
                await serve(reader, writer)
            finally:
                if task is not None:
                    self.card_tasks.discard(task)
        return held

    async def drain(self) -> None:
        """The stop carried out: listening ends, the calls in hand are waited for until the deadline, then
        every hold in hand is ended, which empties the card."""
        if self.turns is not None:
            self.turns.stop()
        for server in self.servers:
            await asyncio.to_thread(server.stop_listening)
        if self.lend_server is not None:
            self.lend_server.close()
        waiters = (asyncio.to_thread(server.drain, self.deadline_s) for server in self.servers)
        if not all(await asyncio.gather(*waiters)):
            say(f"card: a call was still in hand {self.deadline_s:g} s after the signal; it is cut")
        tasks = list(self.card_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self.lend_server is not None:
            await self.lend_server.wait_closed()


async def serve_turns(turns: Turns, port: int, units_api: UnitsApi | None = None,
                      stop: Stop | None = None) -> None:
    """The hold API on the node's loopback, in a thread of its own, for the process's life. A port that
    cannot be had leaves the queue to this process's own waiters and says so."""
    try:
        server = HoldServer(("127.0.0.1", port), turns_handler(turns, units_api))
    except OSError as fault:
        say(f"turns: the hold API could not listen on 127.0.0.1:{port} ({fault}); occupants asking it take the lock as it comes")
        await asyncio.Event().wait()
        return
    if stop is not None:
        if stop.event.is_set():
            # The stop began before this rule did: the listener never serves.
            server.server_close()
            return
        stop.servers.append(server)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    await asyncio.Event().wait()
