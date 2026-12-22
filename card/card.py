"""The card arbiter on a GPU node (docs/node-arbiter.md): one process that keeps the rules of the node's card lock,
each switched on by what the node has, all of them under the node's occupants: who may be on the card,
highest first, as the node's own occupants file lists them, read again whenever it changes.

- Claims (docs/node-arbiter.md, 「Claimants」): an occupant the node's rules declare a claimant takes the card
  outright when a ticket of its own is asked of the hold, a container named with its prefix runs, or a
  process of its own is on the card, and nothing else that runs on the node claims; the claim ends at the
  first look that finds none of them. The node's card lock is taken for the claim as soon as whoever holds
  it lets go, and kept for as long as the claim stands, the units of a hold below it are unloaded (or the
  hold told to YIELD), dumps kept in host memory are lowered as far as the claimant needs, and its ticket
  is granted once the lock is held for it.
- The desktop (`CARD_DESKTOP=1`, desktop.py): the lock held for a person's desktop while it uses the card.
- The keeper: a holder of the lock that declares, in `BMO_CARD_SERVICE`, a service with no place among the
  occupants is ended; no holder is ended for keeping the lock.
- Lending (the lend settings give `LLM_KEY` and `CARD_ADDRESS`): the card lent to the service the settings
  name, whose engine's head asks for it over the inner network. The head opens one connection and asks for
  the card with the service key; this waits for any hold or claim standing, its turn and the node's card
  lock where the card is not packed beside it, starts llama.cpp's rpc-server on the card (or, for the head's
  own card, nothing but the control socket its engine is to open) and says READY, and keeps both for as
  long as that connection stays open, TCP keep-alive probes telling a head that is gone. When it closes,
  however it closes, the rpc-server is stopped and waited for until it ends, which empties the card, and the
  lock is let go (docs/node-arbiter.md, 「Lending」).

Run: the unit's settings files give every setting; python card.py
"""

from __future__ import annotations

import asyncio
import dataclasses
import fcntl
import hmac
import os
import shutil
import signal
import socket
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

import units as units_mod
from claims import ClaimWatch, claim_on_card
from hold_api import Stop, UnitsApi, serve_turns
from hold_queue import Turns
from occupants import ANY, DESKTOP, Keeper, Occupants, declared_service, lock_holders, say

# The ports the head reaches on the inner network: this process's, and the rpc-server's while a hold
# stands.
HOLD_PORT = 50051
RPC_PORT = 50052
# Dumps kept in host memory are looked at this often while a claim stands, and lowered where the host
# memory the claimant needs is not available.
LOWER_POLL_S = 2.0
# The hold (docs/node-arbiter.md, 「The hold」): the loopback port its API answers on, how long an answer is held
# open for a waiter before it says the ticket still waits, how often a waiter in this process asks again, and
# what a hold is counted at before a service has held the card here.
TURN_PORT = int(os.environ.get("CARD_TURN_PORT", "7439"))
# The lent hold's turn gives way, its units unloading in about this long with the engine waiting at its stage
# (docs/node-arbiter.md, 「Lending」).
LEND_GIVES_WAY_S = float(os.environ.get("CARD_LEND_GIVES_WAY_S", "3"))
# The TCP keep-alive probes every connection on the lend address is watched by, which tell a head gone without
# closing: the seconds of silence before the first, between two, and how many go unanswered.
KEEP_ALIVE_IDLE_S = 10
KEEP_ALIVE_EVERY_S = 5
KEEP_ALIVE_PROBES = 3
POLL_S = 0.05
CHUNK = 1 << 20


@dataclass
class Refused(Exception):
    answer: str


class Card:
    """The card held for one connection at a time, the slot pieces its rpc-server keeps, the node given way
    on while a claim stands, and the node's rules as pushed: its claimants and where its units go out to."""

    def __init__(self, key: str, address: str, lock_path: Path | None, rpc_argv: list[str], pieces: Path,
                 rpc_port: int = RPC_PORT, packed: bool = False,
                 claim_counts: Callable[[str], bool] = lambda name: True,
                 claim_yields: Callable[[str], bool] = lambda name: True) -> None:
        self.key = key.encode()
        self.address = address
        self.lock_path = lock_path
        self.rpc_argv = rpc_argv
        self.pieces = pieces
        self.rpc_port = rpc_port
        # A packed card's hold stands beside the node's lock rather than taking it.
        self.packed = packed
        # Whether a claimant has a place among the node's occupants at all, and whether it comes before the
        # service the card is lent to, read at the moment its claim begins.
        self.claim_counts = claim_counts
        self.claim_yields = claim_yields
        # The node's part of the rules as last read cleanly, and the claimants they declare.
        self.rules: dict | None = None
        self.claimants: list[units_mod.Claimant] = []
        # The node's hold queue, where it keeps one, the service a hold waits in it as, and the ticket of
        # the hold standing now.
        self.turns: Turns | None = None
        self.lent_to = ANY
        self.ticket: int | None = None
        self.held = False
        self.holder: asyncio.StreamWriter | None = None
        # Each claimant whose claim stands, with when it began; the lock held for them while any does.
        self.claims: dict[str, float] = {}
        self.claim_lock: int | None = None
        self.shutting_out: asyncio.Task[None] | None = None
        self.lowering: asyncio.Task[None] | None = None
        # Whether the dumps kept in host memory have been lowered as far as the claim standing needs.
        self.ram_ready = True
        # The claimant a hold not yet READY is to be told to YIELD for once it is.
        self.yield_owed: str | None = None
        # The process group a local hold named as the one putting work on the card, whose processes on the
        # card are known as the lend service's.
        self.uses: int | None = None
        # The rpc-server the standing lent hold started, so its memory on the card is known as the lend
        # service's, stopped when the hold ends.
        self.server: asyncio.subprocess.Process | None = None
        # The node's lock as the standing hold took it, let go while its units are out and taken again
        # before they come back (docs/placement.md, 「Unloading and loading a unit」).
        self.hold_lock: int | None = None
        # The text model's units on this card, where its rpc-server can unload them; one move at a time.
        self.units: units_mod.Units | None = None
        self.moving = asyncio.Lock()
        self.coming_back: asyncio.Task[None] | None = None
        # The graphs the standing hold's owner had computed at the last read, and whether the head has said
        # QUIET since its last use, which its turn's use follows.
        self.graphs_seen = 0
        self.quieted = False
        # The owners besides the borrower, whose dumps count with the lent ones and are lowered for a claim.
        self.owners: units_mod.Owners | None = None
        # Where the owner of a hold's units opens its control socket: the rpc-server this starts, or the
        # engine of a local hold, which is told it on READY.
        self.control: Path | None = None
        self.tiers: dict[str, float] = {}
        # Since when the head's longest request has waited for this card's units while it says WANT, the restore
        # its WANT started, whether a restore is loading the units already, and the turn the hold was told to
        # PASS in (docs/node-arbiter.md, 「Lending」).
        self.wanted_at: float | None = None
        self.wanting: asyncio.Task[None] | None = None
        self.loading = False
        self.passed: str | None = None

    def take_rules(self, rules: dict | None) -> None:
        self.rules = rules
        self.claimants = units_mod.claimants_of(rules)
        self.tiers = units_mod.tiers_of(rules)

    def claimed(self) -> str | None:
        """The claimant whose claim stands, the first to have begun; None where none does. Read from the
        hold API's threads too, so it reads a copy."""
        claims = self.claims.copy()
        return min(claims, key=lambda name: claims[name]) if claims else None

    def floor_bytes(self, extra: str | None = None) -> int:
        """The host memory that must stay available while the claims standing (and `extra`) stand: the most
        any of their claimants needs, every dump out of host memory for one that needs all of it."""
        names = set(self.claims) | ({extra} if extra else set())
        floors = [claimant.ram_free_bytes for claimant in self.claimants if claimant.name in names]
        if any(floor is None for floor in floors):
            return units_mod.NO_RAM
        return max([floor for floor in floors if floor is not None], default=0)

    def service_of(self, pid: int) -> str | None:
        """The service a process on the card is known as: the one it declares in its own environment, else
        the service the card is lent to for the rpc-server the standing hold started and for the process
        group a local hold named; None for any other."""
        declared = declared_service(pid)
        if declared is not None:
            return declared
        if self.lent_to == ANY:
            return None
        if self.server is not None and pid == self.server.pid:
            return self.lent_to
        try:
            return self.lent_to if self.uses is not None and os.getpgid(pid) == self.uses else None
        except (ProcessLookupError, PermissionError):
            return None

    def placing(self, extra: str | None = None, service: str | None = None) -> units_mod.Placing:
        """Where the rules put `service`'s units (the lent one's by default) when they go out, within the host
        memory every dump on the node takes together."""
        if service is None:
            service = self.units.service if self.units is not None else ""
        return dataclasses.replace(units_mod.placing_of(self.rules, service, self.floor_bytes(extra)),
                                   kept_bytes=self.dumps_bytes())

    def dumps_bytes(self) -> int:
        """The host memory every dump on the node takes: the lent units' and every other owner's."""
        lent = self.units.ram_bytes() if self.units is not None else 0
        return lent + (sum(one.ram_bytes() for one in self.owners.units.values()) if self.owners is not None else 0)

    async def serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """`HOLD <key> [local]` holds the card for as long as the connection stays open, a local hold
        naming the process group that uses the card with a `USES <group>` line on it; `STATE <key>`
        says whether it could be held; `QUIET <key>` rests the standing hold's turn until its owner's next
        graph; `WANT <key> <seconds>` asks the standing hold's units back for a request that has waited those
        seconds, and `UNWANT <key>` takes the ask back; `DROP <key> <file>…` removes the pieces of those slot
        files; `FETCH <key> <file>` sends them; `SPACE <key> [<file>]` says how many bytes the pieces' folder
        has free and in all, and how many the named file's pieces take. The connection is watched by TCP
        keep-alive probes, so a head gone without closing ends it as a close does."""
        keep_alive(writer.get_extra_info("socket"))
        try:
            asked = await reader.readline()
        except ConnectionError:
            writer.close()
            return
        verb, _, rest = asked.strip().partition(b" ")
        key, _, names = rest.partition(b" ")
        if not hmac.compare_digest(key, self.key) or verb not in (b"HOLD", b"STATE", b"QUIET", b"WANT", b"UNWANT", b"DROP", b"FETCH", b"SPACE"):
            await self._answer(writer, "REFUSED")
            return
        if verb == b"DROP":
            await self._answer(writer, f"DROPPED {self.drop(names.decode(errors='replace').split())}")
            return
        if verb == b"STATE":
            await self._answer(writer, self.state())
            return
        if verb == b"QUIET":
            await self.quiet()
            await self._answer(writer, "QUIETED")
            return
        if verb == b"WANT":
            try:
                seconds = max(0.0, float(names.strip() or b"0"))
            except ValueError:
                seconds = 0.0
            self.want(seconds)
            await self._answer(writer, "WANTED")
            return
        if verb == b"UNWANT":
            self.unwant()
            await self._answer(writer, "UNWANTED")
            return
        if verb == b"FETCH":
            await self._fetch(writer, names.decode(errors="replace").strip())
            return
        if verb == b"SPACE":
            await self._answer(writer, self.space(names.decode(errors="replace").strip()))
            return
        await self._hold(reader, writer, local=names.strip() == b"local")

    def state(self) -> str:
        if self.claims:
            return f"CLAIMED {self.claimed()}"
        if self.held:
            return "HELD"
        if self.lock_path is not None and not self.packed and (holders := lock_holders(self.lock_path, os.getpid())):
            return f"LOCKED by {holders[0]}"
        return "FREE"

    async def _hold(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, local: bool) -> None:
        """The card held for the head for as long as its connection stays open. A hold or a claim standing is
        waited for first, then the hold's turn and the lock, then its rpc-server, each for as long as the head
        keeps the connection: a hold is never refused for a card that is taken (docs/node-arbiter.md,
        「Lending」)."""
        try:
            await self._unless_gone(reader, self._hold_free())
        except ConnectionError:
            say("card: the head left while another hold or a claim stood")
            writer.close()
            return
        self.yield_owed = None
        self.uses = None
        began = time.monotonic()
        try:
            await self._unless_gone(reader, self._ready(writer, local))
            # The hold is the one a claim's YIELD goes to from the moment READY is written, so a claim that
            # begins while READY drains is still told, after it, and one that began before it is told right
            # after it. A local hold is told where its engine is to open the control socket its units are
            # unloaded through, where this node keeps a dump store.
            self.holder = writer
            if local and self.units is not None and self.control is not None:
                self.control.unlink(missing_ok=True)
                writer.write(f"READY {self.control}\n".encode())
            else:
                writer.write(b"READY\n")
            if self.yield_owed is not None:
                writer.write(f"YIELD {self.yield_owed}\n".encode())
                self.yield_owed = None
            await writer.drain()
            say(f"card held{' for the head' if local else ''}: ready in {(time.monotonic() - began) * 1000:.0f} ms")
            await self._until_let_go(reader, writer)
        except Refused as refused:
            await self._answer(writer, refused.answer)
        except (ConnectionError, OSError) as fault:
            say(f"card: the hold ended on {type(fault).__name__}: {fault}")
        finally:
            self.holder = None
            self.yield_owed = None
            if self.coming_back is not None:
                self.coming_back.cancel()
                self.coming_back = None
            if self.wanting is not None:
                self.wanting.cancel()
                self.wanting = None
            self.wanted_at = None
            await self._stop(self.server)
            self.server = None
            if self.units is not None:
                await self.units.refresh()
            if self.hold_lock is not None:
                os.close(self.hold_lock)
                self.hold_lock = None
            if self.turns is not None and self.ticket is not None:
                self.turns.done(self.ticket)
            self.ticket = None
            self.held = False
            writer.close()
            say(f"card let go after {time.monotonic() - began:.1f} s")

    @staticmethod
    async def _unless_gone(reader: asyncio.StreamReader, work: Awaitable[None]) -> None:
        """`work` waited for for as long as the head keeps its connection, and cancelled with ConnectionError the
        moment the head closes it. The head says nothing before READY, so its connection reads only as
        closed."""
        waiting = asyncio.ensure_future(work)
        gone = asyncio.ensure_future(reader.read(1))
        try:
            done, _ = await asyncio.wait({waiting, gone}, return_when=asyncio.FIRST_COMPLETED)
        except BaseException:
            waiting.cancel()
            gone.cancel()
            raise
        if waiting in done:
            gone.cancel()
            await asyncio.gather(gone, return_exceptions=True)
            waiting.result()
            return
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        raise ConnectionError("the head left while the hold waited")

    async def _hold_free(self) -> None:
        """Until no other hold stands and no claim does, then the card held for this one in the same step, so two
        heads waiting never both find it free: one hold at a time, and none while a claim stands."""
        while self.held or self.claims:
            await asyncio.sleep(POLL_S)
        self.held = True

    async def _ready(self, writer: asyncio.StreamWriter, local: bool) -> None:
        """The hold's turn and the node's lock taken where it is not packed beside it, then its rpc-server
        started and answering where it is not local. Each is kept as the hold's own as soon as it is had, so a
        hold that ends at any point lets go of what it took."""
        await self._take_lock(writer)
        if not local:
            await self._start()

    def drop(self, files: list[str]) -> int:
        """The pieces of the named slot files removed: each piece is its file's name, a dot and its
        number. A name that is not a plain file name is passed over."""
        prefixes = tuple(f"{name}." for name in files if not name.startswith(".") and "/" not in name)
        removed = 0
        for piece in list(self.pieces.iterdir()) if prefixes else []:
            if piece.name.startswith(prefixes):
                piece.unlink(missing_ok=True)
                removed += 1
        return removed

    def space(self, name: str) -> str:
        """`SPACE <free> <total> <held>`: the bytes free and in all on the pieces' filesystem, and the
        bytes the named slot file's pieces take here, none for a name that is not a plain file name."""
        usage = shutil.disk_usage(self.pieces)
        held = 0
        if name and not name.startswith(".") and "/" not in name:
            held = sum(piece.stat().st_size for piece in self.pieces.glob(f"{name}.*") if piece.is_file())
        return f"SPACE {usage.free} {usage.total} {held}"

    async def _fetch(self, writer: asyncio.StreamWriter, name: str) -> None:
        """Every piece of one slot file, each as a `PIECE <name> <size>` line and its bytes, then END."""
        try:
            if name and not name.startswith(".") and "/" not in name:
                for piece in sorted(self.pieces.glob(f"{name}.*")):
                    size = piece.stat().st_size
                    writer.write(f"PIECE {piece.name} {size}\n".encode())
                    with piece.open("rb") as source:
                        while chunk := source.read(CHUNK):
                            writer.write(chunk)
                            await writer.drain()
            writer.write(b"END\n")
            await writer.drain()
        except (ConnectionError, OSError) as fault:
            say(f"card: sending pieces of {name} ended on {type(fault).__name__}")
        writer.close()

    async def _answer(self, writer: asyncio.StreamWriter, answer: str) -> None:
        try:
            writer.write(f"{answer}\n".encode())
            await writer.drain()
        except ConnectionError:
            pass
        writer.close()

    async def _take_lock(self, writer: asyncio.StreamWriter) -> None:
        """The node's lock for a hold that is not packed beside it, kept as the hold's own once taken. Where the
        node keeps a hold queue, the hold waits its turn there first, saying `QUEUED <position> <seconds>`
        whenever its place moves; then it waits for whoever holds the lock to let go."""
        if self.lock_path is None or self.packed:
            return
        if self.turns is not None:
            shown: int | None = None

            async def queued(answer: dict) -> None:
                nonlocal shown
                if answer["position"] != shown:
                    shown = answer["position"]
                    writer.write(f"QUEUED {answer['position']} {answer['waitMs'] / 1000:g}\n".encode())
                    await writer.drain()

            self.ticket = await self.turns.wait(self.lent_to, queued, gives_way_s=LEND_GIVES_WAY_S)
            if self.ticket is None:
                raise Refused(f"REFUSED {self.lent_to} has no place among this node's occupants")
            self.quieted = False
        self.hold_lock = await take_lock(self.lock_path)

    async def _start(self) -> None:
        """The hold's rpc-server started, kept as the hold's own, and waited for until it answers on its port;
        FAILED where it ends first."""
        # Started evictable, with the control socket its units are unloaded through, where the arbiter keeps
        # a dump store; a build without the patch ignores both and its card is given back by YIELD alone.
        env = dict(os.environ)
        if self.units is not None and self.control is not None:
            self.control.unlink(missing_ok=True)
            env.update(GGML_CUDA_EVICTABLE="1", GGML_CUDA_CONTROL=str(self.control))
        self.server = proc = await asyncio.create_subprocess_exec(
            *self.rpc_argv, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL, start_new_session=True, env=env)
        while True:
            if proc.returncode is not None:
                raise Refused(f"FAILED the rpc-server exited with {proc.returncode}")
            try:
                _, probe = await asyncio.open_connection(self.address, self.rpc_port)
                probe.close()
                return
            except OSError:
                pass
            await asyncio.sleep(POLL_S)

    async def _until_let_go(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Until the holder closes its connection or the rpc-server ends under it. A hold told to YIELD lets go
        by closing it, and is waited for however long that takes. A local hold names the process group that
        uses the card with a `USES <group>` line, answered `USING <group>` or `REFUSED <why>`."""
        server = self.server

        async def closed() -> None:
            while line := await reader.readline():
                verb, _, group = line.strip().partition(b" ")
                if verb != b"USES":
                    continue
                writer.write(f"{self._name_user(group.decode(errors='replace'), local=server is None)}\n".encode())
                await writer.drain()

        watching = [asyncio.ensure_future(closed())]
        if server is not None:
            watching.append(asyncio.ensure_future(server.wait()))
        _, pending = await asyncio.wait(watching, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        if server is not None and server.returncode is not None:
            say(f"card: the rpc-server exited with {server.returncode} while held")

    def _name_user(self, group: str, local: bool) -> str:
        """The process group a local hold says puts work on the card, whose processes on the card are known as
        the lend service's, or why it is refused: a lent hold's user is its rpc-server, and the arbiter's own
        group, or one that is no group at all, is never named."""
        if not local:
            return "REFUSED a hold with an rpc-server names no process group"
        if not group.isdigit() or int(group) <= 1:
            return "REFUSED not a process group"
        if int(group) == os.getpgid(0):
            return "REFUSED the arbiter's own process group"
        self.uses = int(group)
        return f"USING {group}"

    @staticmethod
    async def _stop(proc: asyncio.subprocess.Process | None) -> None:
        """The rpc-server asked to stop and waited for until it has ended, which empties the card
        (docs/node-arbiter.md, 「Lending」)."""
        if proc is None or proc.returncode is not None:
            return
        proc.send_signal(signal.SIGTERM)
        await proc.wait()

    def _ask_yield(self, claimant: str) -> None:
        """The standing hold told to YIELD for a claim; one not yet READY is told right after it is."""
        if self.holder is not None:
            self._tell(f"YIELD {claimant}")
        elif self.held:
            self.yield_owed = claimant

    def _tell(self, line: str) -> None:
        """A line on the standing hold, which the head reads as it reads YIELD."""
        if self.holder is not None:
            try:
                self.holder.write(f"{line}\n".encode())
            except (ConnectionError, RuntimeError):
                pass

    def _let_lock_go(self) -> None:
        """The standing hold's lock and turn given back while its units are out: the card's rest is inert
        memory, since its rpc-server computes nothing until every unit is back."""
        if self.hold_lock is not None:
            os.close(self.hold_lock)
            self.hold_lock = None
        if self.turns is not None and self.ticket is not None:
            self.turns.done(self.ticket)
            self.ticket = None

    def unit_out(self) -> dict | None:
        """The first of the hold's units still out, as the card shows it, and the size it needs back; None where
        every unit stands on the card. A restore the head's `WANT` starts names it in its ticket, so the master
        places room for it by the rules (docs/api.md, 「Admission on a shared pool」)."""
        if self.units is None:
            return None
        return next((one for one in self.units.shown() if one["state"] != units_mod.RESIDENT), None)

    async def _take_lock_back(self, waits: bool = False) -> None:
        """The standing hold's turn and lock taken again before its units come back, saying `QUEUED <position>
        <seconds>` on the hold whenever its place moves, the turn waited for however long it takes and the lock
        until whoever holds it lets go. A restore the head's WANT started (`waits`) names the unit it brings
        back."""
        if self.lock_path is None or self.packed or self.hold_lock is not None:
            return
        if self.turns is not None:
            # The request waiting at the owner's door, or the one the head's WANT waits for where it has waited
            # longer, arrived before anyone asking at this rank meanwhile (docs/node-arbiter.md, 「Lending」).
            door = self.units.stage if self.units is not None else units_mod.Stage()
            waited_s = max(door.waiting_s if door.waiting else 0.0,
                           time.monotonic() - self.wanted_at if self.wanted_at is not None else 0.0)
            shown: int | None = None

            async def queued(answer: dict) -> None:
                nonlocal shown
                if answer["position"] != shown:
                    shown = answer["position"]
                    self._tell(f"QUEUED {answer['position']} {answer['waitMs'] / 1000:g}")

            # A restore the head's WANT starts names the unit it brings back, so the master may make room for
            # it by the rules; the hold's first turn takes none, the unit asked for being the hold's own card.
            out = self.unit_out() if waits else None
            need = None if out is None else {"unitName": out["name"], "vramMiB": out["vramMiB"]}
            waiting = self.turns.wait(self.lent_to, queued, gives_way_s=LEND_GIVES_WAY_S, waited_s=waited_s,
                                      need=need)
            self.ticket = await waiting
            if self.ticket is None:
                raise units_mod.NoRoom(f"{self.lent_to} has no place among this node's occupants")
            self.quieted = False
        try:
            self.hold_lock = await take_lock(self.lock_path)
        except BaseException:
            # The WANT taken back while the lock was waited for: the turn is not kept either.
            if self.turns is not None and self.ticket is not None:
                self.turns.done(self.ticket)
                self.ticket = None
            raise

    async def evict(self, names: list[str] | None, reason: str, claimant: str | None = None,
                    hand_on: bool = True) -> list[dict]:
        """Units of the standing hold unloaded, each where the node's rules put it, within the host memory
        the claims standing (and `claimant`'s) leave, and the head told on the hold once any is out, with
        `EVICTED claim <claimant>` where they went out for a claim and `EVICTED <reason>` otherwise. Its
        lock and turn are given back only once every unit asked for went out: one still on the card keeps
        both, so nobody is handed a card the hold's memory still fills; and where the asker says more of its
        units follow (`hand_on` false), they are kept until the last of them is out."""
        if self.units is None:
            return [{"name": name, "ok": False, "error": "this node lends no evictable card"} for name in names or ["*"]]
        aside = await self._want_aside()
        try:
            async with self.moving:
                outcomes = await self.units.evict(names, reason, self.placing(claimant))
                whole = bool(outcomes) and all(one["ok"] for one in outcomes)
                if self.units.out():
                    if whole and hand_on:
                        self._let_lock_go()
                    self._tell(f"EVICTED claim {claimant}" if claimant is not None else f"EVICTED {reason}")
                say(f"units: out for {reason}: {units_mod.outcome_line(outcomes)}"
                    + ("" if whole else "; the lock and the turn are kept until every unit asked for is out"))
                return outcomes
        finally:
            if aside:
                self._start_wanting()

    async def restore(self, names: list[str] | None, waits: bool = False) -> list[dict]:
        """Units of the standing hold loaded back, its lock taken again first; NoRoom where it cannot be. One
        the head's WANT started (`waits`) waits for the turn however long it takes, and finds nothing to do
        where another move brought the units back first. One asked otherwise while the hold's turn is not its
        own takes the hold's place in the card's line as a WANT does, the units coming back when its turn
        comes, and says so as NoRoom (docs/api.md, 「Card units」)."""
        if self.units is None:
            return []
        if not waits and self._takes_turn():
            if self.claims:
                raise units_mod.NoRoom(f"{self.claimed()} claims this node")
            self._queue_restore()
            raise units_mod.NoRoom("the hold waits its turn in the card's line, and its units come back once it comes")
        aside = False if waits else await self._want_aside()
        try:
            async with self.moving:
                if self.claims:
                    raise units_mod.NoRoom(f"{self.claimed()} claims this node")
                if waits and not self.units.out():
                    return []
                await self._take_lock_back(waits)
                self.loading = True
                try:
                    outcomes = await self.units.restore(names)
                except units_mod.NoRoom:
                    if self.units.out():
                        self._let_lock_go()
                    raise
                finally:
                    self.loading = False
                if not self.units.out():
                    self.wanted_at = None
                    self._tell("RESTORED")
                say(f"units: back: {units_mod.outcome_line(outcomes)}")
                return outcomes
        finally:
            if aside:
                self._start_wanting()

    def _takes_turn(self) -> bool:
        """Whether the standing hold's units wait for its turn and lock before they come back: a hold not packed
        beside the lock, with units out and neither the lock nor the turn its own now."""
        return (self.held and self.turns is not None and self.lock_path is not None and not self.packed
                and self.hold_lock is None and self.units is not None and self.units.out())

    def _queue_restore(self) -> None:
        """The hold's units asked back through its place in the card's line, standing from now unless a WANT
        already stands earlier."""
        if self.wanted_at is None:
            self.wanted_at = time.monotonic()
        self._start_wanting()

    def want(self, seconds: float) -> None:
        """The head's request waits for this card, `seconds` so far (docs/node-arbiter.md, 「Lending」): a standing hold
        whose units are out takes its place in the queue through its own restore, standing by those seconds.
        While a claim stands, or the units come back after one, the ask is kept for that return and nothing
        else moves; with no hold or every unit on the card it changes nothing."""
        if not self.held or self.units is None or not self.units.out():
            return
        since = time.monotonic() - seconds
        self.wanted_at = since if self.wanted_at is None else min(self.wanted_at, since)
        self._start_wanting()

    def _start_wanting(self) -> None:
        """The restore a WANT asks for started, where the ask stands, the units are out and neither a claim nor
        another return of theirs is under way."""
        if self.wanted_at is None or not self.held or self.units is None or not self.units.out() or self.claims:
            return
        if any(task is not None and not task.done() for task in (self.coming_back, self.wanting)):
            return
        self.wanting = asyncio.get_running_loop().create_task(self._want_back())

    async def _want_aside(self) -> bool:
        """A WANT's restore still waiting for its turn set aside while another move of the units runs, so
        the wait holds no move up; True where one was, to be started again after."""
        task = self.wanting
        if task is None or task.done() or self.loading or task is asyncio.current_task():
            return False
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        self.wanting = None
        return True

    def unwant(self) -> None:
        """No request of the head's waits for this card any more: the ask is taken back, and its restore with
        it where the units have not begun to come back."""
        self.wanted_at = None
        if self.wanting is not None and not self.wanting.done() and not self.loading:
            self.wanting.cancel()
            self.wanting = None

    async def _want_back(self) -> None:
        """The units the head's WANT asked back loaded once the hold's turn comes, tried again while the card
        has not the room; given up once the ask is taken back, a claim begins or the units are back."""
        while self.wanted_at is not None and self.held and not self.claims and self.units is not None and self.units.out():
            try:
                await self.restore(None, waits=True)
                return
            except units_mod.NoRoom as why:
                say(f"units: not back yet for the head's request: {why}")
                await asyncio.sleep(2.0)

    async def lower(self) -> list[dict]:
        """Dumps kept in host memory written to the store, or dropped where their slots hold them, until the
        host memory the claims standing need is available: the lent units' first, then every other owner's,
        whose lowering is its own (a dumped engine's, ended); nothing where it already is."""
        floor = self.floor_bytes()

        def enough() -> bool:
            available = units_mod.memory_available()
            return floor < units_mod.NO_RAM and available is not None and available >= floor

        if enough() or self.dumps_bytes() == 0:
            return []
        owning = ([self.units] if self.units is not None else []) + (list(self.owners.units.values()) if self.owners is not None else [])
        outcomes: list[dict] = []
        async with self.moving:
            for units in owning:
                if enough():
                    break
                outcomes += await units.lower(enough)
        if outcomes:
            freed = sum(one["freed"] for one in outcomes if one["ok"]) / 2**30
            say(f"units: {freed:.1f} GiB of host memory given back for {' '.join(self.claims) or 'nothing'}: "
                + "; ".join(f"{one['name']} #{one['buffer']} {'in ' + str(one['ms']) + ' ms' if one['ok'] else one['error']}" for one in outcomes))
        return outcomes

    def follow_use(self) -> None:
        """The standing hold's turn in use or resting as its engine's use says (docs/node-arbiter.md, 「Lending」): in use
        from its grant and from its units' owner's next graph or a use waiting at its door, resting from the
        head's QUIET; no span without a graph rests it."""
        if self.turns is None or self.ticket is None or self.units is None or not self.units.connected:
            return
        door = self.units.stage
        if door.graphs != self.graphs_seen or door.waiting:
            self.graphs_seen, self.quieted = door.graphs, False
        self.turns.follow_use(self.ticket, not self.quieted)
        # Passed at its request boundary to one of its rank whose request waits, once a turn, never on time.
        passing = self.turns.passes_to(self.ticket)
        if passing is not None and self.passed != self.ticket:
            self.passed = self.ticket
            self._tell(f"PASS {passing}")

    async def quiet(self) -> None:
        """The standing hold's owner said to compute nothing for a while (docs/node-arbiter.md, 「Lending」): the units are
        read first, so a graph computed before it counts as before it, and its turn rests at once, until the
        owner's next graph or a use waiting at its door."""
        if self.units is None:
            return
        await self.units.refresh()
        self.follow_use()
        self.quieted = True
        self.follow_use()

    def claim_holds(self) -> bool:
        """Whether the card is the claim's: the lock held for it and the host memory it needs given back."""
        return self.claim_lock is not None and (self.lowering is None or self.ram_ready)

    async def _keep_ram_low(self) -> None:
        """While a claim stands, the host memory its claimants need kept available: dumps lowered at once,
        and again whenever the available memory falls below it."""
        try:
            while self.claims:
                try:
                    await self.lower()
                except Exception as fault:  # noqa: BLE001 - a fault is said and the claim keeps the card
                    say(f"units: lowering failed: {type(fault).__name__}: {fault}")
                self.ram_ready = True
                await asyncio.sleep(LOWER_POLL_S)
        finally:
            self.ram_ready = True

    async def _back_after_claim(self) -> None:
        """Every unit a claim put out loaded back once the node is given back: through the hold's place in the
        card's line where it takes turns, else tried again while the card has not the room."""
        while self.held and not self.claims and self.units is not None and self.units.out():
            if self._takes_turn():
                # This return hands itself over to the hold's place in the line, which it would otherwise stand
                # in the way of.
                self.coming_back = None
                self._queue_restore()
                return
            try:
                await self.restore(None)
                return
            except units_mod.NoRoom as why:
                say(f"units: not back yet after the claim: {why}")
                await asyncio.sleep(2.0)

    async def _evict_for_claim(self, name: str) -> None:
        """Every unit out for a claim; where that fails the hold is told to YIELD after all."""
        outcomes = await self.evict(None, name, claimant=name)
        if not outcomes or not all(one["ok"] for one in outcomes):
            say(f"{name}: the units could not all be unloaded; the hold is told to YIELD")
            self._ask_yield(name)

    def claim_started(self, name: str, seen: str) -> None:
        """A claimant's claim on the node, `seen` saying what made it: the lent hold's units unloaded where its
        owner can (its lock let go for the claim) and the hold told to YIELD where it cannot, the claimant
        coming before it; dumps kept in host memory lowered as far as the claimant needs; and the node's lock
        taken for the claim once whoever holds it lets go."""
        if not self.claim_counts(name):
            say(f"{name}: {seen}, and it has no place among this node's occupants")
            return
        first = not self.claims
        self.claims[name] = time.monotonic()
        say(f"{name}: {seen}; the node gives way")
        if self.coming_back is not None:
            self.coming_back.cancel()
            self.coming_back = None
        # A WANT waiting for its turn waits for the claim's end instead, kept for the return after it.
        if self.wanting is not None and not self.loading:
            self.wanting.cancel()
            self.wanting = None
        loop = asyncio.get_running_loop()
        if self.claim_yields(name) and self.held and self.units is not None and self.units.evictable():
            # Units already out stay where they are; what is still on the card follows them.
            loop.create_task(self._evict_for_claim(name))
        elif self.claim_yields(name):
            self._ask_yield(name)
        # Every claimant's ticket waits for the host memory it needs, a later one's for the next look.
        self.ram_ready = False
        if first or self.lowering is None or self.lowering.done():
            self.lowering = loop.create_task(self._keep_ram_low())
        if self.lock_path is not None and self.shutting_out is None:
            self.shutting_out = loop.create_task(self._shut_out())

    def claim_ended(self, name: str) -> None:
        since = self.claims.pop(name, None)
        if since is None:
            return
        say(f"{name}: no ticket, container or process of it on the card any more, {time.monotonic() - since:.0f} s after its claim began")
        if self.claims:
            return
        self.yield_owed = None
        if self.units is not None and self.units.out() and self.held:
            self.coming_back = asyncio.get_running_loop().create_task(self._back_after_claim())
        if self.shutting_out is not None:
            self.shutting_out.cancel()
            self.shutting_out = None
        if self.lowering is not None:
            self.lowering.cancel()
            self.lowering = None
        if self.claim_lock is not None:
            os.close(self.claim_lock)
            self.claim_lock = None
        say("claim: the node is given back")

    async def _shut_out(self) -> None:
        """The node's lock taken for as long as a claim stands, as soon as whoever holds it lets go, however
        long that takes: no holder is ended for it. This process's own lent hold lets go of it by itself."""
        assert self.lock_path is not None
        began = time.monotonic()
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o666)
        try:
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    self.claim_lock, fd = fd, -1
                    say(f"claim: the card lock is held for {self.claimed()}, {time.monotonic() - began:.1f} s after the claim began")
                    return
                except BlockingIOError:
                    pass
                await asyncio.sleep(POLL_S * 4)
        finally:
            if fd >= 0:
                os.close(fd)


async def take_lock(path: Path) -> int:
    """The node's lock taken as soon as whoever holds it lets go, looked at every poll, however long that
    takes; its descriptor."""
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o666)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fd
            except BlockingIOError:
                await asyncio.sleep(POLL_S)
    except BaseException:
        os.close(fd)
        raise


def keep_alive(sock: socket.socket | None) -> None:
    """TCP keep-alive probes on a connection, which tell a peer gone without closing as a broken connection."""
    if sock is None:
        return
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, KEEP_ALIVE_IDLE_S)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, KEEP_ALIVE_EVERY_S)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, KEEP_ALIVE_PROBES)


def rpc_argv(binary: str, address: str) -> list[str]:
    return [binary, "-H", address, "-p", str(RPC_PORT), "-c"]


@dataclass
class Lending:
    """The card lent to an engine's head: the key it asks with, the address this node waits on, the service
    the card is lent to, the rpc-server and its folders, and whether the hold is packed beside the lock."""
    key: str
    address: str
    service: str
    rpc_server: str
    rpc_cache: Path
    pieces: Path
    packed: bool


LEND_SETTINGS = ("LLM_KEY", "CARD_ADDRESS", "CARD_LEND_SERVICE", "CARD_RPC_SERVER", "CARD_RPC_CACHE", "CARD_SLOT_DIR")


def lending(env: dict[str, str]) -> Lending | str | None:
    """The lend settings, None where the node lends nothing, or what is missing from them."""
    if env.get("LLM_KEY", "") == "" and env.get("CARD_ADDRESS", "") == "":
        return None
    missing = [name for name in LEND_SETTINGS if env.get(name, "") == ""]
    if missing:
        return "lending needs " + " ".join(missing)
    return Lending(env["LLM_KEY"], env["CARD_ADDRESS"], env["CARD_LEND_SERVICE"], env["CARD_RPC_SERVER"],
                   Path(env["CARD_RPC_CACHE"]), Path(env["CARD_SLOT_DIR"]), env.get("CARD_PACKED", "") == "1")


class LocalTurn:
    """A turn this process waits for one poll at a time, the desktop's: asked for when first wanted, asked
    after on every poll, and given back with the lock."""

    def __init__(self, turns: Turns, service: str) -> None:
        self.turns = turns
        self.service = service
        self.ticket: int | None = None

    def want(self) -> bool:
        answered = self.turns.again(self.ticket) if self.ticket is not None else None
        if answered is None:
            answered = self.turns.ask(self.service, local=True)
        self.ticket = None if answered is None else answered["id"]
        return answered is not None and answered["turn"]

    def drop(self) -> None:
        if self.ticket is not None:
            self.turns.done(self.ticket)
            self.ticket = None


def store_of(env: dict[str, str]) -> units_mod.Store:
    """The node's dump store, `CARD_STORE` or the one in the arbiter's data folder, and its table beside it
    (docs/placement.md, 「The dump store」)."""
    path = Path(env.get("CARD_STORE", "") or str(Path.home() / ".local/share/bmo-card/store/units.store"))
    store = units_mod.Store(path)
    store.check()
    return store


def version_of() -> str:
    """The version the install wrote beside this file: the commit it was carried from."""
    try:
        return (Path(__file__).resolve().with_name("VERSION")).read_text().strip() or "unknown"
    except OSError:
        return "unknown"


def occupants_path(env: dict[str, str]) -> Path:
    """The node's occupants file, `CARD_OCCUPANTS` or the one beside the arbiter's settings."""
    return Path(env.get("CARD_OCCUPANTS", "") or str(Path.home() / ".config/bmo-card/occupants"))


def rules(card: Card, lend: Lending | None, lock: Path, env: dict[str, str],
          stop: Stop | None = None) -> list[tuple[str, Callable[[], Awaitable[None]]]]:
    """The rules this node keeps, each named, as the settings switch them on, every one under the order
    of the node's occupants."""
    import desktop

    path = occupants_path(env)
    occupants = Occupants(path, path.with_name(f"{path.name}.log"), claimants=lambda: card.claimants,
                          tiers=lambda: card.tiers)
    # The service the card is lent to, which waits its turn in the queue under that name and which a claimant
    # makes yield only where it comes before it.
    lent_to = lend.service if lend is not None else None
    card.claim_counts = lambda name: occupants.present(name)
    card.claim_yields = lambda name: occupants.outranks(name, lent_to)
    turns = Turns(occupants, lock, card.claimed, claim_holds=card.claim_holds)
    card.turns = turns
    stop = stop or Stop()
    stop.turns = turns
    card.lent_to = lent_to or ANY
    seen = desktop.Desktop()
    store = card.units.store if card.units is not None else store_of(env)
    memory = units_mod.CardMemory()

    def on_card(cgroup: Path | None, containers: str | None) -> list[int] | None:
        running = memory.processes()
        return claim_on_card(cgroup, containers, None if running is None else [pid for pid, _ in running])
    # The other owners open their sockets in a folder of the arbiter's own, open to the node account alone.
    owners_folder = Path(env.get("CARD_OWNERS", "") or str(Path.home() / ".local/share/bmo-card/owners"))
    owners_folder.mkdir(parents=True, exist_ok=True)
    owners_folder.chmod(0o700)
    owners = units_mod.Owners(owners_folder, store, lambda service: occupants.rank(service) is not None, lent_to)
    card.owners = owners
    units_api = UnitsApi(card, turns, store, Path(env.get("CARD_RULES", "") or str(Path.home() / ".config/bmo-card/rules.json")),
                         version_of(), memory, desktop=env.get("CARD_DESKTOP", "") == "1", owners=owners)
    # The rules are read before anything else, so the claimants they declare are kept from the start.
    units_api.read_rules()
    occupants.read()

    kept: list[tuple[str, Callable[[], Awaitable[None]]]] = [
        (f"occupants {' '.join(occupants.order)} from {path}", occupants.run),
        ("the order kept on the lock's holders", Keeper(occupants, lock).run),
        (f"the hold queue on 127.0.0.1:{TURN_PORT}", lambda: serve_turns(turns, TURN_PORT, units_api, stop)),
        (f"the units and the store at {store.path}", units_api.run),
    ]
    kept.append((f"claims of {' '.join(claimant.name for claimant in card.claimants) or 'the claimants the rules will declare'}",
                 ClaimWatch(lambda: card.claimants, card.claim_started, card.claim_ended, asked=turns.claim_asked,
                            on_card=on_card).run))
    if env.get("CARD_DESKTOP", "") == "1":
        kept.append(("desktop", lambda: desktop.watch_desktop(
            desktop.Nvml(), seen, desktop.DeskLock(lock), lambda: bool(card.claims),
            lambda: bool(lock_holders(lock, os.getpid())), lambda: occupants.present(DESKTOP), LocalTurn(turns, DESKTOP))))
    if lend is not None:
        async def lend_card() -> None:
            if stop.event.is_set():
                return
            server = await asyncio.start_server(stop.holds(card.serve), lend.address, HOLD_PORT)
            if stop.event.is_set():
                server.close()
                await server.wait_closed()
                return
            stop.lend_server = server
            async with server:
                await server.serve_forever()
        kept.append((f"lent from {lend.address}:{HOLD_PORT}", lend_card))
    return kept


async def main_async(kept: list[tuple[str, Callable[[], Awaitable[None]]]], lock: Path, stop: Stop) -> None:
    say(f"card: the lock is {lock}; " + "; ".join(name for name, _ in kept))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.signal)
    stopping = asyncio.ensure_future(stop.event.wait())
    running = [asyncio.ensure_future(run()) for _, run in kept]
    done, _ = await asyncio.wait([*running, stopping], return_when=asyncio.FIRST_COMPLETED)
    if stopping not in done:
        # A rule ended or failed: the process ends as it would without a stop, its failure with it.
        stopping.cancel()
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        for task in done:
            task.result()
        return
    say(f"card: stopping; the calls in hand are waited for {stop.deadline_s:g} s")
    await stop.drain()
    for task in running:
        task.cancel()
    await asyncio.gather(*running, return_exceptions=True)


def main() -> int:
    env = dict(os.environ)
    lend = lending(env)
    if isinstance(lend, str):
        say(f"card: {lend}")
        return 2
    lock = Path(env.get("CARD_LOCK", "") or str(Path.home() / ".gpu.lock"))
    lock.parent.mkdir(parents=True, exist_ok=True)
    if lend is None:
        # Nothing is lent: the card is held by nobody through this process, which keeps the claims alone.
        card = Card("", "", lock, [], Path.home())
    else:
        lend.rpc_cache.mkdir(parents=True, exist_ok=True)
        lend.pieces.mkdir(parents=True, exist_ok=True)
        # llama.cpp keeps the rpc-server's tensor cache under LLAMA_CACHE, and the patched rpc-server writes
        # and reads its slot pieces under GGML_RPC_STATE_DIR.
        os.environ["LLAMA_CACHE"] = str(lend.rpc_cache)
        os.environ["GGML_RPC_STATE_DIR"] = str(lend.pieces)
        card = Card(lend.key, lend.address, lock, rpc_argv(lend.rpc_server, lend.address), lend.pieces, packed=lend.packed)
        # The lent units, unloaded through the control socket their owner opens in the arbiter's own folder:
        # the rpc-server this starts, or the engine of a local hold.
        run = Path.home() / ".local/share/bmo-card/run"
        run.mkdir(parents=True, exist_ok=True)
        run.chmod(0o700)
        card.control = run / "control.sock"
        card.units = units_mod.Units(lend.service, units_mod.Owner(card.control), store_of(env))
    stop = Stop()
    asyncio.run(main_async(rules(card, lend, lock, env, stop), lock, stop))
    return 0


if __name__ == "__main__":
    sys.exit(main())
