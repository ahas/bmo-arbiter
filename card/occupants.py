"""Who may be on the card (docs/node-arbiter.md): the node's occupants in their order, what the machine
says of the processes holding the card lock, and the keeper that ends a holder with no place among them."""

from __future__ import annotations

import asyncio
import os
import re
import signal
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import units as units_mod

# The occupant the arbiter itself sees on a person's desktop, as the occupants file names it, and the word
# standing for every declared service the file does not name.
DESKTOP = "desktop"
ANY = "*"
# What joins the names of one rank in the occupants file: occupants that never push each other out.
SAME_RANK = "="
OCCUPANT_NAME = re.compile(r"[a-z0-9][a-z0-9-]*")
# The order where a node keeps no occupants file: any service, the claimants that stand first before it.
DEFAULT_OCCUPANTS = (ANY,)
# The tier of an occupant the node's rules name none for, and of the desktop (docs/placement.md, 「Tiers」).
DEFAULT_TIER = 2.0
DESKTOP_TIER = 0.0
# How often the occupants file is looked at, and the lock's holders read against it.
OCCUPANTS_POLL_S = 1.0
KEEP_POLL_S = 1.0
# What a process of a service that puts work on a card declares itself by, in its own environment.
SERVICE_VARIABLE = b"BMO_CARD_SERVICE"


def say(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


@dataclass(frozen=True)
class Stat:
    """What the kernel says of a process: its state, its process group, whether it has a controlling terminal,
    and the clock tick it started at."""
    state: str
    group: int
    tty: int
    tick: int


def _stat(proc: Path, pid: int) -> Stat | None:
    """What the kernel says of a process, or None where it has gone."""
    try:
        text = (proc / str(pid) / "stat").read_text()
        fields = text[text.rfind(")") + 2:].split()
        return Stat(fields[0], int(fields[2]), int(fields[4]), int(fields[19]))
    except (OSError, IndexError, ValueError):
        return None


def _argv(proc: Path, pid: int) -> list[str]:
    try:
        return [part.decode(errors="replace") for part in (proc / str(pid) / "cmdline").read_bytes().split(b"\0") if part]
    except OSError:
        return []


def _lock_pids(lock: Path, mine: int, waiting: bool) -> list[int]:
    """The processes other than this one holding, or waiting for, a flock on the file, read from the kernel's
    table. A held lock reads `1: FLOCK ADVISORY WRITE <pid> <dev>:<inode> 0 EOF`; a waiter reads
    `1: -> FLOCK …`."""
    try:
        stat = lock.stat()
        table = Path("/proc/locks").read_text().splitlines()
    except OSError:
        return []
    where = f"{os.major(stat.st_dev):02x}:{os.minor(stat.st_dev):02x}:{stat.st_ino}"
    found = []
    at, pid_at, where_at = (2, 5, 6) if waiting else (1, 4, 5)
    for fields in (line.split() for line in table):
        if (len(fields) > where_at and fields[at] == "FLOCK" and fields[where_at] == where
                and fields[pid_at].isdigit() and int(fields[pid_at]) != mine):
            found.append(int(fields[pid_at]))
    return found


def lock_holders(lock: Path, mine: int) -> list[int]:
    """The processes other than this one holding a flock on the file, read from the kernel's table."""
    return _lock_pids(lock, mine, waiting=False)


def lock_waiters(lock: Path, mine: int) -> list[int]:
    """The processes other than this one waiting for a flock on the file: a service that asks for no turn,
    waiting for the card (docs/node-arbiter.md, 「The shared card lock」)."""
    return _lock_pids(lock, mine, waiting=True)


def declared_service(pid: int, proc: Path = Path("/proc")) -> str | None:
    """The service a process declares itself part of in its environment, or None where it declares none
    or its environment cannot be read (gone, another account's): a process that says nothing is never
    taken for another service."""
    try:
        environ = (proc / str(pid) / "environ").read_bytes()
    except OSError:
        return None
    for entry in environ.split(b"\0"):
        name, _, value = entry.partition(b"=")
        if name == SERVICE_VARIABLE and value:
            return value.decode(errors="replace")
    return None


def start_tick(pid: int) -> int | None:
    """The clock tick a running process started at, which tells it from a later process given the same pid;
    None where it has ended, reaped or not."""
    stat = _stat(Path("/proc"), pid)
    return None if stat is None or stat.state in ("Z", "X") else stat.tick


def end_group(pid: int, said: str, rule: str) -> bool:
    """A process ended with its process group, never this process's own; `said` names it at its `{}`."""
    try:
        group = os.getpgid(pid)
        if group == os.getpgid(0):
            return False
        name = " ".join(_argv(Path("/proc"), pid)[:2])
        os.killpg(group, signal.SIGTERM)
        say(said.format(f"process group {group} ({name})"))
        return True
    except (ProcessLookupError, PermissionError) as fault:
        say(f"{rule}: could not end {pid}: {type(fault).__name__}")
        return False


def rank_names(word: str) -> list[str]:
    """The occupants one word of the order stands for: one name, or several of one rank joined by `=`."""
    return word.split(SAME_RANK)


def without(order: list[str], names: list[str]) -> list[str]:
    """An order with these names taken out of it, a rank they leave empty with them."""
    kept = [SAME_RANK.join(name for name in rank_names(word) if name not in names) for word in order]
    return [word for word in kept if word]


def by_tier(words: list[str], tiers: dict[str, float], claimant: Callable[[str], bool]) -> list[str]:
    """An order made by tier (docs/node-arbiter.md, 「The occupants」): every name with a place — those the
    words name, and where they hold `*` every occupant the tiers name but a claimant or the desktop — by its
    tier, lower first, those of one tier one word joined by `=`, and `*` last for a service the tiers do not
    name."""
    named = [name for word in words for name in rank_names(word) if name != ANY]
    anyone = any(ANY in rank_names(word) for word in words)
    if anyone:
        named += [name for name in tiers if name not in named and name != DESKTOP and not claimant(name)]

    def tier(name: str) -> float:
        return tiers.get(name, DESKTOP_TIER if name == DESKTOP else DEFAULT_TIER)
    order = [SAME_RANK.join(sorted(name for name in named if tier(name) == level))
             for level in sorted({tier(name) for name in named})]
    return [*order, ANY] if anyone else order


def parse_occupants(text: str) -> list[str]:
    """The occupants file read: the words of its lines, highest first, a `#` starting a remark. Each is
    an occupant's name, several names joined by `=` standing at one rank, or `*` standing for every
    declared service not named. A name twice, a `*` joined to another, or a word that is not a name is
    refused."""
    order: list[str] = []
    named: set[str] = set()
    for line in text.splitlines():
        for word in line.split("#", 1)[0].split():
            names = rank_names(word)
            for name in names:
                if not OCCUPANT_NAME.fullmatch(name) and (name != ANY or len(names) > 1):
                    raise ValueError(f"{word!r} is not an occupant's name")
                if name in named:
                    raise ValueError(f"{name} is named twice")
                named.add(name)
            order.append(word)
    return order


class Occupants:
    """Who may be on the node's card, highest first, as the node's occupants file lists them, the
    claimants the rules stand first before every other whatever the file says. The file is read again
    whenever it changes, and the order made again whenever those claimants change, with no restart; each
    change is said in the journal and kept in the history beside it, and a file that cannot be read leaves
    the order as it stood."""

    def __init__(self, path: Path, history: Path, now: Callable[[], str] = lambda: time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                 claimants: Callable[[], list[units_mod.Claimant]] = lambda: [],
                 tiers: Callable[[], dict[str, float]] = lambda: {}) -> None:
        self.path = path
        self.history = history
        self.now = now
        self.claimants = claimants
        # Every occupant's tier the node's rules carry, which make the ranks where there are any.
        self.tiers = tiers
        self.tiered: dict[str, float] = {}
        self.order: list[str] = list(DEFAULT_OCCUPANTS)
        self.seen: tuple[int, int] | None = None
        self.written: list[str] = list(DEFAULT_OCCUPANTS)
        self.firsts: list[str] = []

    def read(self) -> bool:
        """The file read again where it changed since the last reading, and the claimants standing first
        looked at; whether the order changed."""
        try:
            stat = self.path.stat()
            seen = (stat.st_mtime_ns, stat.st_size)
        except OSError:
            seen = None
        firsts = [claimant.name for claimant in self.claimants() if claimant.first]
        tiers = dict(self.tiers())
        if seen == self.seen and firsts == self.firsts and tiers == self.tiered:
            return False
        if seen != self.seen:
            self.seen = seen
            try:
                self.written = parse_occupants(self.path.read_text()) if seen is not None else list(DEFAULT_OCCUPANTS)
            except (OSError, ValueError) as fault:
                say(f"occupants: {self.path} cannot be read ({fault}); the order stays {' '.join(self.order)}")
                return False
        self.firsts = firsts
        self.tiered = tiers
        # A claimant the rules stand first comes before everyone whatever the file says: it takes the card
        # without asking, and nothing of ours can hold it back.
        if firsts and self.written[:len(firsts)] != firsts:
            say(f"occupants: {' '.join(firsts)} stand first whatever {self.path} says")
        rest = without(self.written, firsts)
        # The tiers make the ranks of those with a place, where the rules carry them; else the file's order does.
        order = [*firsts, *(by_tier(rest, tiers, self.is_claimant) if tiers else rest)]
        if order == self.order:
            return False
        line = f"{self.now()} {' '.join(self.order) or '(none)'} -> {' '.join(order) or '(none)'}"
        say(f"occupants: {line}")
        try:
            with self.history.open("a") as kept:
                kept.write(f"{line}\n")
        except OSError as fault:
            say(f"occupants: the change could not be kept in {self.history} ({type(fault).__name__})")
        self.order = order
        return True

    def rank(self, name: str | None) -> int | None:
        """Where an occupant stands, 0 the highest, or None where the node has no place for it. A process
        declaring nothing stands below every occupant named."""
        if name is None:
            return len(self.order)
        for rank, word in enumerate(self.order):
            if name in rank_names(word):
                return rank
        if name != DESKTOP and not self.is_claimant(name) and ANY in self.order:
            return self.order.index(ANY)
        return None

    def names(self) -> list[str]:
        """Every occupant named, highest first, those of one rank side by side."""
        return [name for word in self.order for name in rank_names(word)]

    def is_claimant(self, name: str | None) -> bool:
        return any(claimant.name == name for claimant in self.claimants())

    def claims_by_ticket(self, name: str | None) -> bool:
        """Whether a ticket asked under this name claims the card, as a claimant seen by its tickets."""
        return any(claimant.name == name and claimant.tickets for claimant in self.claimants())

    def waits_behind_s(self, name: str) -> float:
        """The most seconds a ticket of this claimant waits behind the master's demands that came before it."""
        return next((claimant.waits_behind_s for claimant in self.claimants() if claimant.name == name),
                    units_mod.WAITS_BEHIND_S)

    def present(self, name: str) -> bool:
        return name in self.names()

    def later(self, name: str, other: str) -> bool:
        """Whether a service stands at a later tier than another, one the rules name no tier for at the
        default, as the master compares them; by the order where the rules carry no tiers."""
        if self.tiered:
            def tier(one: str) -> float:
                return self.tiered.get(one, DESKTOP_TIER if one == DESKTOP else DEFAULT_TIER)
            return tier(name) > tier(other)
        mine, theirs = self.rank(name), self.rank(other)
        return theirs is not None and (mine is None or mine > theirs)

    def outranks(self, claimant: str, holder: str | None) -> bool:
        """Whether a claimant of the card comes before a holder of the lock."""
        mine, theirs = self.rank(claimant), self.rank(holder)
        return mine is not None and (theirs is None or mine < theirs)

    async def run(self, poll_s: float = OCCUPANTS_POLL_S) -> None:
        while True:
            self.read()
            await asyncio.sleep(poll_s)


class Keeper:
    """The order kept on the lock's holders once a second. A holder declaring a service the node has no
    place for is ended at once; no holder is ended for keeping the lock, a claim or the desktop waiting until
    it lets go. A holder declaring nothing stands below every occupant named and is never ended. Each process
    is ended once, known by its pid and the tick it started at, so a pid the kernel hands to a later process
    is that process's again."""

    def __init__(self, occupants: Occupants, lock: Path, poll_s: float = KEEP_POLL_S,
                 holders: Callable[[Path, int], list[int]] | None = None,
                 declared: Callable[[int], str | None] = declared_service,
                 end: Callable[[int, str, str], bool] = end_group,
                 started: Callable[[int], int | None] | None = None) -> None:
        self.occupants = occupants
        self.lock = lock
        self.poll_s = poll_s
        self.holders = holders or lock_holders
        self.declared = declared
        self.end = end
        self.started = started or start_tick
        self.ended: set[tuple[int, int | None]] = set()

    def step(self) -> list[int]:
        """One reading of the lock's holders; the processes ended by it."""
        ended = []
        for pid in self.holders(self.lock, os.getpid()):
            service = self.declared(pid)
            which = (pid, self.started(pid))
            if which in self.ended or service is None or self.occupants.rank(service) is not None:
                continue
            self.ended.add(which)
            if self.end(pid, f"occupants: ended {{}} of {service}, which has no place on this node", "occupants"):
                ended.append(pid)
        return ended

    async def run(self) -> None:
        while True:
            self.step()
            await asyncio.sleep(self.poll_s)
