"""Claims (docs/node-arbiter.md, 「Claimants」): what says a claimant is at work, watched poll by poll."""

from __future__ import annotations

import asyncio
import os
import re
import shutil
import subprocess
import time
from collections.abc import Callable
from pathlib import Path

import units as units_mod
from occupants import say

# Where a claimant's unit is looked for, where the rules name one: a system unit on some nodes, the account's
# own user unit on others (docs/node-arbiter.md, 「Claimants」).
CGROUP_ROOT = Path("/sys/fs/cgroup")
# How often a claimant's tickets are looked at, and how often the card and the containers are read for it
# (docs/node-arbiter.md, 「Claimants」).
CLAIM_POLL_S = float(os.environ.get("CARD_CLAIM_POLL_S", "0.1"))
CLAIM_CARD_S = 2.0
# The container runtimes asked for the running containers, a claimant's named by its prefix.
RUNTIMES = frozenset({"docker", "podman"})
# A container's full id as it stands in the cgroup path of a process inside it.
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")


def container_names() -> dict[str, str]:
    """Every running container's full id and name, as each container runtime on the node lists them; a
    runtime that cannot be asked lists none."""
    names: dict[str, str] = {}
    for runtime in sorted(RUNTIMES):
        if shutil.which(runtime) is None:
            continue
        try:
            listed = subprocess.run([runtime, "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"], capture_output=True,
                                    text=True, stdin=subprocess.DEVNULL)
        except (OSError, subprocess.SubprocessError):
            continue
        for line in listed.stdout.splitlines():
            id, _, name = line.strip().partition(" ")
            if id and name:
                names[id] = name
    return names


def claim_containers(containers: str, names: Callable[[], dict[str, str]] = container_names) -> list[str]:
    """The names of the running containers named with the claimant's prefix, as the runtimes list them."""
    return sorted(name for name in names().values() if name.startswith(containers))


def claim_on_card(cgroup: Path | None, containers: str | None, running: list[int] | None, root: Path = CGROUP_ROOT,
                  proc: Path = Path("/proc"), names: Callable[[], dict[str, str]] = container_names) -> list[int] | None:
    """The claimant's processes among those on the card: each in a container named with the claimant's
    prefix, its id matched against the names the runtimes list, asked only where a process on the card lies
    in a container, or, where the rules name the claimant's unit, whose cgroup lies in that unit's. Nothing
    else in the unit is the claimant's. None where the card cannot be read."""
    if running is None:
        return None
    unit = None if cgroup is None else str(cgroup)
    listed: dict[str, str] | None = None
    found = []
    for pid in running:
        try:
            lines = (proc / str(pid) / "cgroup").read_text().splitlines()
        except OSError:
            continue
        paths = [str(root) + line.split(":", 2)[2] for line in lines if line.count(":") >= 2]
        if unit is not None and any(path == unit or path.startswith(unit + "/") for path in paths):
            found.append(pid)
            continue
        ids = [id for path in paths for id in CONTAINER_ID.findall(path)]
        if not containers or not ids:
            continue
        if listed is None:
            listed = names()
        if any(listed.get(id, "").startswith(containers) for id in ids):
            found.append(pid)
    return sorted(found)


def claim_cgroup(unit: str, root: Path = CGROUP_ROOT) -> Path | None:
    """A claimant's cgroup wherever its unit runs: a system unit, or a user unit in an account's own manager;
    a path is the cgroup named outright."""
    if unit.startswith("/"):
        return Path(unit)
    system = root / "system.slice" / unit
    if system.is_dir():
        return system
    users = sorted(root.glob(f"user.slice/user-*.slice/user@*.service/app.slice/{unit}"))
    return users[0] if users else None


class ClaimWatch:
    """Every claimant's claim on the card, read every poll from its tickets standing (`asked`), and every two
    seconds from its containers running and its processes on the card, those in its containers or, where
    the rules name its unit, in that unit's cgroup: `started` is called, with the claimant and what was
    seen, when any appears, and `ended` at the first poll that finds none of them. A container running under
    a granted ticket is the same claim. Nothing else that runs on the node claims. The claimants are the
    rules' as they stand at each poll, so one added to the rules is watched within the poll and needs no
    restart. The runtimes and the card are read on a thread of their own, so one slow to answer holds up its
    own reading alone, the claim standing as last read meanwhile."""

    def __init__(self, claimants: Callable[[], list[units_mod.Claimant]], started: Callable[[str, str], None],
                 ended: Callable[[str], None], poll_s: float = CLAIM_POLL_S,
                 containers: Callable[[str], list[str]] = claim_containers,
                 asked: Callable[[str], bool] = lambda name: False,
                 cgroup: Callable[[str], Path | None] = claim_cgroup,
                 on_card: Callable[[Path | None, str | None], list[int] | None] = lambda cgroup, containers: None,
                 card_every_s: float = CLAIM_CARD_S) -> None:
        self.claimants = claimants
        self.started = started
        self.ended = ended
        self.poll_s = poll_s
        self.containers = containers
        self.asked = asked
        self.cgroup = cgroup
        self.on_card = on_card
        self.card_every_s = card_every_s
        self.present: set[str] = set()
        self.where: dict[str, Path] = {}
        self.missing: set[str] = set()
        # The card and the containers as last read for each claimant, and when.
        self.card_read: dict[str, tuple[float, list[int] | None, list[str]]] = {}

    def _unit(self, claimant: units_mod.Claimant) -> Path | None:
        """The cgroup of the claimant's unit where the rules name one and it is there, said once where not."""
        name = claimant.name
        if claimant.cgroup is None:
            return None
        cgroup = self.where.get(name)
        if cgroup is None or not cgroup.exists():
            cgroup = self.cgroup(claimant.cgroup)
            if cgroup is None or not cgroup.exists():
                if name not in self.missing:
                    self.missing.add(name)
                    say(f"{name}: {claimant.cgroup} is not there; none of its processes on the card is known by it")
                return None
            self.where[name] = cgroup
            self.missing.discard(name)
        return cgroup

    def read(self, now: float) -> None:
        """The card and the containers read for every claimant whose last reading is two seconds old: its
        processes on the card, None where the card cannot be read, and its containers running."""
        for claimant in self.claimants():
            last = self.card_read.get(claimant.name)
            if last is not None and now - last[0] < self.card_every_s:
                continue
            unit = self._unit(claimant)
            if unit is None and not claimant.containers:
                self.card_read[claimant.name] = (now, [], [])
            else:
                self.card_read[claimant.name] = (now, self.on_card(unit, claimant.containers),
                                                 self.containers(claimant.containers) if claimant.containers else [])

    def seen(self, claimant: units_mod.Claimant) -> str | None:
        """What of the claimant claims the card now, said for the journal, or None: a ticket standing, else
        the card and the containers as last read."""
        if claimant.tickets and self.asked(claimant.name):
            return "a ticket was asked for"
        _, on_card, running = self.card_read.get(claimant.name, (0.0, None, []))
        if on_card:
            return f"a process of it is on the card (process {on_card[0]})"
        if running:
            return f"a container of it runs ({running[0]})"
        return None

    def weigh(self) -> None:
        """Each claim begun where something of its claimant is seen, and ended where nothing is."""
        claimants = self.claimants()
        for claimant in claimants:
            found = self.seen(claimant)
            if found and claimant.name not in self.present:
                self.present.add(claimant.name)
                self.started(claimant.name, found)
            elif not found and claimant.name in self.present:
                self._end(claimant.name)
        # A claimant the rules no longer declare claims nothing.
        for name in self.present - {claimant.name for claimant in claimants}:
            self._end(name)

    def step(self, now: float) -> None:
        """One poll: the readings due taken, then the claims weighed."""
        self.read(now)
        self.weigh()

    def _end(self, name: str) -> None:
        self.present.discard(name)
        self.ended(name)

    async def run(self) -> None:
        reading: asyncio.Future[None] | None = None
        while True:
            if reading is None or reading.done():
                if reading is not None:
                    # A reading that failed fails the rule, as one on the loop would.
                    reading.result()
                reading = asyncio.ensure_future(asyncio.to_thread(self.read, time.monotonic()))
            self.weigh()
            await asyncio.sleep(self.poll_s)
