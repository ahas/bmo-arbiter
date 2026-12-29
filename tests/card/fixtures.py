"""What the node arbiter's tests share: the package under test, its stand-ins and the helpers that wait."""

from __future__ import annotations

import importlib.util
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler
from pathlib import Path

# The node arbiter's package, `card/` at the repository's root, whose modules the tests import as it does.
HERE = Path(__file__).resolve().parents[2] / "card"
sys.path.insert(0, str(HERE))

# The oldest Python `turn.py` runs on, made by the testbed's setup (testbed.toml).
OLDEST_PYTHON = HERE.parent / "tests" / ".venv" / "bin" / "python"

# The test's own folder is named `card` too, so the arbiter's own file is loaded under a name of its own.
_spec = importlib.util.spec_from_file_location("card_arbiter", HERE / "card.py")
card = importlib.util.module_from_spec(_spec)
sys.modules["card_arbiter"] = card
_spec.loader.exec_module(card)

import hold_api  # noqa: E402
import hold_queue  # noqa: E402
import occupants as occupants_mod  # noqa: E402
import units  # noqa: E402

# Claimants as the rules declare them; none is known to the arbiter by its name.
TESTER = units.Claimant("tester", containers="tester-", ram_free_bytes=None)
BATCH = units.Claimant("batch", first=False, tickets=False, ram_free_bytes=8 << 30)


def oldest_python(test: unittest.TestCase) -> str:
    if not OLDEST_PYTHON.exists():
        test.fail(f"{OLDEST_PYTHON} is missing; `bmo-testbed setup` makes it")
    return str(OLDEST_PYTHON)


def unanswering_port(test: unittest.TestCase) -> int:
    """A port on the IPv4 loopback where nothing answers and every machine the suite runs on refuses a
    connection at once: held bound and never listening for the test's life. A closed port nothing holds is
    not refused on a mirrored-network WSL machine; the connection waits there until it times out."""
    held = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    held.bind(("127.0.0.1", 0))
    test.addCleanup(held.close)
    return held.getsockname()[1]


def temp_folder(test: unittest.TestCase) -> Path:
    """A folder of the test's own, removed when it ends."""
    root = Path(tempfile.mkdtemp())
    test.addCleanup(shutil.rmtree, root, ignore_errors=True)
    return root


def serving(handler: type[BaseHTTPRequestHandler]) -> hold_api.HoldServer:
    """The hold API's own listener on a free loopback port, serving, and quick to shut down."""
    server = hold_api.HoldServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    return server


def serve(test: unittest.TestCase, handler: type[BaseHTTPRequestHandler]) -> hold_api.HoldServer:
    """`serving`, shut down when the test ends."""
    server = serving(handler)
    test.addCleanup(server.server_close)
    test.addCleanup(server.shutdown)
    return server


def until(test: unittest.TestCase, met: Callable[[], object], said: str, within_s: float = 5.0) -> None:
    deadline = time.monotonic() + within_s
    while not met():
        test.assertLess(time.monotonic(), deadline, said)
        time.sleep(0.01)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


class StandInOwner:
    """An owner's control socket as the CUDA backend answers it, over buffers held in a dict: where each is,
    whether its slot holds it, and what it keeps in host memory."""

    def __init__(self, buffers: list[tuple[int, str, int]]) -> None:
        self.buffers = {id: {"part": part, "bytes": size, "state": "resident", "clean": False, "ram": 0} for id, part, size in buffers}
        self.asked: list[str] = []
        # The graphs computed so far and whether a use waits at the door, as the STATE line says them.
        self.graphs = 1
        self.waiting = False

    def present(self) -> bool:
        return True

    async def ask(self, line: str, until_end: bool = False) -> list[str]:
        self.asked.append(line)
        verb, id, *rest = line.split() + ["0"]
        if verb == "LIST":
            listed = [f"BUFFER {n} 0 {b['bytes']} {b['bytes'] + 4096} {b['part']} {b['state']} {'clean' if b['clean'] else 'dirty'} {b['ram']}"
                      for n, b in self.buffers.items()]
            out = sum(b["state"] != "resident" for b in self.buffers.values())
            return [*listed, f"STATE {out} {int(self.waiting)} 0 {self.graphs} 0 0 0", "END"]
        buffer = self.buffers[int(id)]
        if verb == "EVICT":
            to_ram = rest[0] == "ram"
            buffer["state"], buffer["ram"] = ("ram", buffer["bytes"]) if to_ram else ("evicted", 0)
            buffer["clean"] = buffer["clean"] or not to_ram
            return [f"EVICTED {id} {buffer['bytes']} 1.0 {'ram' if to_ram else 'disk'}"]
        if verb == "LOWER":
            written = 0 if buffer["clean"] else buffer["bytes"]
            buffer.update(state="evicted", ram=0, clean=True)
            return [f"LOWERED {id} {written} 1.0"]
        buffer.update(state="resident", ram=0)
        return [f"RESTORED {id} {buffer['bytes']} 1.0"]


class TurnsFixture:
    """A hold queue over a stand-in lock and clock, its occupants `desktop voice router`."""

    def setUp(self) -> None:
        root = temp_folder(self)
        path = Path(root) / "occupants"
        path.write_text("desktop voice router\n")
        self.occupants = occupants_mod.Occupants(path, Path(root) / "log", claimants=lambda: [TESTER])
        self.occupants.read()
        self.now = 0.0
        self.claim: str | None = None
        self.held: list[int] = []
        self.waiting: list[int] = []
        self.declared: dict[int, str] = {}
        self.turns = hold_queue.Turns(self.occupants, Path(root) / ".gpu.lock", lambda: self.claim,
                                holders=lambda lock, mine: self.held, clock=lambda: self.now,
                                waiters=lambda lock, mine: self.waiting,
                                declared=lambda pid: self.declared.get(pid))
