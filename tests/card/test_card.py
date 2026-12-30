"""The arbiter itself: the lent hold, its pieces, a local hold and a stop."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

from fixtures import HERE, StandInOwner, card, temp_folder, until

import hold_api  # noqa: E402
import hold_queue  # noqa: E402
import occupants as occupants_mod  # noqa: E402
import units  # noqa: E402


class LentTurnTest(unittest.IsolatedAsyncioTestCase):
    """The lent hold's turn following its engine's use (docs/node-arbiter.md, 「Lending」): in use from its grant,
    its owner's next graph or a use waiting at its door, resting from the head's QUIET and never on time, giving
    way to an occupant above it always and to one of its rank only while it rests, and taken back by the
    request waiting at its door."""

    async def asyncSetUp(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_POLL_S", 0.02))
        root = temp_folder(self)
        path = root / "occupants"
        path.write_text("voice model=coder\n")
        occupants = occupants_mod.Occupants(path, root / "log", claimants=lambda: [])
        occupants.read()
        self.now = 100.0
        self.held: list[int] = []
        self.turns = hold_queue.Turns(occupants, root / ".gpu.lock", lambda: None, holders=lambda lock, mine: self.held,
                                clock=lambda: self.now)

    def lent_turn(self) -> str:
        answered = self.turns.ask("model", local=True, gives_way_s=card.LEND_GIVES_WAY_S)
        self.held = [99]
        return answered["id"]

    def answer_of(self, ticket: str) -> dict:
        return self.turns.again(ticket)

    async def test_a_turn_in_use_gives_way_to_its_rank_only_once_it_rests_and_to_one_above_always(self) -> None:
        model = self.lent_turn()
        self.turns.ask("coder")
        said = self.answer_of(model)
        self.assertEqual((said["inUse"], said["giveWay"]), (True, False))
        self.turns.follow_use(model, False)
        said = self.answer_of(model)
        self.assertEqual((said["inUse"], said["giveWay"], said["giveWayFor"]), (False, True, "coder"))
        self.turns.follow_use(model, True)
        self.assertFalse(self.answer_of(model)["giveWay"])
        self.turns.ask("voice")
        self.assertEqual(self.answer_of(model)["giveWayFor"], "voice")

    async def test_a_turn_taken_back_stands_by_the_request_waiting_at_its_door(self) -> None:
        self.held = [99]
        self.turns.ask("coder")
        self.now += 2
        self.turns.ask("model", local=True, gives_way_s=card.LEND_GIVES_WAY_S, waited_s=5)
        self.assertEqual([one["serviceName"] for one in self.turns.state()["queue"]], ["model", "coder"])

    async def lent_broker(self) -> tuple[card.Card, StandInOwner]:
        """A broker whose standing hold holds the lent turn, its owner read once, coder asking behind it."""
        root = temp_folder(self)
        broker = card.Card("k", "127.0.0.1", root / ".gpu.lock", [], root)
        owner = StandInOwner([(1, "weights", 1 << 30)])
        broker.units = units.Units("model", owner, None)
        broker.turns = self.turns
        broker.ticket = self.lent_turn()
        self.turns.ask("coder")
        await broker.units.refresh()
        return broker, owner

    async def test_the_holds_turn_follows_its_owners_graphs_its_door_and_quiet(self) -> None:
        broker, owner = await self.lent_broker()
        broker.follow_use()
        self.assertTrue(self.answer_of(broker.ticket)["inUse"])
        await broker.quiet()
        self.assertFalse(self.answer_of(broker.ticket)["inUse"])
        owner.graphs = 2
        await broker.units.refresh()
        broker.follow_use()
        self.assertTrue(self.answer_of(broker.ticket)["inUse"])
        await broker.quiet()
        owner.waiting = True
        await broker.units.refresh()
        broker.follow_use()
        self.assertTrue(self.answer_of(broker.ticket)["inUse"])

    async def test_an_owner_that_computes_nothing_keeps_its_turn_in_use_however_long_until_quiet(self) -> None:
        broker, owner = await self.lent_broker()
        for _ in range(60):
            self.now += 60
            broker.follow_use()
        said = self.answer_of(broker.ticket)
        self.assertEqual((said["inUse"], said["giveWay"]), (True, False))
        await broker.quiet()
        said = self.answer_of(broker.ticket)
        self.assertEqual((said["inUse"], said.get("resting", False)), (False, True))

    async def test_quiet_rests_the_turn_at_once_a_graph_computed_before_it_counting_as_before(self) -> None:
        broker, owner = await self.lent_broker()
        broker.follow_use()
        # The answer's last graph, computed before QUIET and not yet read, is read by QUIET itself.
        owner.graphs = 2
        await broker.quiet()
        said = self.answer_of(broker.ticket)
        self.assertEqual((said["inUse"], said.get("resting", False)), (False, True))
        broker.follow_use()
        self.assertFalse(self.answer_of(broker.ticket)["inUse"])

    async def test_a_use_waiting_at_the_door_keeps_the_turn_in_use_whatever_quiet_says(self) -> None:
        broker, owner = await self.lent_broker()
        owner.waiting = True
        await broker.quiet()
        self.assertTrue(self.answer_of(broker.ticket)["inUse"])
        owner.waiting = False
        await broker.quiet()
        self.assertFalse(self.answer_of(broker.ticket)["inUse"])
        owner.waiting = True
        await broker.units.refresh()
        broker.follow_use()
        self.assertTrue(self.answer_of(broker.ticket)["inUse"])

    async def test_a_lent_turn_in_use_is_told_pass_once_while_one_of_its_rank_waits_and_never_given_way_on_time(self) -> None:
        broker, owner = await self.lent_broker()
        told: list[bytes] = []

        class Hold:
            write = staticmethod(told.append)

        broker.holder = Hold()  # type: ignore[assignment]
        broker.follow_use()
        self.assertEqual(told, [b"PASS coder\n"])
        # An hour of use later it is told nothing more and kept in the middle of its use: the head lets the
        # request in hand end and says QUIET.
        for second in range(1, 3601, 60):
            self.now = 100.0 + second
            owner.graphs += 1
            await broker.units.refresh()
            broker.follow_use()
        self.assertEqual(told, [b"PASS coder\n"])
        said = self.answer_of(broker.ticket)
        self.assertEqual((said["inUse"], said["giveWay"]), (True, False))
        await broker.quiet()
        self.assertEqual(self.answer_of(broker.ticket)["giveWayFor"], "coder")

    async def out_broker(self) -> tuple[card.Card, list[bytes], str]:
        """A broker whose standing hold's units went out for coder, which now holds the turn, and the
        lines said on the hold; coder's turn's ticket."""
        root = temp_folder(self)
        with (root / "units.store").open("wb") as made:
            made.truncate(1 << 36)
        broker = card.Card("k", "127.0.0.1", root / ".gpu.lock", [], root)
        broker.units = units.Units("model", StandInOwner([(1, "weights", 1 << 30)]), units.Store(root / "units.store"))
        broker.turns = self.turns
        broker.lent_to = "model"
        broker.held = True
        told: list[bytes] = []

        class Hold:
            write = staticmethod(told.append)

        broker.holder = Hold()  # type: ignore[assignment]
        broker.ticket = self.lent_turn()
        await broker.units.refresh()
        coder = self.turns.ask("coder")["id"]
        await broker.evict(None, "coder asked")
        self.held = []
        self.assertTrue(self.turns.again(coder)["turn"])
        self.held = [99]
        told.clear()
        self.addCleanup(lambda: broker.hold_lock is not None and os.close(broker.hold_lock))
        return broker, told, coder

    async def until(self, met: Callable[[], bool]) -> None:
        for _ in range(100):
            if met():
                return
            await asyncio.sleep(0.05)
        self.fail("not met within five seconds")

    def model_tickets(self) -> list[dict]:
        return [one for one in self.turns.state()["queue"] if one["serviceName"] == "model"]

    async def test_a_wants_ticket_names_the_first_unit_out_so_the_master_places_room_for_it(self) -> None:
        broker, _told, _coder = await self.out_broker()
        broker.want(5.0)
        await self.until(lambda: bool(self.model_tickets()))
        ticket = self.model_tickets()[0]
        self.assertEqual(ticket["need"], {"unitName": "model/weights", "vramMiB": 1024})

    async def test_want_puts_a_hold_whose_units_are_out_in_the_queue_by_its_seconds_and_loads_them_on_its_turn(self) -> None:
        broker, told, coder = await self.out_broker()
        self.turns.ask("coder")
        broker.want(5.0)
        await self.until(lambda: bool(told))
        # It stands by its request's seconds, before the ticket coder asked just now.
        self.assertEqual(told[0].split()[:2], [b"QUEUED", b"2"])
        self.assertGreaterEqual(self.model_tickets()[0]["waitedMs"], 5000)
        self.held = []
        self.turns.done(coder)
        await self.until(lambda: told[-1] == b"RESTORED\n")
        self.assertFalse(broker.units.out())
        self.assertIsNotNone(broker.hold_lock)
        self.assertTrue(self.model_tickets()[0]["turn"])
        self.assertIsNone(broker.wanted_at)

    async def test_unwant_takes_the_ticket_back_before_the_units_come_back(self) -> None:
        broker, told, _ = await self.out_broker()
        broker.want(5.0)
        await self.until(lambda: bool(self.model_tickets()))
        broker.unwant()
        await self.until(lambda: not self.model_tickets())
        self.assertTrue(broker.units.out())
        self.assertIsNone(broker.hold_lock)
        self.assertNotIn(b"RESTORED\n", told)

    async def test_want_with_every_unit_on_the_card_changes_nothing(self) -> None:
        broker, _ = await self.lent_broker()
        broker.held = True
        broker.want(5.0)
        self.assertEqual((broker.wanting, broker.wanted_at), (None, None))

    async def test_a_want_during_a_claim_waits_for_its_end_and_the_return_after_it_stands_by_its_seconds(self) -> None:
        broker, told, coder = await self.out_broker()
        broker.claims["tester"] = time.monotonic()
        broker.want(5.0)
        # Nothing of the claim moves: no restore started, no ticket asked.
        self.assertIsNone(broker.wanting)
        self.assertEqual(self.model_tickets(), [])
        broker.claim_ended("tester")
        await self.until(lambda: bool(self.model_tickets()))
        self.assertGreaterEqual(self.model_tickets()[0]["waitedMs"], 5000)
        returning = broker.wanting
        self.assertIsNotNone(returning)
        # A WANT while the units wait to come back after the claim leaves that return as it stands.
        broker.want(8.0)
        self.assertIs(broker.wanting, returning)
        self.assertEqual(len(self.model_tickets()), 1)
        self.held = []
        self.turns.done(coder)
        await self.until(lambda: returning.done())
        self.assertFalse(broker.units.out())
        self.assertEqual(told[-1], b"RESTORED\n")

    async def test_a_restore_asked_while_the_turn_is_not_the_holds_waits_its_turn_in_line(self) -> None:
        broker, told, coder = await self.out_broker()
        with self.assertRaises(units.NoRoom):
            await broker.restore(None)
        await self.until(lambda: bool(self.model_tickets()))
        self.assertFalse(self.model_tickets()[0]["turn"])
        # Asked again while it waits, it keeps the one place it has.
        with self.assertRaises(units.NoRoom):
            await broker.restore(None)
        self.assertEqual(len(self.model_tickets()), 1)
        self.held = []
        self.turns.done(coder)
        await self.until(lambda: bool(told) and told[-1] == b"RESTORED\n")
        self.assertFalse(broker.units.out())
        self.assertIsNotNone(broker.hold_lock)

    async def test_the_units_state_names_the_graphs_the_owner_has_computed(self) -> None:
        broker, owner = await self.lent_broker()
        api = hold_api.UnitsApi(broker, self.turns, None, broker.pieces / "rules.json", "v")
        await broker.units.refresh()
        self.assertEqual(api.state()["stage"], {"waiting": False, "waitingMs": 0, "graphs": owner.graphs,
                                                "waits": 0, "waitedMs": 0})
        owner.graphs += 2
        await broker.units.refresh()
        self.assertEqual(api.state()["stage"]["graphs"], owner.graphs)


class LendingTest(unittest.TestCase):
    def test_a_node_without_lend_settings_lends_nothing(self) -> None:
        self.assertIsNone(card.lending({"CARD_LOCK": "/h/.gpu.lock"}))

    def test_lend_settings_must_be_whole(self) -> None:
        self.assertEqual(card.lending({"LLM_KEY": "k", "CARD_ADDRESS": "192.0.2.10"}),
                         "lending needs CARD_LEND_SERVICE CARD_RPC_SERVER CARD_RPC_CACHE CARD_SLOT_DIR")

    def test_whole_lend_settings_lend_the_card(self) -> None:
        lent = card.lending({"LLM_KEY": "k", "CARD_ADDRESS": "192.0.2.10", "CARD_LEND_SERVICE": "svc", "CARD_RPC_SERVER": "/b/rpc",
                             "CARD_RPC_CACHE": "/c", "CARD_SLOT_DIR": "/s", "CARD_PACKED": "1"})
        self.assertIsInstance(lent, card.Lending)
        assert isinstance(lent, card.Lending)
        self.assertEqual((lent.address, lent.service, lent.rpc_server, lent.pieces, lent.packed), ("192.0.2.10", "svc", "/b/rpc", Path("/s"), True))
        self.assertEqual(card.rpc_argv(lent.rpc_server, lent.address), ["/b/rpc", "-H", "192.0.2.10", "-p", "50052", "-c"])

    def test_the_rules_follow_the_settings(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            lock = Path(root) / ".gpu.lock"
            broker = card.Card("", "", lock, [], Path(root))
            rules = Path(root) / "rules.json"
            rules.write_text('{"occupants": [{"name": "tester", "claims": true, "first": true, "ramFree": 0, "seenBy": {"tickets": true, "cgroup": "tester-agent.service"}}]}')
            (Path(root) / "occupants").write_text("desktop *\n")
            env = {"CARD_DESKTOP": "1", "CARD_OCCUPANTS": str(Path(root) / "occupants"), "CARD_STORE": f"{root}/units.store", "CARD_RULES": str(rules)}
            self.assertIn("desktop", [name for name, _ in card.rules(broker, None, lock, env)])
            self.assertTrue(broker.claim_counts("tester"))
            del env["CARD_DESKTOP"]
            self.assertNotIn("desktop", [name for name, _ in card.rules(broker, None, lock, env)])


class PiecesTest(unittest.IsolatedAsyncioTestCase):
    """The saved slot pieces the head reads over the lending protocol (docs/api.md, 「The lending protocol」):
    one slot file's pieces sent with `FETCH`, and the room on their filesystem said with `SPACE`."""

    async def asyncSetUp(self) -> None:
        root = temp_folder(self)
        self.pieces = root / "pieces"
        self.pieces.mkdir()
        (self.pieces / "slot-a.0").write_bytes(b"first piece")
        (self.pieces / "slot-a.1").write_bytes(b"second")
        (self.pieces / "slot-b.0").write_bytes(b"another slot")
        broker = card.Card("k", "127.0.0.1", None, [], self.pieces)
        server = await asyncio.start_server(broker.serve, "127.0.0.1", 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        self.port = server.sockets[0].getsockname()[1]

    async def ask(self, line: str) -> asyncio.StreamReader:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        self.addCleanup(writer.close)
        writer.write(f"{line}\n".encode())
        await writer.drain()
        return reader

    async def test_fetch_sends_each_piece_of_one_slot_file_with_its_size_then_end(self) -> None:
        reader = await self.ask("FETCH k slot-a")
        sent: list[tuple[str, bytes]] = []
        while (line := (await asyncio.wait_for(reader.readline(), 5)).decode().strip()) != "END":
            word, name, size = line.split(" ")
            self.assertEqual(word, "PIECE")
            sent.append((name, await reader.readexactly(int(size))))
        self.assertEqual(sent, [("slot-a.0", b"first piece"), ("slot-a.1", b"second")])
        # a name that is not a plain file name sends nothing but its end
        self.assertEqual(await asyncio.wait_for((await self.ask("FETCH k ../slot-a")).readline(), 5), b"END\n")

    async def test_space_says_the_room_on_the_pieces_filesystem_and_what_one_slot_file_takes(self) -> None:
        said = (await asyncio.wait_for((await self.ask("SPACE k slot-a")).readline(), 5)).decode().split()
        usage = shutil.disk_usage(self.pieces)
        self.assertEqual((said[0], int(said[2]), int(said[3])), ("SPACE", usage.total, len(b"first piece") + len(b"second")))
        self.assertGreater(int(said[1]), 0)
        self.assertEqual((await asyncio.wait_for((await self.ask("SPACE k .hidden")).readline(), 5)).split()[3], b"0")
        self.assertEqual(await asyncio.wait_for((await self.ask("SPACE wrong slot-a")).readline(), 5), b"REFUSED\n")


class LocalHoldUserTest(unittest.IsolatedAsyncioTestCase):
    """A local hold naming the process group that uses the card, standing until its head lets go whatever it
    is told, and a hold asked meanwhile waiting for it: an arbiter on a loopback port of its own, with no lock
    and no rpc-server, held locally the way a process on its own node holds it."""

    KEY = "card-key-7a2f90"

    async def asyncSetUp(self) -> None:
        pieces = temp_folder(self)
        self.card = card.Card(self.KEY, "127.0.0.1", None, [], pieces)
        self.server = await asyncio.start_server(self.card.serve, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        # A process in a group of its own, standing in for whatever puts work on the card.
        self.user = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        self.addCleanup(self._end_user)

    async def asyncTearDown(self) -> None:
        self.server.close()
        await self.server.wait_closed()

    def _end_user(self) -> None:
        if self.user.poll() is None:
            self.user.kill()
        self.user.wait()

    async def hold(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(f"HOLD {self.KEY} local\n".encode())
        await writer.drain()
        self.assertEqual(await reader.readline(), b"READY\n")
        return reader, writer

    async def name(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, group: str) -> bytes:
        writer.write(f"USES {group}\n".encode())
        await writer.drain()
        return await asyncio.wait_for(reader.readline(), 5)

    async def until_let_go(self) -> None:
        for _ in range(100):
            if not self.card.held:
                return
            await asyncio.sleep(0.05)
        self.fail("the hold was not let go within five seconds")

    async def test_a_hold_told_to_yield_stands_until_its_head_lets_go_and_ends_nothing(self) -> None:
        reader, writer = await self.hold()
        self.assertEqual(await self.name(reader, writer, str(self.user.pid)), f"USING {self.user.pid}\n".encode())
        self.card.claim_started("tester", "a task started (process 4242)")
        self.assertEqual(await asyncio.wait_for(reader.readline(), 5), b"YIELD tester\n")
        await asyncio.sleep(0.15)
        self.assertTrue(self.card.held)
        self.assertIsNone(self.user.poll())
        writer.close()
        await self.until_let_go()
        self.assertIsNone(self.user.poll())
        self.card.claim_ended("tester")

    async def test_a_hold_asked_while_another_stands_waits_for_it_and_one_whose_head_leaves_takes_nothing(self) -> None:
        _first, first = await self.hold()
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(f"HOLD {self.KEY} local\n".encode())
        await writer.drain()
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(reader.readline(), 0.15)
        leaving_reader, leaving = await asyncio.open_connection("127.0.0.1", self.port)
        leaving.write(f"HOLD {self.KEY} local\n".encode())
        await leaving.drain()
        await asyncio.sleep(0.1)
        leaving.close()
        first.close()
        self.assertEqual(await asyncio.wait_for(reader.readline(), 5), b"READY\n")
        self.assertEqual(await asyncio.wait_for(leaving_reader.read(), 5), b"")
        writer.close()
        await self.until_let_go()

    async def test_a_hold_asked_while_a_claim_stands_waits_for_its_end(self) -> None:
        self.card.claim_started("tester", "a task started (process 4242)")
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(f"HOLD {self.KEY} local\n".encode())
        await writer.drain()
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(reader.readline(), 0.15)
        self.card.claim_ended("tester")
        self.assertEqual(await asyncio.wait_for(reader.readline(), 5), b"READY\n")
        writer.close()
        await self.until_let_go()

    async def test_the_arbiters_own_group_and_what_is_no_group_are_refused(self) -> None:
        reader, writer = await self.hold()
        self.assertEqual(await self.name(reader, writer, str(os.getpgid(0))), b"REFUSED the arbiter's own process group\n")
        for group in ("abc", "1", "0", "-5"):
            self.assertEqual(await self.name(reader, writer, group), b"REFUSED not a process group\n")
        self.assertIsNone(self.card.uses)
        writer.close()

    async def test_quiet_is_answered_with_the_key_and_refused_without_it_like_every_verb(self) -> None:
        async def asked(line: str) -> bytes:
            reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
            writer.write(f"{line}\n".encode())
            await writer.drain()
            said = await asyncio.wait_for(reader.read(), 5)
            writer.close()
            return said

        heard: list[float | None] = []

        async def quiet(now: float | None = None) -> None:
            heard.append(now)

        self.card.quiet = quiet
        self.assertEqual(await asked(f"QUIET {self.KEY}"), b"QUIETED\n")
        self.assertEqual(heard, [None])
        for line in ("QUIET", "QUIET wrong-key", f"QUIET {self.KEY}x", f"quiet {self.KEY}"):
            self.assertEqual(await asked(line), b"REFUSED\n")
        self.assertEqual(heard, [None])


class StopTest(unittest.TestCase):
    """The arbiter started as a process and stopped with SIGTERM and started again (docs/api.md, 「A stop」):
    a call held open is answered as its ticket stands, the arbiter ends with `0`, and the next arbiter on
    the same port answers."""

    def free_port(self) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            return probe.getsockname()[1]

    def start(self, folder: Path, port: int) -> subprocess.Popen:
        """The arbiter on `port`, its settings and its files all under `folder`, and nothing lent."""
        (folder / "occupants").write_text("tester *\n")
        (folder / "rules.json").write_text("{}")
        (folder / "lock").touch()
        env = {
            **os.environ,
            "HOME": str(folder),
            "CARD_LOCK": str(folder / "lock"),
            "CARD_OCCUPANTS": str(folder / "occupants"),
            "CARD_RULES": str(folder / "rules.json"),
            "CARD_STORE": str(folder / "units.store"),
            "CARD_OWNERS": str(folder / "owners"),
            "CARD_TURN_PORT": str(port),
            "CARD_DRAIN_MS": "5000",
            # Nothing is lent, whatever the test machine's own settings say.
            "LLM_KEY": "",
            "CARD_ADDRESS": "",
        }
        process = subprocess.Popen([sys.executable, str(HERE / "card.py")], env=env,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        self.addCleanup(process.stderr.close)
        self.addCleanup(lambda: process.poll() is None and process.kill())
        return process

    def ready(self, port: int, process: subprocess.Popen) -> None:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if process.poll() is not None:
                self.fail(f"the arbiter ended before it was ready: {process.stderr.read()}")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as answer:
                    if json.loads(answer.read())["ready"]:
                        return
            except OSError:
                pass
            time.sleep(0.05)
        self.fail("the arbiter never answered ready")

    def until(self, read: Callable[[], object], said: str) -> None:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if read():
                return
            time.sleep(0.02)
        self.fail(said)

    def test_a_call_held_open_is_answered_on_sigterm_and_the_next_arbiter_answers(self) -> None:
        root = temp_folder(self)
        port = self.free_port()
        process = self.start(root, port)
        self.ready(port, process)
        # The card's lock held here, so the ticket waits and its answer is held open.
        held_lock = os.open(root / "lock", os.O_RDWR)
        self.addCleanup(os.close, held_lock)
        fcntl.flock(held_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

        def queue() -> list:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/card", timeout=5) as answer:
                return json.loads(answer.read())["queue"]

        answered: list[tuple[int, dict]] = []

        def ask() -> None:
            body = json.dumps({"serviceName": "tester", "waitMs": 20000}).encode()
            asked = urllib.request.Request(f"http://127.0.0.1:{port}/tickets", data=body, method="POST",
                                           headers={"content-type": "application/json"})
            try:
                with urllib.request.urlopen(asked, timeout=20) as answer:
                    answered.append((answer.status, json.loads(answer.read())))
            except urllib.error.HTTPError as refused:
                answered.append((refused.code, json.loads(refused.read())))
            except OSError:
                answered.append((0, {}))

        asking = threading.Thread(target=ask)
        asking.start()
        self.until(queue, "the ticket never stood in the queue")
        process.send_signal(signal.SIGTERM)
        self.assertEqual(process.wait(timeout=30), 0)
        asking.join(5.0)
        self.assertFalse(asking.is_alive(), "the call in hand was not answered before the arbiter ended")
        self.assertEqual(len(answered), 1)
        status, ticket = answered[0]
        self.assertEqual((status, ticket.get("turn")), (202, False))
        self.assertEqual(ticket.get("serviceName"), "tester")

        # The next arbiter on the same port answers: the listener went with the first, and the port is free.
        again = self.start(root, port)
        self.ready(port, again)
        self.assertEqual(queue(), [])
        again.send_signal(signal.SIGTERM)
        self.assertEqual(again.wait(timeout=30), 0)


class GoneAskerTest(unittest.TestCase):
    """The arbiter started as a process, and an asker killed between two asks (docs/node-arbiter.md, 「The hold」)."""

    free_port = StopTest.free_port
    start = StopTest.start
    ready = StopTest.ready

    def test_the_turn_of_an_asker_killed_between_asks_ends_with_nobody_asking(self) -> None:
        root = temp_folder(self)
        port = self.free_port()
        arbiter = self.start(root, port)
        self.ready(port, arbiter)
        said: list[str] = []
        reading = threading.Thread(target=lambda: said.extend(arbiter.stderr), daemon=True)
        reading.start()
        self.addCleanup(reading.join, 5)
        self.addCleanup(lambda: arbiter.poll() is None and (arbiter.kill(), arbiter.wait()))
        asker = subprocess.Popen(
            [sys.executable, "-c", "import sys, time, turn\n"
             "assert turn.TurnClient('tester', port=int(sys.argv[1])).ask(rest=True).turn\n"
             "print('turn', flush=True)\n"
             "time.sleep(60)\n", str(port)],
            env={**os.environ, "PYTHONPATH": str(HERE)}, stdout=subprocess.PIPE, text=True)
        self.addCleanup(asker.stdout.close)
        self.addCleanup(asker.wait)
        self.addCleanup(asker.kill)
        self.assertEqual(asker.stdout.readline(), "turn\n")
        # Not reaped here: a process nobody has waited for yet is gone too.
        asker.kill()
        until(self, lambda: any(f"process {asker.pid} is gone" in line for line in said), "the ticket was never ended")
        body = json.dumps({"serviceName": "tester"}).encode()
        asked = urllib.request.Request(f"http://127.0.0.1:{port}/tickets", data=body, method="POST",
                                       headers={"content-type": "application/json"})
        with urllib.request.urlopen(asked, timeout=5) as answer:
            self.assertEqual(answer.status, 201)


class StopCardTest(unittest.IsolatedAsyncioTestCase):
    """A stop empties the card: the hold in hand ends, its rpc-server stopped and waited for, and the
    head's connection closed (docs/api.md, 「A stop」; docs/node-arbiter.md, 「Lending」)."""

    KEY = "card-key-3c81de"
    RPC = (
        "import signal, socket, sys\n"
        "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\n"
        "held = socket.socket()\n"
        "held.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n"
        "held.bind(('127.0.0.1', int(sys.argv[1])))\n"
        "held.listen()\n"
        "while True:\n"
        "    connection, _ = held.accept()\n"
        "    connection.close()\n"
    )

    async def test_a_stop_ends_the_hold_and_stops_its_rpc_server(self) -> None:
        root = temp_folder(self)
        pieces = root / "pieces"
        pieces.mkdir()
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            rpc_port = probe.getsockname()[1]
        broker = card.Card(self.KEY, "127.0.0.1", None, [sys.executable, "-c", self.RPC, str(rpc_port)],
                           pieces, rpc_port=rpc_port)
        stop = hold_api.Stop(deadline_s=5.0)
        stop.lend_server = await asyncio.start_server(stop.holds(broker.serve), "127.0.0.1", 0)
        self.addCleanup(lambda: stop.lend_server and stop.lend_server.close())
        port = stop.lend_server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        self.addCleanup(writer.close)
        writer.write(f"HOLD {self.KEY}\n".encode())
        await writer.drain()
        self.assertEqual(await asyncio.wait_for(reader.readline(), 10), b"READY\n")
        server = broker.server
        self.assertIsNotNone(server)
        self.assertTrue(broker.held)
        await stop.drain()
        self.assertFalse(broker.held)
        self.assertIsNone(broker.server)
        self.assertEqual(server.returncode, 0, "the stop did not wait for the rpc-server to end")
        self.assertEqual(await asyncio.wait_for(reader.read(), 5), b"")


if __name__ == "__main__":
    unittest.main()
