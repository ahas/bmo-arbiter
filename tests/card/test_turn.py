"""`turn.py`, as a client of the hold queue and run as a command."""

from __future__ import annotations

import fcntl
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from unittest.mock import patch

from fixtures import HERE, Clock, TurnsFixture, oldest_python, serve, temp_folder, unanswering_port, until

import hold_api  # noqa: E402
import hold_queue  # noqa: E402
import turn  # noqa: E402


def end_turn(process: subprocess.Popen) -> None:
    """A `turn.py` still running ended with its command, which would otherwise live on holding the suite's
    output open."""
    if process.poll() is not None:
        return
    commands = Path(f"/proc/{process.pid}/task/{process.pid}/children").read_text().split()
    process.kill()
    process.wait()
    for command in commands:
        try:
            os.kill(int(command), signal.SIGKILL)
        except ProcessLookupError:
            pass


class TurnClientTest(TurnsFixture, unittest.TestCase):
    """`turn.py`'s client against the queue's own API, and against a node whose arbiter does not answer it."""

    def test_a_client_rests_its_turn_and_hears_it_is_to_give_way_on_one_held_ask(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        server = serve(self, hold_api.turns_handler(self.turns))
        holder = turn.TurnClient("voice", port=server.server_address[1])
        self.assertTrue(holder.ask().turn)
        self.held = [99]
        rests = holder.rest()
        self.assertEqual((rests.turn, rests.resting, rests.give_way_for), (True, True, None))
        heard: list = []
        watching = threading.Thread(target=lambda: heard.append(holder.watch(holder.ticket, 10)))
        asked_at = time.monotonic()
        watching.start()
        until(self, lambda: server.in_hand == 1, "the watch never reached the listener")
        time.sleep(0.05)
        self.assertEqual(heard, [])
        self.turns.ask("router")
        watching.join(10)
        self.assertLess(time.monotonic() - asked_at, 5)
        self.assertEqual((heard[0].resting, heard[0].give_way_for), (True, "router"))
        back = turn.TurnClient("voice", port=server.server_address[1])
        self.assertFalse(back.ask(rest=True).turn)
        self.assertTrue(self.turns.tickets[back.ticket].rest)

    def test_a_giving_turn_hears_it_is_to_let_go_and_lets_the_lock_and_the_ticket_go(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        server = serve(self, hold_api.turns_handler(self.turns))
        lock = temp_folder(self) / ".gpu.lock"
        client = turn.TurnClient("router", port=server.server_address[1], gives_way_s=7.0)
        giving = turn.GivingTurn(client, lock)
        giving.take()
        self.assertEqual(self.turns.tickets[client.ticket].gives_way_s, 7.0)
        self.held = [99]
        giving.check(wait_s=0)
        self.assertIsNone(giving.asked_for())
        # An ask held open for ten seconds comes back the moment an occupant above asks for the card.
        heard = threading.Thread(target=giving.check, kwargs={"wait_s": 10})
        asked_at = time.monotonic()
        heard.start()
        self.turns.ask("voice")
        heard.join(10)
        self.assertLess(time.monotonic() - asked_at, 5)
        self.assertEqual(giving.asked_for(), "voice")
        ticket = client.ticket
        giving.let_go()
        self.assertNotIn(ticket, self.turns.tickets)
        self.assertIsNotNone(turn.try_lock(lock))

    def test_a_client_is_handed_the_card_when_it_is_given_back_and_asks_whether_it_keeps_it(self) -> None:
        self.enterContext(patch.object(turn, "AGAIN_S", 0.02))
        server = serve(self, hold_api.turns_handler(self.turns))
        port = server.server_address[1]
        holder = turn.TurnClient("voice", port=port)
        self.assertTrue(holder.ask().turn)
        self.held = [99]
        self.assertTrue(holder.keep(0.0))
        waiter = turn.TurnClient("router", port=port)
        lock = temp_folder(self) / ".gpu.lock"
        took: list[float] = []

        def waits() -> None:
            fd = turn.hold(waiter, lock)
            took.append(time.monotonic())
            os.close(fd)

        waiting = threading.Thread(target=waits)
        waiting.start()
        until(self, lambda: server.in_hand == 1, "the waiter never reached the listener")
        time.sleep(0.05)
        self.assertEqual(took, [])
        # voice stands above router here, so the holder keeps the card until it has nothing left.
        self.assertTrue(holder.keep(0.0))
        self.held = []
        let_go = time.monotonic()
        holder.give_back()
        waiting.join(5.0)
        self.assertTrue(took and took[0] - let_go < 0.5)

    def test_a_live_arbiter_that_answers_a_fault_keeps_the_waiter_in_the_queue(self) -> None:
        self.enterContext(patch.object(turn, "AGAIN_S", 0.02))
        """The stall on the node, reproduced: an arbiter that answers, but not with a ticket, is not a node
        with no arbiter. The waiter asks again and never takes the lock outside the queue while another
        occupant holds it, however long that takes; once a ticket is answered it is granted through the
        queue as any other."""

        turns = self.turns

        class Stub(BaseHTTPRequestHandler):
            faulting = True
            faults = 0

            def fault(self) -> None:
                type(self).faults += 1
                self.send_json(503, {"code": "failed", "error": "the arbiter cannot answer now"})

            def send_json(self, status: int, body: dict) -> None:
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def ticket_id(self) -> int | None:
                try:
                    return int(self.path.split("?")[0].strip("/").split("/")[1])
                except (IndexError, ValueError):
                    return None

            def do_POST(self) -> None:  # noqa: N802
                asked = json.loads(self.rfile.read(int(self.headers.get("content-length") or 0)) or b"{}")
                if type(self).faulting:
                    return self.fault()
                answered = turns.ask(asked["serviceName"])
                self.send_json(201 if answered["turn"] else 202, answered)

            def do_GET(self) -> None:  # noqa: N802
                if type(self).faulting:
                    return self.fault()
                answered = turns.again(self.ticket_id())
                if answered is None:
                    return self.send_json(404, {"code": "not-found", "error": "no ticket is held"})
                self.send_json(200, answered)

            def do_DELETE(self) -> None:  # noqa: N802
                turns.done(self.ticket_id())
                self.send_response(204)
                self.send_header("content-length", "0")
                self.end_headers()

            def log_message(self, *args: object) -> None:
                pass

        server = serve(self, Stub)
        port = server.server_address[1]

        self.occupants.path.write_text("desktop voice router *\n")
        self.occupants.read()
        lock = temp_folder(self) / ".gpu.lock"
        # Another occupant holds the card lock, and the queue sees it held.
        holding = os.open(lock, os.O_RDWR | os.O_CREAT, 0o666)
        fcntl.flock(holding, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.addCleanup(os.close, holding)
        voice = self.turns.ask("voice")
        self.assertTrue(voice["turn"])
        self.held = [99]

        took: list[int] = []

        def waits() -> None:
            took.append(turn.hold(turn.TurnClient("song", port=port), lock))

        def two_more_faults() -> None:
            seen = Stub.faults
            until(self, lambda: Stub.faults >= seen + 2, "the waiter stopped asking")

        waiting = threading.Thread(target=waits, daemon=True)
        waiting.start()
        two_more_faults()
        self.assertEqual(took, [])
        # The ask is answered with a fault, so no ticket of the waiter stands.
        self.assertNotIn("song", [one.service for one in self.turns.tickets.values()])

        # The holder lets the lock go, and the arbiter still answers only a fault: the waiter asks again
        # and does not take the lock outside its queue.
        fcntl.flock(holding, fcntl.LOCK_UN)
        two_more_faults()
        self.assertEqual(took, [])

        # The arbiter answers a ticket, and the card is free: the turn is granted through the queue.
        Stub.faulting = False
        self.held = []
        self.turns.done(voice["id"])
        waiting.join(5.0)
        self.assertTrue(took)
        song = [one for one in self.turns.state()["queue"] if one["serviceName"] == "song"]
        self.assertTrue(song and song[0]["turn"])
        os.close(took[0])

    def test_only_a_node_where_nothing_answers_gives_the_lock_as_it_comes(self) -> None:
        self.occupants.path.write_text("desktop voice router *\n")
        self.occupants.read()
        lock = temp_folder(self) / ".gpu.lock"
        # Nothing listens at the arbiter's address: the node keeps no queue.
        client = turn.TurnClient("song", port=unanswering_port(self))
        self.assertIsNone(client.ask())
        fd = turn.hold(client, lock)
        self.assertIsNotNone(fd)
        os.close(fd)

    def test_quiet_waits_for_the_card_to_stand_unasked_on_end(self) -> None:
        clock = Clock()
        states = iter([{"lockHeldBy": [9], "queue": []}, {"lockHeldBy": [], "queue": []},
                       {"lockHeldBy": [], "queue": [{"serviceName": "voice"}]}] + [{"lockHeldBy": [], "queue": []}] * 40)

        class Asked:
            def state(self) -> dict | None:
                return next(states)

        def sleep(seconds: float) -> None:
            clock.now += seconds

        turn.quiet(Asked(), 10.0, every_s=1.0, clock=clock, sleep=sleep)
        self.assertEqual(clock.now, 12.0)

        class Silent:
            def state(self) -> None:
                return None

        turn.quiet(Silent(), 10.0, clock=clock, sleep=sleep)
        self.assertEqual(clock.now, 12.0)

        # A holder resting on the card keeps the lock, and the card stands quiet all the same.
        resting = iter([{"busy": True, "lockHeldBy": [9], "queue": [{"serviceName": "router"}]}] * 2
                       + [{"busy": False, "lockHeldBy": [9], "queue": [{"serviceName": "router", "resting": True}]}] * 40)

        class Resting:
            def state(self) -> dict | None:
                return next(resting)

        clock.now = 0.0
        turn.quiet(Resting(), 10.0, every_s=1.0, clock=clock, sleep=sleep)
        self.assertEqual(clock.now, 11.0)


class BackgroundCommandTest(TurnsFixture, unittest.TestCase):
    """`turn.py --background` against the queue's own API: its command is ended for a request."""

    # The command ignores SIGTERM, or leaves a child behind that does; the one that ignores it says its pid.
    IGNORING = (
        "import os, signal, sys, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "open(sys.argv[1], 'w').write(str(os.getpid()))\n"
        "time.sleep(60)\n"
    )
    LEAVING = (
        "import os, signal, sys, time\n"
        "if os.fork():\n"
        "    time.sleep(60)\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "open(sys.argv[1], 'w').write(str(os.getpid()))\n"
        "time.sleep(60)\n"
    )

    def assert_let_go(self, lock: Path, pid: int) -> None:
        def gone() -> bool:
            try:
                return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0] == "Z"
            except FileNotFoundError:
                return True

        until(self, gone, "a process of the command is left")
        fd = turn.try_lock(lock)
        self.assertIsNotNone(fd, "the lock is still held")
        os.close(fd)

    def test_a_request_ends_a_command_that_does_not_end_itself_and_the_turn_is_let_go(self) -> None:
        self.enterContext(patch.object(turn, "LET_GO_S", 0.3))
        self.enterContext(patch.object(turn, "AGAIN_S", 0.02))
        server = serve(self, hold_api.turns_handler(self.turns))
        for command in (self.IGNORING, self.LEAVING):
            with self.subTest(command=command):
                folder = temp_folder(self)
                up, lock = folder / "up", folder / "lock"
                client = turn.TurnClient("voice", port=server.server_address[1], gives_way_s=10.0, background=True)
                asked: list = []

                def ask_once_up() -> None:
                    until(self, lambda: up.exists() and up.read_text(), "the command did not start", 20)
                    asked.append(self.turns.ask("router"))

                asking = threading.Thread(target=ask_once_up)
                asking.start()
                code = turn.run_giving_way([sys.executable, "-c", command, str(up)], turn.GivingTurn(client, lock))
                asking.join(10)
                self.assertEqual(code, turn.GAVE_WAY)
                self.assert_let_go(lock, int(up.read_text()))
                self.assertEqual([one.service for one in self.turns.tickets.values()], ["router"])
                self.turns.done(asked[0]["id"])

    def command_line(self, port: int, folder: Path, *extra: str) -> subprocess.Popen:
        """`turn.py` asking as the router around a command that writes `up`."""
        process = subprocess.Popen([oldest_python(self), str(HERE / "turn.py"), "--service", "router", "--lock",
                                    str(folder / "lock"), *extra, "--", sys.executable, "-c",
                                    "import sys; open(sys.argv[1], 'w').write('up')", str(folder / "up")],
                                   env={**os.environ, "CARD_TURN_PORT": str(port)}, stderr=subprocess.PIPE, text=True)
        self.addCleanup(end_turn, process)
        return process

    def test_the_command_line_exits_5_with_the_command_to_ask_with_where_its_turn_can_never_come(self) -> None:
        server = serve(self, hold_api.turns_handler(self.turns))
        self.turns.yields_by_process = lambda: frozenset({"voice"})
        self.held, self.declared = [99], {99: "voice"}
        for order, told in ((["coder", "voice", "router"], "--service coder"), (["voice", "router"], "another node")):
            with self.subTest(order=order):
                self.occupants.order = order
                folder = temp_folder(self)
                process = self.command_line(server.server_address[1], folder, "--background")
                said = process.communicate(timeout=20)[1]
                self.assertEqual(process.returncode, turn.BLOCKED, said)
                self.assertIn(told, said)
                self.assertNotIn("--background", said)
                self.assertFalse((folder / "up").exists(), "the command was started")
                self.assertEqual(self.turns.tickets, {})

    def test_a_command_not_in_the_background_holds_its_turn_until_it_ends(self) -> None:
        server = serve(self, hold_api.turns_handler(self.turns))
        self.held = [99]
        self.command_line(server.server_address[1], temp_folder(self))
        until(self, lambda: self.turns.tickets, "no ticket was asked", 20)
        self.assertEqual([one.until_exit for one in self.turns.tickets.values()], [True])

    def test_the_command_line_exits_4_once_a_request_wants_the_card(self) -> None:
        server = serve(self, hold_api.turns_handler(self.turns))
        folder = temp_folder(self)
        env = {**os.environ, "CARD_TURN_PORT": str(server.server_address[1])}
        process = subprocess.Popen([oldest_python(self), str(HERE / "turn.py"), "--service", "voice", "--lock",
                                    str(folder / "lock"), "--background", "--", sys.executable, "-c",
                                    "import sys, time; open(sys.argv[1], 'w').write('up'); time.sleep(60)",
                                    str(folder / "up")], env=env)
        self.addCleanup(end_turn, process)
        until(self, (folder / "up").exists, "the command did not start", 20)
        self.turns.ask("router")
        self.assertEqual(process.wait(timeout=20), turn.GAVE_WAY)


class TurnCommandTest(unittest.TestCase):
    """`turn.py` run as a command, against a node whose arbiter does not answer: a stop it is sent reaches the
    command once and is waited out, and an interrupt meant for the command is left to it."""

    # The command: says it stands, counts the SIGTERMs it hears, and ends with 7 a while after the first.
    COMMAND = (
        "import signal, sys, time\n"
        "heard = []\n"
        "signal.signal(signal.SIGTERM, lambda *_: heard.append(1))\n"
        "open(sys.argv[1], 'w').write('up')\n"
        "while not heard:\n"
        "    time.sleep(0.02)\n"
        "time.sleep(0.1)\n"
        "open(sys.argv[2], 'w').write(str(len(heard)))\n"
        "sys.exit(7)\n"
    )

    # A command that leaves SIGTERM to its default, so a stop ends it by the signal.
    UNCAUGHT = (
        "import sys, time\n"
        "open(sys.argv[1], 'w').write('up')\n"
        "while True:\n"
        "    time.sleep(0.02)\n"
    )

    # A command that ends with 5 on an interrupt.
    UNCAUGHT_INTERRUPT = (
        "import signal, sys, time\n"
        "signal.signal(signal.SIGINT, lambda *_: sys.exit(5))\n"
        "open(sys.argv[1], 'w').write('up')\n"
        "while True:\n"
        "    time.sleep(0.02)\n"
    )

    def run_turn(self, folder: Path, *extra: str, command: str = COMMAND) -> subprocess.Popen:
        env = {**os.environ, "CARD_TURN_PORT": str(unanswering_port(self))}
        process = subprocess.Popen([oldest_python(self), str(HERE / "turn.py"), "--service", "tester", "--lock",
                                    str(folder / "lock"), *extra, "--", sys.executable, "-c", command,
                                    str(folder / "up"), str(folder / "heard")], env=env)
        self.addCleanup(end_turn, process)
        deadline = time.monotonic() + 20
        while not (folder / "up").exists():
            self.assertLess(time.monotonic(), deadline, "the command did not start")
            time.sleep(0.02)
        return process

    def test_a_stop_reaches_the_command_once_and_is_waited_out(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            process = self.run_turn(folder)
            process.send_signal(signal.SIGTERM)
            self.assertEqual(process.wait(timeout=20), 7)
            self.assertEqual((folder / "heard").read_text(), "1")

    def test_a_command_a_stop_ends_by_its_signal_ends_turn_by_the_same_signal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            process = self.run_turn(folder, command=self.UNCAUGHT)
            process.send_signal(signal.SIGTERM)
            self.assertEqual(process.wait(timeout=20), -signal.SIGTERM)
            fd = os.open(folder / "lock", os.O_RDWR)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                os.close(fd)

    def test_the_card_is_lent_and_taken_back_while_the_command_runs(self) -> None:
        def state_is(path: Path, word: str) -> None:
            deadline = time.monotonic() + 20
            while not (path.exists() and path.read_text().strip() == word):
                self.assertLess(time.monotonic(), deadline, f"the state never read {word}")
                time.sleep(0.02)

        def lock_free(path: Path) -> bool:
            fd = os.open(path, os.O_RDWR)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(fd, fcntl.LOCK_UN)
                return True
            except BlockingIOError:
                return False
            finally:
                os.close(fd)

        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            state = folder / "run" / "tester.turn"
            process = self.run_turn(folder, "--state", str(state))
            state_is(state, "held")
            self.assertFalse(lock_free(folder / "lock"))
            process.send_signal(signal.SIGUSR1)
            state_is(state, "lent")
            self.assertTrue(lock_free(folder / "lock"))
            process.send_signal(signal.SIGUSR2)
            state_is(state, "held")
            self.assertFalse(lock_free(folder / "lock"))
            self.assertIsNone(process.poll())
            process.send_signal(signal.SIGTERM)
            self.assertEqual(process.wait(timeout=20), 7)
            self.assertFalse(state.exists())

    def test_a_stop_that_does_not_break_the_wait_still_reaches_the_command(self) -> None:
        # A signal another thread handles only sets its flag, as one that lands between Python's look for
        # signals and its wait does: nothing interrupts a wait with no bound.
        with tempfile.TemporaryDirectory() as tmp:
            up, heard = Path(tmp) / "up", Path(tmp) / "heard"

            def stop_once_up() -> None:
                until(self, up.exists, "the command did not start", 20)
                signal.pthread_kill(threading.get_ident(), signal.SIGTERM)

            # The command ends itself where the stop never reaches it, so a failure leaves nothing behind.
            command = "import signal\nsignal.alarm(10)\n" + self.COMMAND
            fd = os.open(Path(tmp) / "lock", os.O_RDWR | os.O_CREAT)
            self.addCleanup(os.close, fd)
            stopping = threading.Thread(target=stop_once_up)
            stopping.start()
            code = turn.run_passing_stop([sys.executable, "-c", command, str(up), str(heard)], fd)
            stopping.join(10)
            self.assertEqual(code, 7)

    def test_an_interrupt_is_passed_on_to_a_background_commands_group(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            process = self.run_turn(Path(tmp), "--background", command=self.UNCAUGHT_INTERRUPT)
            process.send_signal(signal.SIGINT)
            self.assertEqual(process.wait(timeout=20), 5)

    def test_turn_uses_nothing_newer_than_the_oldest_python(self) -> None:
        checked = subprocess.run([oldest_python(self), "-m", "mypy", "--python-version", "3.10", "--check-untyped-defs",
                                  "--cache-dir=/dev/null", str(HERE / "turn.py")], capture_output=True, text=True)
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)

    def test_an_interrupt_is_left_to_the_command(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            process = self.run_turn(folder)
            process.send_signal(signal.SIGINT)
            time.sleep(0.1)
            self.assertIsNone(process.poll())
            process.send_signal(signal.SIGTERM)
            self.assertEqual(process.wait(timeout=20), 7)


if __name__ == "__main__":
    unittest.main()
