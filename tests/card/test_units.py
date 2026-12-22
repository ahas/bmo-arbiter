"""The units on the card: where they go out to, the store's room and their owners."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import tempfile
import unittest
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace

from fixtures import StandInOwner, card, temp_folder

import hold_api  # noqa: E402
import hold_queue  # noqa: E402
import occupants as occupants_mod  # noqa: E402
import units  # noqa: E402


class CardProcessesTest(unittest.TestCase):
    """The processes on the card as the slave answers them, each with the service it is known as."""

    class Memory:
        def __init__(self, running: list[tuple[int, int]] | None) -> None:
            self.running = running

        def read(self) -> dict:
            return {"name": "GPU", "totalMiB": 12288, "usedMiB": 10000, "freeMiB": 2288,
                    "utilizationPercent": 72}

        def processes(self) -> list[tuple[int, int]] | None:
            return self.running

    def test_each_process_named_with_its_memory_and_the_service_it_is_known_as(self) -> None:
        shown = units.processes_shown([(41, 9100 * 2**20), (7, 120 * 2**20)], {41: "model"}.get, lambda pid: {41: "rpc-server", 7: "Xorg"}[pid])
        self.assertEqual(shown, [{"pid": 41, "name": "rpc-server", "serviceName": "model", "usedMiB": 9100},
                                 {"pid": 7, "name": "Xorg", "serviceName": None, "usedMiB": 120}])
        self.assertIsNone(units.processes_shown(None, {}.get))

    def test_the_rpc_server_and_a_local_holds_group_are_the_lend_services_and_nothing_else_is(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            lent = card.Card("", "", None, [], Path(root))
            gone, other = 2**22 + 11, 2**22 + 13
            self.assertIsNone(lent.service_of(gone))
            lent.lent_to = "model"
            lent.server = SimpleNamespace(pid=gone)  # type: ignore[assignment]
            self.assertEqual(lent.service_of(gone), "model")
            self.assertIsNone(lent.service_of(other))
            if "BMO_CARD_SERVICE" not in os.environ:
                lent.uses = os.getpgid(0)
                self.assertEqual(lent.service_of(os.getpid()), "model")
            api = hold_api.UnitsApi(lent, None, None, Path(root) / "rules.json", "v", memory=self.Memory([(gone, 2**30)]))
            self.assertEqual(api.card_shown()["processes"], [{"pid": gone, "name": str(gone), "serviceName": "model", "usedMiB": 1024}])
            self.assertIsNone(hold_api.UnitsApi(lent, None, None, Path(root) / "rules.json", "v", memory=self.Memory(None)).card_shown()["processes"])


class UnitsPlacingTest(unittest.IsolatedAsyncioTestCase):
    """Units unloaded where the rules put them, within the host memory they leave, and lowered for a claim."""

    GIB = 1 << 30

    async def asyncSetUp(self) -> None:
        root = temp_folder(self)
        path = Path(root) / "units.store"
        with path.open("wb") as made:
            made.truncate(64 * self.GIB)
        self.available = 40 * self.GIB
        self.owner = StandInOwner([(1, "weights", 4 * self.GIB), (2, "store", 5 * self.GIB), (3, "compute", 1 * self.GIB)])
        self.units = units.Units("svc", self.owner, units.Store(path), available=lambda: self.available)

    async def test_each_part_goes_where_the_rules_say_within_the_most_dumps_may_take(self) -> None:
        placing = units.Placing({"compute": "disk"}, "ram", ram_max_bytes=6 * self.GIB)
        outcomes = await self.units.evict(None, "the master", placing)
        # weights fit the 6 GiB and go to host memory; the store would pass it and goes to the store; compute is the rules' disk.
        self.assertEqual([(one["name"], one["to"]) for one in outcomes], [("svc/weights", "ram"), ("svc/store", "disk"), ("svc/compute", "disk")])
        self.assertEqual(self.units.ram_bytes(), 4 * self.GIB)
        self.assertTrue(self.units.out())

    async def test_a_claim_that_needs_every_dump_out_of_host_memory_sends_them_to_the_store(self) -> None:
        outcomes = await self.units.evict(None, "tester", units.Placing({}, "ram", floor_bytes=units.NO_RAM))
        self.assertEqual({one["to"] for one in outcomes}, {"disk"})

    async def test_a_claims_floor_keeps_what_would_leave_too_little_available_in_the_store(self) -> None:
        outcomes = await self.units.evict(None, "batch", units.Placing({}, "ram", floor_bytes=32 * self.GIB))
        # 40 GiB available: the weights leave 36 and the compute buffer 35, the store would leave 31.
        self.assertEqual([one["to"] for one in outcomes], ["ram", "disk", "ram"])

    async def test_lowered_clean_first_then_largest_until_enough_is_available(self) -> None:
        await self.units.evict(None, "the master", units.Placing({}, "ram"))
        self.owner.buffers[3]["clean"] = True
        lowered: list[int] = []

        def enough() -> bool:
            return len(lowered) >= 2

        original = self.owner.ask

        async def counting(line: str, until_end: bool = False) -> list[str]:
            if line.startswith("LOWER"):
                lowered.append(int(line.split()[1]))
            return await original(line, until_end)

        self.owner.ask = counting  # type: ignore[method-assign]
        outcomes = await self.units.lower(enough)
        self.assertEqual(lowered, [3, 2])
        self.assertEqual([(one["buffer"], one["written"]) for one in outcomes], [(3, 0), (2, 5 * self.GIB)])
        self.assertEqual(self.units.ram_bytes(), 4 * self.GIB)
        await self.units.restore(None)
        self.assertFalse(self.units.out())


class StoreRoomTest(unittest.IsolatedAsyncioTestCase):
    """A store whose free ranges are cut up by slots longer than their buffers, or kept for none, finds room
    out of them; a slot a buffer lies in is never taken, and an unload the store has no room for moves nothing
    (docs/placement.md, 「The dump store」)."""

    GIB = 1 << 30

    async def asyncSetUp(self) -> None:
        root = temp_folder(self)
        self.path = root / "units.store"
        with self.path.open("wb") as made:
            made.truncate(12 * self.GIB)
        self.owner = StandInOwner([(1, "weights", 5 * self.GIB + (400 << 20)), (2, "store", 1 * self.GIB), (3, "compute", 256 << 20)])

    def store_with(self, slots: dict[str, tuple[float, float]]) -> units.Store:
        (self.path.parent / "slots.json").write_text(json.dumps(
            {key: {"offset": int(at * self.GIB), "length": int(length * self.GIB)} for key, (at, length) in slots.items()}))
        return units.Store(self.path)

    async def test_room_is_made_out_of_slots_longer_than_their_buffers_and_slots_no_buffer_has(self) -> None:
        # the widest free range is 2 GiB: a compute slot ten times its buffer and a store slot of a layout gone
        store = self.store_with({"model/compute#0": (2, 2.5), "model/store#2": (6, 1.25), "model/store#0": (9, 1.0)})
        model = units.Units("model", self.owner, store)
        outcomes = await model.evict(["model/weights"], "tester")
        self.assertEqual([(one["ok"], one["to"]) for one in outcomes], [(True, "disk")])
        self.assertEqual(store.slots["model/compute#0"], {"offset": 2 * self.GIB, "length": 258 << 20})
        self.assertNotIn("model/store#2", store.slots)
        self.assertEqual(store.moving, {})

    async def test_a_slot_a_buffer_lies_in_or_an_owner_not_answering_keeps_is_never_taken(self) -> None:
        store = self.store_with({"model/store#0": (4, 1.0), "stranger/stage#0": (8, 1.0)})
        self.owner.buffers[2].update(state="evicted", clean=True)
        model = units.Units("model", self.owner, store)
        outcomes = await model.evict(["model/weights", "model/compute"], "tester")
        self.assertEqual({(one["ok"], one["error"].split(":")[0]) for one in outcomes}, {(False, "StoreFull")})
        # every slot was looked for first, so nothing went out
        self.assertFalse(any(line.startswith("EVICT") for line in self.owner.asked))
        self.assertEqual(self.owner.buffers[3]["state"], "resident")
        self.assertEqual(set(store.slots) - {"model/compute#0"}, {"model/store#0", "stranger/stage#0"})
        self.assertEqual(store.moving, {})

    async def test_a_clean_slot_goes_only_once_every_other_kind_of_room_is_spent(self) -> None:
        store = self.store_with({"model/store#0": (6, 1.0), "model/compute#0": (2, 0.25)})
        self.owner.buffers[2]["clean"] = True
        model = units.Units("model", self.owner, store)
        await model.refresh()
        store.slot("other/weights#0", int(5.5 * self.GIB))
        self.assertEqual(set(store.slots), {"model/store#0", "other/weights#0"})
        store.slot("other/weights#1", int(5.5 * self.GIB))
        self.assertEqual(set(store.slots), {"other/weights#0", "other/weights#1"})


class OwnersTest(unittest.IsolatedAsyncioTestCase):
    """Owners besides the card's borrower (docs/placement.md, 「Unloading and loading a unit」): read from their
    sockets in the arbiter's folder where their service is placed on the node, shown beside the lent units, and
    moved through their own socket when the master names their units."""

    async def asyncSetUp(self) -> None:
        self.root = temp_folder(self)
        with (self.root / "units.store").open("wb") as made:
            made.truncate(1 << 36)
        self.store = units.Store(self.root / "units.store")
        folder = self.root / "owners"
        folder.mkdir()
        # A socket file for each service, as an owner leaves one standing while it listens.
        for service in ("coder", "stranger", "model"):
            made = socket.socket(socket.AF_UNIX)
            made.bind(str(folder / f"{service}.sock"))
            made.close()
        (folder / "notes.sock").write_text("not a socket")
        self.stage = StandInOwner([(0, "stage", 10 << 30)])
        self.lent = StandInOwner([(1, "weights", 7 << 30), (2, "store", 2 << 30)])
        self.owners = units.Owners(folder, self.store, lambda service: service in ("coder", "model"), "model",
                                   owner_of=lambda path: self.stage)
        self.broker = card.Card("k", "127.0.0.1", self.root / ".gpu.lock", [], self.root)
        # The host memory this test weighs is the rules' bound, not the machine's: a machine with little
        # available would send every dump to the store and test nothing of the accounting.
        self.broker.units = units.Units("model", self.lent, self.store, available=lambda: 40 << 30)
        self.api = hold_api.UnitsApi(self.broker, None, self.store, self.root / "rules.json", "v", owners=self.owners)

    async def test_only_an_owner_placed_on_the_node_and_not_the_lent_one_is_read(self) -> None:
        await self.owners.refresh()
        self.assertEqual(list(self.owners.units), ["coder"])
        self.assertEqual([(one["name"], one["state"], one["vramMiB"]) for one in self.owners.shown()], [("coder/stage", "resident", 10240)])
        self.assertEqual(self.owners.split(["model/store", "coder/stage"]), (["model/store"], {"coder": ["coder/stage"]}))
        self.assertEqual(self.owners.split(None), (None, {}))

    async def test_the_top_level_stage_is_the_lent_owners_door_and_each_other_owner_shows_its_own_on_its_units(self) -> None:
        self.lent.graphs, self.lent.waiting = 5, False
        self.stage.graphs, self.stage.waiting = 9, True
        await self.broker.units.refresh()
        await self.owners.refresh()
        turns = SimpleNamespace(state=lambda: {})
        api = hold_api.UnitsApi(self.broker, turns, self.store, self.root / "rules.json", "v", owners=self.owners)
        shown = api.state()
        # the stage's use waiting is never read as the lent owner's
        self.assertEqual(shown["stage"], {"waiting": False, "waitingMs": 0, "graphs": 5, "waits": 0, "waitedMs": 0})
        doors = {one["name"]: one.get("door") for one in shown["units"]}
        self.assertEqual(doors["coder/stage"], {"waiting": True, "waitingMs": 0, "graphs": 9, "waits": 0, "waitedMs": 0})
        self.assertEqual((doors["model/weights"], doors["model/store"]), (None, None))

    async def test_the_masters_unload_of_its_unit_goes_to_its_own_socket_and_the_lent_units_stay(self) -> None:
        await self.owners.refresh()
        outcomes = await self.api.move("evict", ["coder/stage"], "the voice asked")
        self.assertEqual([(one["name"], one["ok"]) for one in outcomes], [("coder/stage", True)])
        self.assertEqual([line.split()[:2] for line in self.stage.asked if line.startswith("EVICT")], [["EVICT", "0"]])
        self.assertFalse(any(line.startswith("EVICT") for line in self.lent.asked))
        self.assertEqual(self.owners.shown()[0]["reason"], "the voice asked")
        restored = await self.api.move("restore", ["coder/stage"], "the master")
        self.assertEqual([(one["name"], one["ok"]) for one in restored], [("coder/stage", True)])
        self.assertEqual(self.owners.shown()[0]["state"], "resident")

    async def test_the_dumps_of_every_owner_on_the_node_count_together_and_are_lowered_together(self) -> None:
        self.broker.owners = self.owners
        self.broker.take_rules({"groups": [{"name": "g", "dump": "ram", "ramMaxGiB": 12}]})
        await self.owners.refresh()
        self.owners.units["coder"].available = lambda: 40 << 30
        await self.broker.units.evict(["model/weights"], "the master", self.broker.placing())
        # 7 GiB of the lent units kept already: the stage's 10 would pass the 12 a node's dumps may take
        outcomes = await self.api.move("evict", ["coder/stage"], "model waits")
        self.assertEqual([one["to"] for one in outcomes], ["disk"])
        await self.api.move("restore", ["coder/stage"], "the master")
        self.broker.take_rules({"occupants": [{"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": "all"}],
                                "groups": [{"name": "g", "dump": "ram", "ramMaxGiB": 24}]})
        outcomes = await self.api.move("evict", ["coder/stage"], "model waits")
        self.assertEqual([one["to"] for one in outcomes], ["ram"])
        self.assertEqual(self.broker.dumps_bytes(), 17 << 30)
        # a claim that needs every dump out lowers the lent units' and the stage's alike
        self.broker.claims["tester"] = 0.0
        await self.broker.lower()
        self.assertTrue(any(line.startswith("LOWER 1 ") for line in self.lent.asked))
        self.assertTrue(any(line.startswith("LOWER 0 ") for line in self.stage.asked))

    async def test_nothing_is_loaded_back_onto_a_card_a_claim_stands_on(self) -> None:
        await self.owners.refresh()
        await self.api.move("evict", ["coder/stage"], "the master")
        self.broker.claims["tester"] = 0.0
        with self.assertRaises(units.NoRoom):
            await self.api.move("restore", ["coder/stage"], "the master")


class HandOnTest(unittest.IsolatedAsyncioTestCase):
    """The standing hold's lock and turn handed on only once every unit asked for is out (docs/placement.md,
    「Master and slaves」): one left on the card keeps both, and the master is answered 409 with why."""

    async def asyncSetUp(self) -> None:
        root = temp_folder(self)
        with (root / "units.store").open("wb") as made:
            made.truncate(1 << 36)
        occupants_file = root / "occupants"
        occupants_file.write_text("model=coder\n")
        occupants = occupants_mod.Occupants(occupants_file, root / "log", claimants=lambda: [])
        occupants.read()
        self.turns = hold_queue.Turns(occupants, root / ".gpu.lock", lambda: None, holders=lambda lock, mine: [])
        self.owner = StandInOwner([(1, "weights", 1 << 30), (2, "compute", 1 << 28)])
        self.broker = card.Card("k", "127.0.0.1", root / ".gpu.lock", [], root)
        self.broker.units = units.Units("model", self.owner, units.Store(root / "units.store"))
        self.broker.turns = self.turns
        self.broker.ticket = self.turns.ask("model", local=True)["id"]
        self.broker.hold_lock = os.open(root / ".gpu.lock", os.O_RDWR | os.O_CREAT, 0o666)
        self.addCleanup(lambda: self.broker.hold_lock is not None and os.close(self.broker.hold_lock))
        self.api = hold_api.UnitsApi(self.broker, self.turns, self.broker.units.store, root / "rules.json", "v")
        self.api.loop = asyncio.get_running_loop()
        await self.broker.units.refresh()

    async def test_a_unit_left_on_the_card_keeps_the_lock_and_the_turn_and_the_master_hears_why(self) -> None:
        original = self.owner.ask

        async def weights_refused(line: str, until_end: bool = False) -> list[str]:
            return ["ERROR out of host memory"] if line.startswith("EVICT 1 ") else await original(line, until_end)

        self.owner.ask = weights_refused  # type: ignore[method-assign]
        # the first of two units asked out goes, the master saying more follow: the hold keeps the card
        status, answer = await asyncio.to_thread(self.api.move_one, "model/compute", units.EVICTED, "coder asked", True)
        self.assertEqual((status, answer["name"], answer["state"] != units.RESIDENT), (HTTPStatus.OK, "model/compute", True))
        self.assertIsNotNone(self.broker.hold_lock)
        status, answer = await asyncio.to_thread(self.api.move_one, "model/weights", units.EVICTED, "coder asked")
        self.assertEqual((status, answer["code"]), (HTTPStatus.CONFLICT, "conflict"))
        self.assertIn("model/weights: ERROR out of host memory", answer["error"])
        self.assertIsNotNone(self.broker.hold_lock)
        self.assertIn(self.broker.ticket, self.turns.tickets)
        # tried again with the owner answering: the last goes out and the card is handed on
        self.owner.ask = original  # type: ignore[method-assign]
        status, answer = await asyncio.to_thread(self.api.move_one, "model/weights", units.EVICTED, "coder asked")
        self.assertEqual((status, answer["state"] != units.RESIDENT), (HTTPStatus.OK, True))
        self.assertIsNone(self.broker.hold_lock)
        self.assertEqual(self.turns.tickets, {})
        self.assertEqual(await asyncio.to_thread(self.api.move_one, "model/nothing", units.EVICTED, "coder asked"),
                         (HTTPStatus.NOT_FOUND, {"code": "not-found", "error": "no unit model/nothing stands on this card"}))


class ClaimLowersTest(unittest.IsolatedAsyncioTestCase):
    """A claim on a held card: its units out, dumps lowered to what the claimant needs, and the card the
    claim's only once both are done."""

    async def test_a_claim_that_needs_all_host_memory_has_it_before_its_ticket_is_granted(self) -> None:
        root = temp_folder(self)
        with (root / "units.store").open("wb") as made:
            made.truncate(1 << 36)
        broker = card.Card("k", "127.0.0.1", root / ".gpu.lock", [], root)
        owner = StandInOwner([(1, "weights", 1 << 30), (2, "store", 1 << 30)])
        broker.units = units.Units("svc", owner, units.Store(root / "units.store"), available=lambda: 1 << 40)
        broker.take_rules({"occupants": [{"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": "all"}],
                           "groups": [{"name": "g", "dump": "ram"}]})
        broker.held = True
        # Something put the weights in host memory before the claim, as the master's move would.
        await broker.units.evict(["svc/weights"], "the master", broker.placing())
        self.assertEqual(owner.buffers[1]["state"], "ram")
        broker.claim_started("tester", "a ticket was asked for")
        self.assertEqual(broker.claimed(), "tester")
        for _ in range(500):
            if broker.claim_holds():
                break
            await asyncio.sleep(0.01)
        self.assertTrue(broker.claim_holds())
        self.assertEqual({one["state"] for one in owner.buffers.values()}, {"evicted"})
        self.assertTrue(any(line.startswith("LOWER 1 ") for line in owner.asked))
        broker.claim_ended("tester")
        self.assertIsNone(broker.claimed())

    async def test_the_hold_is_told_whether_its_units_went_out_for_a_claim(self) -> None:
        root = temp_folder(self)
        with (root / "units.store").open("wb") as made:
            made.truncate(1 << 36)
        broker = card.Card("k", "127.0.0.1", root / ".gpu.lock", [], root)
        broker.units = units.Units("svc", StandInOwner([(1, "weights", 1 << 30)]), units.Store(root / "units.store"),
                                   available=lambda: 1 << 40)
        broker.take_rules({"occupants": [{"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": 0}], "groups": [{"name": "g", "dump": "ram"}]})
        broker.held = True
        told: list[bytes] = []

        class Hold:
            write = staticmethod(told.append)

        broker.holder = Hold()  # type: ignore[assignment]
        await broker.evict(None, "card-master: voice asked for voice/weights")
        await broker.evict(None, "tester", claimant="tester")
        self.assertEqual(told, [b"EVICTED card-master: voice asked for voice/weights\n", b"EVICTED claim tester\n"])


if __name__ == "__main__":
    unittest.main()
