"""What the rules declare a claimant, and what says one is at work."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from fixtures import BATCH, TESTER, card, temp_folder

import claims  # noqa: E402
import hold_api  # noqa: E402
import units  # noqa: E402


class ClaimCgroupTest(unittest.TestCase):
    def test_a_system_unit_a_user_unit_and_a_path_are_all_found(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            base = Path(root)
            self.assertIsNone(claims.claim_cgroup("tester-agent.service", base))
            user = base / "user.slice/user-1000.slice/user@1000.service/app.slice/tester-agent.service"
            user.mkdir(parents=True)
            self.assertEqual(claims.claim_cgroup("tester-agent.service", base), user)
            system = base / "system.slice/tester-agent.service"
            system.mkdir(parents=True)
            self.assertEqual(claims.claim_cgroup("tester-agent.service", base), system)
            self.assertEqual(claims.claim_cgroup(str(user), base), user)


class ClaimantsTest(unittest.TestCase):
    def test_the_rules_declare_the_claimants_and_where_each_part_goes_out_to(self) -> None:
        rules = {
            "occupants": [
                {"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True, "cgroup": "tester-agent.service", "containers": "tester-"}, "ramFree": "all"},
                {"name": "batch", "claims": True, "first": False, "seenBy": {"tickets": False, "cgroup": None, "containers": None}, "ramFree": 8,
                 "waitsBehindS": 120},
                {"name": "plain"},
            ],
            "groups": [{"name": "compute", "dump": "ram", "ramMaxGiB": 24}],
            "units": [{"unit": "svc/weights", "dump": "disk"}, {"unit": "other/*", "dump": "disk"}],
        }
        self.assertEqual(units.claimants_of(rules), [
            units.Claimant("tester", True, True, "tester-agent.service", "tester-", None),
            units.Claimant("batch", False, False, None, None, 8 << 30, 120.0),
        ])
        placing = units.placing_of(rules, "svc", floor_bytes=5)
        self.assertEqual((placing.of("weights"), placing.of("store"), placing.ram_max_bytes, placing.floor_bytes), ("disk", "ram", 24 << 30, 5))
        self.assertEqual(units.placing_of(None, "svc").of("store"), "disk")
        self.assertEqual(units.claimants_of(None), [])

    def test_a_claimant_missing_a_field_is_refused_naming_the_occupant_and_the_field(self) -> None:
        whole = {"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": 0}
        without = lambda key: {name: value for name, value in whole.items() if name != key}  # noqa: E731
        for entry, field in ((without("first"), "first"),
                             ({**whole, "seenBy": {}}, "seenBy.tickets"),
                             ({**whole, "seenBy": {"cgroup": "tester-agent.service"}}, "seenBy.tickets"),
                             (without("seenBy"), "seenBy.tickets"),
                             (without("ramFree"), "ramFree"),
                             ({**whole, "ramFree": None}, "ramFree")):
            with self.subTest(entry=entry), self.assertRaisesRegex(units.RulesRefused,
                                                                   f"occupant tester: {field} must be given"):
                units.claimants_of({"occupants": [entry]})

    def test_a_claimant_with_no_waits_behind_s_waits_the_six_hundred_the_documents_give(self) -> None:
        found = units.claimants_of({"occupants": [{"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": 0}]})
        self.assertEqual(found[0].waits_behind_s, 600.0)
        with self.assertRaisesRegex(units.RulesRefused, "occupant tester: waitsBehindS must be a number"):
            units.claimants_of({"occupants": [{"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": 0, "waitsBehindS": -1}]})

    def test_rules_that_refuse_a_claimant_leave_the_rules_read_before_standing(self) -> None:
        whole = {"name": "tester", "claims": True, "first": True, "seenBy": {"tickets": True}, "ramFree": 4}
        for key, left_out in (("first", {"first"}), ("seenBy.tickets", {"seenBy"}), ("ramFree", {"ramFree"})):
            with self.subTest(key), tempfile.TemporaryDirectory() as root:
                path = Path(root) / "rules.json"
                api = hold_api.UnitsApi(card.Card("", "", Path(root) / ".gpu.lock", [], Path(root)), None, None, path, "v")
                path.write_text(json.dumps({"occupants": [whole]}))
                api.read_rules()
                self.assertIsNone(api.rules_error)
                path.write_text(json.dumps({"occupants": [{k: v for k, v in whole.items() if k not in left_out}]}))
                os.utime(path, (1, 1))
                api.read_rules()
                self.assertIn(f"occupant tester: {key}", api.rules_error or "")
                self.assertEqual([one.ram_free_bytes for one in api.card.claimants], [4 << 30])


class ClaimWatchTest(unittest.TestCase):
    """The claims watched one poll at a time against stand-in tickets, containers and card."""

    def setUp(self) -> None:
        self.declared: list[units.Claimant] = [TESTER]
        self.asked: set[str] = set()
        # The running containers each prefix names.
        self.running: dict[str, list[str]] = {}
        # What the card holds of each claimant, by its prefix or its unit; None where it cannot be read.
        self.card_holds: list[int] | None = []
        self.asked_card: list[tuple[str | None, str | None]] = []
        self.said: list[str] = []
        root = temp_folder(self)
        self.root = Path(root)

        def cgroup(unit: str) -> Path:
            path = self.root / unit
            path.mkdir(exist_ok=True)
            return path

        def on_card(path: Path | None, prefix: str | None) -> list[int] | None:
            self.asked_card.append((None if path is None else path.name, prefix))
            return self.card_holds

        self.watch = claims.ClaimWatch(lambda: self.declared, lambda name, seen: self.said.append(f"{name}: {seen}"),
                                     lambda name: self.said.append(f"{name}: ended"),
                                     containers=lambda prefix: self.running.get(prefix, []),
                                     asked=lambda name: name in self.asked, cgroup=cgroup,
                                     on_card=on_card, card_every_s=0)

    def test_a_ticket_and_a_container_make_one_claim_ended_at_the_first_look_that_finds_neither(self) -> None:
        self.asked.add("tester")
        self.watch.step(0)
        self.running["tester-"] = ["tester-1"]
        self.asked.clear()
        self.watch.step(1)
        self.assertEqual(self.said, ["tester: a ticket was asked for"])
        self.running.clear()
        self.watch.step(2)
        self.assertEqual(self.said, ["tester: a ticket was asked for", "tester: ended"])

    def test_a_container_named_for_the_claimant_claims_and_one_named_otherwise_does_not(self) -> None:
        self.running["other-"] = ["other-1"]
        self.watch.step(0)
        self.assertEqual(self.said, [])
        self.running["tester-"] = ["tester-1"]
        self.watch.step(1)
        self.assertEqual(self.said, ["tester: a container of it runs (tester-1)"])

    def test_a_claimant_added_to_the_rules_is_watched_at_the_next_poll_and_one_taken_out_claims_nothing(self) -> None:
        added = units.Claimant("newcomer", containers="newcomer-", ram_free_bytes=1 << 30)
        self.running["newcomer-"] = ["newcomer-7"]
        self.watch.step(0)
        self.assertEqual(self.said, [])
        self.declared.append(added)
        self.watch.step(1)
        self.assertEqual(self.said, ["newcomer: a container of it runs (newcomer-7)"])
        self.declared.remove(added)
        self.watch.step(2)
        self.assertEqual(self.said[-1], "newcomer: ended")

    def test_a_claimant_seen_by_its_unit_alone_ignores_its_tickets(self) -> None:
        self.declared = [BATCH]
        self.asked.add("batch")
        self.watch.step(0)
        self.assertEqual(self.said, [])

    def test_a_claimant_seen_by_its_tickets_alone_never_reads_the_card(self) -> None:
        self.declared = [units.Claimant("plain")]
        self.card_holds = [5150]
        self.watch.step(0)
        self.assertEqual((self.said, self.asked_card), ([], []))
        self.asked.add("plain")
        self.watch.step(1)
        self.assertEqual(self.said, ["plain: a ticket was asked for"])

    def test_a_process_of_the_claimant_on_the_card_claims_it(self) -> None:
        self.card_holds = [5150]
        self.watch.step(0)
        self.card_holds = []
        self.watch.step(1)
        self.assertEqual(self.said, ["tester: a process of it is on the card (process 5150)", "tester: ended"])
        self.assertEqual(self.asked_card[0], (None, "tester-"))

    def test_a_unit_claims_only_by_its_processes_on_the_card(self) -> None:
        self.declared = [units.Claimant("agent", cgroup="agent.service")]
        self.watch.step(0)
        self.assertEqual(self.said, [])
        self.card_holds = [6160]
        self.watch.step(1)
        self.assertEqual(self.said, ["agent: a process of it is on the card (process 6160)"])
        self.assertEqual(self.asked_card[-1], ("agent.service", None))

    def test_a_container_that_never_reaches_the_card_claims_until_it_ends(self) -> None:
        self.running["tester-"] = ["tester-1"]
        for now in range(0, 7200, 100):
            self.watch.step(now)
        self.assertEqual(self.said, ["tester: a container of it runs (tester-1)"])
        self.running.clear()
        self.watch.step(7200)
        self.assertEqual(self.said[-1], "tester: ended")

    def test_the_card_in_use_and_a_ticket_keep_a_claim_however_long(self) -> None:
        self.running["tester-"] = ["tester-1"]
        self.card_holds = [4242]
        for now in range(0, 3000, 100):
            self.watch.step(now)
        self.card_holds = []
        self.running.clear()
        self.asked.add("tester")
        for now in range(3000, 6000, 100):
            self.watch.step(now)
        self.assertEqual(self.said, ["tester: a process of it is on the card (process 4242)"])

    def test_a_card_that_cannot_be_read_gives_nothing_back(self) -> None:
        self.running["tester-"] = ["tester-1"]
        self.card_holds = None
        for now in range(0, 3000, 100):
            self.watch.step(now)
        self.assertEqual(self.said, ["tester: a container of it runs (tester-1)"])


class ClaimOnCardTest(unittest.TestCase):
    """Which processes on the card are a claimant's, read from a stand-in /proc and container listing."""

    def setUp(self) -> None:
        root = temp_folder(self)
        self.proc = Path(root) / "proc"
        self.cgroups = Path(root) / "cgroup"
        self.unit = self.cgroups / "system.slice/tester-agent.service"
        self.mine = "a" * 64
        self.theirs = "b" * 64
        self.listed = {self.mine: "tester-1", self.theirs: "other-1"}
        self.place(101, "/system.slice/tester-agent.service/run")
        self.place(102, f"/system.slice/docker-{self.mine}.scope")
        self.place(103, f"/system.slice/docker-{self.theirs}.scope")
        self.place(104, "/user.slice/user-1000.slice/session-1.scope")

    def place(self, pid: int, cgroup: str) -> None:
        (self.proc / str(pid)).mkdir(parents=True)
        (self.proc / str(pid) / "cgroup").write_text(f"0::{cgroup}\n")

    def on_card(self, cgroup: Path | None, containers: str | None, running: list[int] | None) -> list[int] | None:
        return claims.claim_on_card(cgroup, containers, running, root=self.cgroups, proc=self.proc, names=lambda: self.listed)

    def test_a_process_in_a_container_named_for_the_claimant_is_its_own(self) -> None:
        self.assertEqual(self.on_card(None, "tester-", [101, 102, 103, 104]), [102])

    def test_a_process_of_the_unit_is_the_claimants_only_where_the_rules_name_the_unit(self) -> None:
        self.assertEqual(self.on_card(self.unit, None, [101, 102, 103, 104]), [101])
        self.assertEqual(self.on_card(self.unit, "tester-", [101, 102, 103, 104]), [101, 102])
        self.assertEqual(self.on_card(None, None, [101, 102, 103, 104]), [])

    def test_a_card_that_cannot_be_read_is_none(self) -> None:
        self.assertIsNone(self.on_card(None, "tester-", None))

    def test_the_running_containers_named_for_the_claimant(self) -> None:
        self.assertEqual(claims.claim_containers("tester-", lambda: self.listed), ["tester-1"])
        self.assertEqual(claims.claim_containers("tester-", lambda: {}), [])


if __name__ == "__main__":
    unittest.main()
