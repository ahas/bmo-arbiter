"""The occupants' order, what a process declares itself as, and the keeper."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from fixtures import BATCH, TESTER, temp_folder

import occupants as occupants_mod  # noqa: E402
import units  # noqa: E402


class DeclaredServiceTest(unittest.TestCase):
    def test_read_from_the_process_environment_and_none_where_it_says_nothing_or_is_gone(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            proc = Path(root)
            (proc / "10").mkdir()
            (proc / "10" / "environ").write_bytes(b"PATH=/bin\0BMO_CARD_SERVICE=voice\0HOME=/h\0")
            (proc / "11").mkdir()
            (proc / "11" / "environ").write_bytes(b"PATH=/bin\0BMO_CARD_SERVICE=\0")
            self.assertEqual(occupants_mod.declared_service(10, proc), "voice")
            self.assertIsNone(occupants_mod.declared_service(11, proc))
            self.assertIsNone(occupants_mod.declared_service(12, proc))


class OccupantsFileTest(unittest.TestCase):
    def test_the_words_highest_first_with_remarks_and_the_word_for_any_service(self) -> None:
        self.assertEqual(occupants_mod.parse_occupants("# games first\ndesktop tester\n*  # every other service\n"), ["desktop", "tester", "*"])
        for wrong in ("voice voice", "Voice", "voice/2"):
            with self.assertRaises(ValueError):
                occupants_mod.parse_occupants(wrong)

    def test_names_of_one_rank_joined_by_the_sign(self) -> None:
        self.assertEqual(occupants_mod.parse_occupants("desktop song=voice\n*\n"), ["desktop", "song=voice", "*"])
        for wrong in ("voice=voice", "song=voice voice", "voice=*", "voice=", "=voice"):
            with self.assertRaises(ValueError):
                occupants_mod.parse_occupants(wrong)
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "occupants"
            path.write_text("tester=voice song=router\n")
            kept = occupants_mod.Occupants(path, Path(root) / "log", claimants=lambda: [TESTER])
            kept.read()
            # A claimant standing first is taken out of the rank the file gave it.
            self.assertEqual(kept.order, ["tester", "voice", "song=router"])
            self.assertEqual([kept.rank("song"), kept.rank("router"), kept.rank("voice")], [2, 2, 1])
            self.assertEqual(kept.names(), ["tester", "voice", "song", "router"])
            self.assertFalse(kept.outranks("song", "router"))
            self.assertFalse(kept.outranks("router", "song"))
            self.assertTrue(kept.present("router"))

    def test_read_again_when_it_changes_each_change_kept_and_a_wrong_file_leaving_the_order(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "occupants"
            history = Path(root) / "occupants.log"
            kept = occupants_mod.Occupants(path, history, now=lambda: "T")
            self.assertFalse(kept.read())
            self.assertEqual(kept.order, ["*"])
            path.write_text("desktop router voice\n")
            self.assertTrue(kept.read())
            self.assertFalse(kept.read())
            path.write_text("router router\n")
            self.assertFalse(kept.read())
            self.assertEqual(kept.order, ["desktop", "router", "voice"])
            path.write_text("model\n")
            self.assertTrue(kept.read())
            self.assertEqual(history.read_text(), "T * -> desktop router voice\nT desktop router voice -> model\n")

    def test_a_claimant_the_rules_stand_first_comes_first_whatever_the_file_says_and_as_soon_as_the_rules_say_so(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "occupants"
            declared: list[units.Claimant] = []
            kept = occupants_mod.Occupants(path, Path(root) / "log", claimants=lambda: declared)
            path.write_text("model tester\n")
            kept.read()
            self.assertEqual(kept.order, ["model", "tester"])
            # Added to the rules with the file unchanged: it moves first at the next look, with no restart.
            declared.extend([TESTER, BATCH])
            self.assertTrue(kept.read())
            self.assertEqual(kept.order, ["tester", "model"])
            self.assertTrue(kept.outranks("tester", "model"))
            # One the rules do not stand first stands where the file puts it, and has no place where it puts it nowhere.
            self.assertIsNone(kept.rank("batch"))
            path.write_text("desktop *\n")
            kept.read()
            self.assertEqual(kept.order, ["tester", "desktop", "*"])
            self.assertIsNone(kept.rank("batch"))

    def test_where_each_occupant_stands(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "occupants"
            path.write_text("desktop *\n")
            kept = occupants_mod.Occupants(path, Path(root) / "log", claimants=lambda: [TESTER])
            kept.read()
            self.assertEqual([kept.rank("tester"), kept.rank("desktop"), kept.rank("voice"), kept.rank(None)], [0, 1, 2, 3])
            self.assertTrue(kept.outranks("desktop", "router"))
            self.assertTrue(kept.outranks("tester", None))
            path.write_text("model\n")
            kept.read()
            self.assertIsNone(kept.rank("desktop"))
            self.assertIsNone(kept.rank("voice"))
            self.assertFalse(kept.outranks("desktop", "model"))
            path.write_text("voice router\n")
            kept.read()
            self.assertTrue(kept.outranks("voice", "router"))


class KeeperTest(unittest.TestCase):
    def setUp(self) -> None:
        self.ticks: dict[int, int] = {}

    def keeper(self, order: str, holders: list[int], declared: dict[int, str | None]) -> tuple[occupants_mod.Keeper, list[int]]:
        ended: list[int] = []

        def end(pid: int, said: str, rule: str) -> bool:
            ended.append(pid)
            return True

        root = temp_folder(self)
        path = Path(root) / "occupants"
        path.write_text(order)
        occupants = occupants_mod.Occupants(path, Path(root) / "log", claimants=lambda: [TESTER])
        occupants.read()
        kept = occupants_mod.Keeper(occupants, Path("/nowhere/.gpu.lock"), holders=lambda lock, mine: holders,
                           declared=lambda pid: declared.get(pid), end=end, started=lambda pid: self.ticks.get(pid, 1))
        return kept, ended

    def test_a_service_with_no_place_on_the_node_is_ended_once(self) -> None:
        kept, ended = self.keeper("model", [21, 30, 31], {21: "voice", 30: "model", 31: None})
        self.assertEqual(kept.step(), [21])
        self.assertEqual(kept.step(), [])
        self.assertEqual(ended, [21])

    def test_a_later_process_given_an_ended_pid_is_ended_in_its_turn(self) -> None:
        kept, ended = self.keeper("model", [21], {21: "voice"})
        self.assertEqual(kept.step(), [21])
        self.ticks[21] = 2
        self.assertEqual(kept.step(), [21])
        self.assertEqual(ended, [21, 21])

    def test_a_holder_with_a_place_or_declaring_nothing_is_never_ended_however_long_it_keeps_the_lock(self) -> None:
        kept, ended = self.keeper("tester desktop *", [40, 41], {40: "voice", 41: None})
        for _ in range(3):
            self.assertEqual(kept.step(), [])
        self.assertEqual(ended, [])

    def test_the_arbiter_never_ends_its_own_process_group(self) -> None:
        self.assertFalse(occupants_mod.end_group(os.getpid(), "ended {}", "occupants"))


if __name__ == "__main__":
    unittest.main()
