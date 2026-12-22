"""The desktop watch and the lock held for a person at it."""

from __future__ import annotations

import fcntl
import os
import tempfile
import unittest
from pathlib import Path

import fixtures  # noqa: F401

import desktop as watch  # noqa: E402


IDLE = watch.Reading(percent=2, used_mib=600, total_mib=10240)
GAME = watch.Reading(percent=85, used_mib=5200, total_mib=10240)
PAUSED = watch.Reading(percent=0, used_mib=7000, total_mib=10240)


class DesktopTest(unittest.TestCase):
    def setUp(self) -> None:
        self.desktop = watch.Desktop(busy_percent=20, room_mib=4096, busy_readings=5)

    def test_a_game_takes_the_card_after_five_busy_readings(self) -> None:
        for _ in range(4):
            self.assertFalse(self.desktop.see(GAME, ours_on_card=False))
        self.assertTrue(self.desktop.see(GAME, ours_on_card=False))
        self.assertIn("85%", self.desktop.why)

    def test_a_short_burst_does_not(self) -> None:
        for reading in (GAME, GAME, IDLE, GAME, GAME, IDLE):
            self.assertFalse(self.desktop.see(reading, ours_on_card=False))

    def test_memory_the_desktop_keeps_takes_it_while_its_use_is_low(self) -> None:
        for _ in range(5):
            taken = self.desktop.see(PAUSED, ours_on_card=False)
        self.assertTrue(taken)
        self.assertIn("MiB of it free", self.desktop.why)

    def test_readings_while_router_decides_are_passed_over(self) -> None:
        for _ in range(10):
            self.assertFalse(self.desktop.see(GAME, ours_on_card=True))

    def test_given_back_at_the_first_reading_that_finds_the_desktop_gone(self) -> None:
        for _ in range(5):
            self.desktop.see(GAME, ours_on_card=False)
        for _ in range(3):
            self.assertTrue(self.desktop.see(PAUSED, ours_on_card=False))
        self.assertFalse(self.desktop.see(IDLE, ours_on_card=False))

    def test_taken_again_only_after_five_busy_readings_once_given_back(self) -> None:
        for _ in range(5):
            self.desktop.see(GAME, ours_on_card=False)
        self.assertFalse(self.desktop.see(IDLE, ours_on_card=False))
        for _ in range(4):
            self.assertFalse(self.desktop.see(GAME, ours_on_card=False))
        self.assertTrue(self.desktop.see(GAME, ours_on_card=False))

    def test_a_card_that_cannot_be_read_is_left_to_the_desktop_at_once(self) -> None:
        self.assertTrue(self.desktop.see(None, ours_on_card=False))
        self.assertEqual(self.desktop.why, "it cannot be read")


class DeskLockTest(unittest.TestCase):
    def test_taken_only_once_a_decision_has_let_go(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / ".gpu.lock"
            deciding = os.open(path, os.O_RDWR | os.O_CREAT, 0o666)
            fcntl.flock(deciding, fcntl.LOCK_EX | fcntl.LOCK_NB)
            desk = watch.DeskLock(path)
            self.assertFalse(desk.take())
            os.close(deciding)
            self.assertTrue(desk.take())
            other = os.open(path, os.O_RDWR)
            with self.assertRaises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            desk.let_go()
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.close(other)


class OpenTurn:
    """A hold queue that gives the desktop its turn whenever it asks."""

    def want(self) -> bool:
        return True

    def drop(self) -> None:
        pass


class ClaimAndDesktopTest(unittest.TestCase):
    def test_a_claim_takes_the_desktops_hold_and_its_use_is_never_the_desktops(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / ".gpu.lock"
            desktop = watch.Desktop(busy_readings=2)
            desk = watch.DeskLock(path)
            for _ in range(2):
                watch.desk_step(GAME, False, False, desktop, desk, True, OpenTurn())
            self.assertIsNotNone(desk.fd)

            watch.desk_step(GAME, False, True, desktop, desk, True, OpenTurn())
            self.assertIsNone(desk.fd)
            claim = os.open(path, os.O_RDWR)
            fcntl.flock(claim, fcntl.LOCK_EX | fcntl.LOCK_NB)

            fresh = watch.Desktop(busy_readings=2)
            for _ in range(5):
                watch.desk_step(GAME, False, True, fresh, desk, True, OpenTurn())
            self.assertFalse(fresh.taken)
            self.assertEqual(fresh.streak, 0)
            os.close(claim)


if __name__ == "__main__":
    unittest.main()
