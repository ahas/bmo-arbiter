"""The hold queue, its HTTP API and the listener that serves it."""

from __future__ import annotations

import json
import os
import socket
import struct
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from unittest.mock import patch

from fixtures import TESTER, TurnsFixture, serve, temp_folder

import hold_api  # noqa: E402
import hold_queue  # noqa: E402
import occupants as occupants_mod  # noqa: E402
import units  # noqa: E402


class TurnsTest(TurnsFixture, unittest.TestCase):
    """The hold queue against a stand-in lock and clock: who is given the turn, in what order, and what a
    waiter is told."""

    def test_a_free_card_is_given_at_once_and_the_next_waits_with_its_place_and_wait(self) -> None:
        router = self.turns.ask("router")
        self.assertTrue(router["turn"])
        self.held = [99]
        voice = self.turns.ask("voice")
        self.assertEqual((voice["turn"], voice["position"]), (False, 2))
        self.assertGreaterEqual(voice["waitMs"], 1000)

    def test_the_head_by_the_occupants_order_then_by_who_asked_first(self) -> None:
        self.held = [99]
        router = self.turns.ask("router")
        voice = self.turns.ask("voice")
        self.assertEqual([one["serviceName"] for one in self.turns.state()["queue"]], ["voice", "router"])
        self.held = []
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        self.assertFalse(self.turns.again(router["id"])["turn"])
        self.assertTrue(self.turns.done(voice["id"]))
        self.assertTrue(self.turns.again(router["id"])["turn"])

    def test_nothing_is_given_while_a_claim_stands(self) -> None:
        self.claim = "tester"
        answered = self.turns.ask("voice")
        self.assertEqual((answered["turn"], answered["claimantName"]), (False, "tester"))
        self.assertIsNone(self.turns.ask("model"))

    def test_a_claimants_ticket_waits_until_the_card_is_the_claims_and_nobody_else_is_given_it(self) -> None:
        self.holds = False
        self.turns.claim_holds = lambda: self.holds
        self.held = [99]
        claim = self.turns.ask("tester", need={"gpus": 1}, ref="task-1")
        self.assertEqual((claim["turn"], claim["position"]), (False, 1))
        self.held = []
        voice = self.turns.ask("voice")
        self.assertFalse(voice["turn"])
        self.assertFalse(self.turns.again(claim["id"])["turn"])
        self.holds = True
        other = self.turns.ask("tester")
        self.assertTrue(other["turn"])
        self.assertTrue(self.turns.again(claim["id"])["turn"])
        self.assertFalse(self.turns.again(voice["id"])["turn"])
        shown = next(one for one in self.turns.state()["queue"] if one["id"] == claim["id"])
        self.assertEqual((shown["need"], shown["ref"]), ({"gpus": 1}, "task-1"))

    def test_a_granted_claimants_ticket_never_passes_on_and_stands_however_silent_until_given_back(self) -> None:
        self.turns.claim_holds = lambda: True
        self.held = [99]
        claim = self.turns.ask("tester")
        self.assertTrue(claim["turn"])
        self.now = 3600.0
        self.held = []
        self.assertTrue(self.turns.claim_asked("tester"))
        self.assertFalse(self.turns.claim_asked("voice"))
        self.assertTrue(self.turns.again(claim["id"])["turn"])
        self.turns.done(claim["id"])
        self.assertFalse(self.turns.claim_asked("tester"))

    def test_a_silent_ticket_stands_and_a_turn_not_taken_stays_its_own_while_others_wait(self) -> None:
        self.held = [99]
        voice = self.turns.ask("voice")
        router = self.turns.ask("router")
        self.held = []
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        # Untaken for an hour with the router waiting behind it, the voice's turn is still the voice's.
        self.now = 3600.0
        self.assertFalse(self.turns.again(router["id"])["turn"])
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        self.assertEqual([one["id"] for one in self.turns.state()["queue"]], [voice["id"], router["id"]])
        self.turns.done(voice["id"])
        self.assertTrue(self.turns.again(router["id"])["turn"])

    def test_a_holder_that_lets_the_lock_go_with_no_ticket_given_back_ends_its_turn(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        router = self.turns.ask("router")
        self.assertEqual(self.turns.state()["queue"][0]["id"], voice["id"])
        # The voice's process died: the kernel let its lock go, and the next in line has the card.
        self.held = []
        self.assertTrue(self.turns.again(router["id"])["turn"])
        self.assertIsNone(self.turns.again(voice["id"]))

    def processes(self, **ticks: int) -> dict[int, int]:
        """Stand-in processes by pid, each with the tick it started at; one taken out has gone."""
        running = {int(pid[1:]): tick for pid, tick in ticks.items()}
        self.turns.started = running.get
        return running

    def test_a_ticket_whose_process_has_gone_ends_and_the_next_has_the_card(self) -> None:
        running = self.processes(p1=10, p2=20, p3=30, p4=40)
        given = self.turns.ask("voice", process=hold_queue.Process(1, 10))
        waiting = self.turns.ask("voice", process=hold_queue.Process(2, 20))
        resting = self.turns.ask("voice", rest=True, process=hold_queue.Process(3, 30))
        router = self.turns.ask("router", process=hold_queue.Process(4, 40))
        del running[2], running[3]
        # The same pid with another tick is another process.
        running[1] = 11
        self.assertTrue(self.turns.again(router["id"])["turn"])
        self.assertEqual([one["id"] for one in self.turns.state()["queue"]], [router["id"]])
        for ended in (given, waiting, resting):
            self.assertIsNone(self.turns.again(ended["id"]))
        self.assertNotIn("voice", self.turns.typical)

    def test_a_silent_ticket_of_a_running_process_or_of_none_stands(self) -> None:
        self.processes(p1=10)
        named = self.turns.ask("voice", process=hold_queue.Process(1, 10))
        unnamed = self.turns.ask("router")
        self.now = 3600.0
        self.assertEqual([one["id"] for one in self.turns.state()["queue"]], [named["id"], unnamed["id"]])

    def test_a_turn_whose_lock_is_held_outlives_its_process_until_the_lock_is_let_go(self) -> None:
        running = self.processes(p1=10)
        voice = self.turns.ask("voice", process=hold_queue.Process(1, 10))
        self.held = [99]
        del running[1]
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        self.held = []
        self.assertIsNone(self.turns.again(voice["id"]))

    def test_a_claimants_ticket_ends_with_its_process_though_the_lock_is_held(self) -> None:
        running = self.processes(p1=10)
        self.turns.claim_holds = lambda: True
        self.held = [99]
        claim = self.turns.ask("tester", process=hold_queue.Process(1, 10))
        self.assertTrue(claim["turn"])
        del running[1]
        self.assertFalse(self.turns.claim_asked("tester"))

    def test_a_held_answer_whose_process_goes_is_answered_to_nobody(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        running = self.processes(p1=10)
        self.held = [99]
        looked = threading.Event()

        def gone() -> bool:
            looked.set()
            running.clear()
            return False

        with self.assertRaises(hold_queue.AskerGone):
            self.turns.ask("voice", wait_s=10.0, gone=gone, process=hold_queue.Process(1, 10))
        self.assertTrue(looked.is_set())
        self.assertEqual(self.turns.tickets, {})

    def test_a_turn_nobody_else_waits_for_stays_untaken_until_its_ticket_asks(self) -> None:
        # The Router engine asks only as a call comes: held behind another holder, its ticket is granted
        # once the card is free and then sits untaken while the master reads the state every second.
        voice = self.turns.ask("voice")
        self.assertTrue(voice["turn"])
        self.held = [99]
        router = self.turns.ask("router")
        self.assertFalse(router["turn"])
        self.held = []
        self.turns.done(voice["id"])
        for second in range(1, 21):
            self.now = float(second)
            self.assertEqual(self.turns.state()["lockHeldBy"], [])
        self.assertTrue(self.turns.again(router["id"])["turn"])

    def test_an_asker_that_leaves_while_its_answer_is_held_open_gives_its_ticket_back(self) -> None:
        self.held = [99]
        voice = self.turns.ask("voice")
        with self.assertRaises(hold_queue.AskerGone):
            self.turns.again(voice["id"], wait_s=5.0, gone=lambda: True)
        self.assertIsNone(self.turns.again(voice["id"]))
        with self.assertRaises(hold_queue.AskerGone):
            self.turns.ask("router", wait_s=5.0, gone=lambda: True)
        self.assertEqual(self.turns.state()["queue"], [])

    def test_a_turn_in_use_stays_however_long_it_is_silent(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.now = 600.0
        self.assertEqual(self.turns.state()["queue"][0]["id"], voice["id"])
        self.held = []
        self.turns.done(voice["id"])
        self.assertEqual(self.turns.typical["voice"], 600.0)

    def test_a_wait_is_counted_from_how_long_each_service_held_the_card(self) -> None:
        voice = self.turns.ask("voice")
        self.now = 12.0
        self.turns.done(voice["id"])
        self.held = [99]
        self.turns.ask("voice")
        router = self.turns.ask("router")
        self.assertEqual(router["waitMs"], 22000)

    def test_a_turn_that_gives_way_is_told_to_while_an_occupant_above_it_waits_or_a_claim_stands(self) -> None:
        router = self.turns.ask("router", gives_way_s=6.0)
        self.assertFalse(router["giveWay"])
        self.held = [99]
        alike = self.turns.ask("router")
        self.assertFalse(self.turns.again(router["id"])["giveWay"])
        self.turns.done(alike["id"])
        voice = self.turns.ask("voice")
        self.assertEqual((voice["turn"], voice["waitMs"]), (False, 6000))
        told = self.turns.again(router["id"])
        self.assertEqual((told["turn"], told["giveWay"], told["giveWayFor"]), (True, True, "voice"))
        self.held = []
        self.turns.done(router["id"])
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        self.turns.done(voice["id"])
        held_to_its_end = self.turns.ask("router")
        self.assertTrue(held_to_its_end["turn"])
        self.claim = "tester"
        self.assertFalse(self.turns.again(held_to_its_end["id"])["giveWay"])
        self.turns.done(held_to_its_end["id"])
        self.claim = None
        giving = self.turns.ask("router", gives_way_s=6.0)
        self.assertTrue(giving["turn"])
        self.claim = "tester"
        self.assertEqual(self.turns.again(giving["id"])["giveWayFor"], "tester")

    def test_a_resting_turn_gives_way_to_any_occupant_that_asks_whatever_its_rank(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        rests = self.turns.again(voice["id"], rest=True)
        self.assertEqual((rests["turn"], rests["resting"], rests["giveWay"]), (True, True, False))
        self.assertFalse(self.turns.state()["busy"])
        # router stands below voice here, and a resting voice gives way to it all the same.
        router = self.turns.ask("router")
        self.assertEqual((router["turn"], router["waitMs"]), (False, 1000))
        told = self.turns.again(voice["id"])
        self.assertEqual((told["resting"], told["giveWay"], told["giveWayFor"]), (True, True, "router"))
        self.assertTrue(self.turns.state()["busy"])
        self.held = []
        self.turns.done(voice["id"])
        self.assertTrue(self.turns.again(router["id"])["turn"])

    def test_a_resting_turn_gives_way_to_a_process_waiting_for_the_lock(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.turns.again(voice["id"], rest=True)
        self.assertFalse(self.turns.again(voice["id"])["giveWay"])
        # A wrapper that asks for no turn waits in the kernel's table under the service it declares; a rest
        # gives way to it as to a ticket.
        self.declared[77] = "router"
        self.waiting = [77]
        told = self.turns.again(voice["id"])
        self.assertEqual((told["resting"], told["giveWay"], told["giveWayFor"]), (True, True, "router"))
        # A process of the resting service itself is not another occupant, and one with no place is nobody.
        self.declared[77] = "voice"
        self.assertFalse(self.turns.again(voice["id"])["giveWay"])
        self.declared[77] = "stranger"
        self.assertFalse(self.turns.again(voice["id"])["giveWay"])
        # A turn in use is not idle and is not told to let go for a process that asks for no turn.
        self.held = []
        self.waiting = []
        self.turns.done(voice["id"])
        busy = self.turns.ask("router", gives_way_s=6.0)
        self.held = [99]
        self.declared[77] = "voice"
        self.waiting = [77]
        self.assertFalse(self.turns.again(busy["id"])["giveWay"])

    def test_a_resting_turn_gives_way_to_a_claim(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.turns.again(voice["id"], rest=True)
        self.claim = "tester"
        self.assertEqual(self.turns.again(voice["id"])["giveWayFor"], "tester")

    def test_a_request_while_resting_carries_on_where_it_stands_first_however_long_after(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.now = 2.0
        self.turns.again(voice["id"], rest=True)
        self.now = 50.0
        self.turns.ask("router")
        kept = self.turns.again(voice["id"], next_waited_s=0.0)
        self.assertEqual((kept["keep"], kept["resting"], kept["giveWay"]), (True, False, False))
        self.now = 3600.0
        self.assertTrue(self.turns.again(voice["id"], next_waited_s=0.0)["keep"])

    def test_a_rest_is_left_out_of_how_long_a_service_holds_the_card(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.now = 3.0
        self.turns.again(voice["id"], rest=True)
        self.now = 500.0
        self.held = []
        self.turns.done(voice["id"])
        self.assertEqual(self.turns.typical["voice"], 3.0)

    def background(self, service: str) -> dict:
        return self.turns.ask(service, gives_way_s=10.0, background=True)

    def test_a_background_turn_gives_way_to_a_request_or_a_place_of_any_name(self) -> None:
        running = self.background("desktop")
        self.assertTrue(running["turn"] and running["background"])
        self.assertIsNone(running["giveWayFor"])
        request = self.turns.ask("router")
        self.assertEqual(self.turns.again(running["id"])["giveWayFor"], "router")
        self.assertEqual(request["waitMs"], 10000)
        self.turns.done(request["id"])
        self.turns.hand_places([("desktop", 1, 0.0, True)])
        told = self.turns.again(running["id"], next_waited_s=0.0)
        self.assertEqual((told["giveWayFor"], told["keep"]), ("desktop", False))
        self.turns.done(running["id"])
        self.assertEqual(self.turns.typical.get("desktop"), None)
        self.assertFalse(self.background("desktop")["turn"])
        self.assertTrue(self.turns.state()["busy"])

    def test_a_background_ticket_that_came_first_never_ends_a_holders_keep(self) -> None:
        holder = self.turns.ask("voice", gives_way_s=3.0)
        # It is above the holder, which gives way to no background ticket: the wait is a whole hold.
        self.assertEqual(self.background("desktop")["waitMs"], 10000)
        kept = self.turns.again(holder["id"], next_waited_s=0.0)
        self.assertEqual((kept["keep"], kept["giveWay"]), (True, False))
        request = self.turns.ask("router")
        self.assertEqual([one["serviceName"] for one in self.turns.state()["queue"]], ["voice", "router", "desktop"])
        self.turns.done(holder["id"])
        self.assertTrue(self.turns.again(request["id"])["turn"])

    def test_a_resting_turn_gives_way_to_a_background_ticket_unless_its_service_is_seated(self) -> None:
        holder = self.turns.ask("voice")
        self.turns.again(holder["id"], rest=True)
        waiting = self.background("voice")
        self.assertEqual(self.turns.again(holder["id"])["giveWayFor"], "voice")
        self.turns.hand_places([("voice", 1, 0.0, True)])
        self.assertFalse(self.turns.again(holder["id"])["giveWay"])
        # A seated service's ticket to rest passes the background ticket its place holds back.
        self.turns.done(holder["id"])
        self.assertTrue(self.turns.ask("voice", rest=True)["turn"])
        self.assertFalse(self.turns.again(waiting["id"])["turn"])

    def test_a_ticket_asked_only_to_rest_waits_behind_every_request_and_makes_nobody_give_way(self) -> None:
        router = self.turns.ask("router", gives_way_s=6.0)
        self.held = [99]
        voice = self.turns.ask("voice", rest=True)
        self.assertFalse(voice["turn"])
        self.assertFalse(self.turns.again(router["id"])["giveWay"])
        self.assertTrue(self.turns.again(router["id"], next_waited_s=0.0)["keep"])
        self.assertTrue(self.turns.state()["busy"])
        later = self.turns.ask("router")
        self.assertEqual([one["id"] for one in self.turns.state()["queue"]],
                         [router["id"], later["id"], voice["id"]])
        self.held = []
        self.turns.done(router["id"])
        self.assertFalse(self.turns.again(voice["id"])["turn"])
        self.assertTrue(self.turns.again(later["id"])["turn"])
        self.turns.done(later["id"])
        back = self.turns.again(voice["id"])
        self.assertEqual((back["turn"], back["resting"]), (True, True))
        self.held = [99]
        self.assertFalse(self.turns.state()["busy"])
        self.turns.ask("router")
        self.assertEqual(self.turns.again(voice["id"])["giveWayFor"], "router")

    def test_occupants_of_one_rank_wait_their_turn_by_arrival_and_are_never_ended_for_each_other(self) -> None:
        self.occupants.path.write_text("song=voice router\n")
        self.occupants.read()
        song = self.turns.ask("song")
        self.assertTrue(song["turn"])
        self.held = [99]
        self.now = 1.0
        voice = self.turns.ask("voice")
        self.assertEqual((voice["turn"], voice["position"]), (False, 2))
        # Neither stands above the other: a turn held to its end is never told to give way for the other.
        self.assertFalse(self.turns.again(song["id"])["giveWay"])
        self.now = 2.0
        later_song = self.turns.ask("song")
        self.assertEqual([one["serviceName"] for one in self.turns.state()["queue"]], ["song", "voice", "song"])
        self.assertEqual(self.turns.state()["ranks"], [["tester"], ["song", "voice"], ["router"]])
        self.held = []
        self.turns.done(song["id"])
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        self.assertFalse(self.turns.again(later_song["id"])["turn"])
        self.held = [99]
        self.now = 3.0
        # The voice's next line arrived after the song's waiting piece: the card goes to the song.
        self.assertFalse(self.turns.again(voice["id"], next_waited_s=0.5)["keep"])
        self.assertTrue(self.turns.again(voice["id"], next_waited_s=1.5)["keep"])

    def one_rank(self) -> None:
        """song and voice at one rank."""
        self.occupants.path.write_text("song=voice router\n")
        self.occupants.read()

    def test_one_rank_takes_the_card_in_arrival_order_however_long_a_turn_is_used(self) -> None:
        self.one_rank()
        song = self.turns.ask("song", gives_way_s=6.0)
        self.held = [99]
        self.now = 1.0
        voice = self.turns.ask("voice")
        # An hour on: the song's next request arrived before the voice's, so the song carries on, and a turn
        # that may let go in the middle of its work is never told to for one of its rank.
        self.now = 3600.0
        told = self.turns.again(song["id"], next_waited_s=3600.0)
        self.assertEqual((told["keep"], told["giveWay"]), (True, False))
        # Its next request arrived after the voice's: the turn passes at this boundary, and only here.
        told = self.turns.again(song["id"], next_waited_s=0.0)
        self.assertEqual((told["keep"], told["giveWay"]), (False, False))
        self.assertEqual(self.turns.passes_to(song["id"]), "voice")
        self.held = []
        self.turns.done(song["id"])
        self.assertTrue(self.turns.again(voice["id"])["turn"])

    def test_no_time_passes_a_turn_to_its_rank_but_a_rest_or_the_ticket_given_back_does(self) -> None:
        self.one_rank()
        holder = self.turns.ask("song", gives_way_s=6.0)
        self.held = [99]
        waiter = self.turns.ask("voice", waited_s=50.0)
        for second in range(1, 1001):
            self.now = float(second)
            self.assertFalse(self.turns.again(waiter["id"])["turn"])
            # Each of the holder's next requests arrived before the waiter's.
            told = self.turns.again(holder["id"], next_waited_s=self.now + 100.0)
            self.assertEqual((told["keep"], told["giveWay"]), (True, False))
        # Nothing left to serve: the rest gives way to the waiter of its rank.
        told = self.turns.again(holder["id"], rest=True)
        self.assertEqual((told["giveWay"], told["giveWayFor"]), (True, "voice"))
        self.assertIsNone(self.turns.passes_to(holder["id"]))
        self.held = []
        self.turns.done(holder["id"])
        self.assertTrue(self.turns.again(waiter["id"])["turn"])

    def test_a_request_of_one_tier_that_arrived_first_comes_first_whoever_holds_the_card(self) -> None:
        self.one_rank()
        song = self.turns.ask("song")
        self.held = [99]
        self.now = 1.0
        voice = self.turns.ask("voice")
        self.now = 2.0
        self.assertFalse(self.turns.again(song["id"], next_waited_s=0.0)["keep"])
        self.held = []
        self.turns.done(song["id"])
        self.assertTrue(self.turns.again(voice["id"])["turn"])
        # The song comes back for the request it held before the voice's next one: it stands before it in line,
        # and the voice lets go at its boundary for it, never in the middle of its request.
        self.held = [99]
        self.now = 3.0
        self.turns.ask("song", waited_s=2.5)
        self.assertFalse(self.turns.again(voice["id"])["giveWay"])
        self.assertEqual(self.turns.passes_to(voice["id"]), "song")
        self.assertTrue(self.turns.again(voice["id"], next_waited_s=2.8)["keep"])
        self.assertFalse(self.turns.again(voice["id"], next_waited_s=0.0)["keep"])

    def test_a_lower_tier_still_takes_the_card_from_a_turn_in_use(self) -> None:
        tiers = {"tester": 0.0, "trainer": 0.5, "song": 2.0, "voice": 2.0}
        self.occupants.tiers = lambda: tiers
        self.occupants.path.write_text("song=voice trainer\n")
        self.assertTrue(self.occupants.read())
        song = self.turns.ask("song", gives_way_s=6.0)
        self.held = [99]
        self.now = 1.0
        self.turns.ask("voice")
        self.assertFalse(self.turns.again(song["id"])["giveWay"])
        self.turns.ask("trainer")
        told = self.turns.again(song["id"])
        self.assertEqual((told["giveWay"], told["giveWayFor"]), (True, "trainer"))
        self.assertFalse(self.turns.again(song["id"], next_waited_s=100.0)["keep"])

    def test_tiers_make_the_ranks_a_lower_tier_waited_for_and_given_way_to(self) -> None:
        tiers = {"tester": 0.0, "trainer": 0.5, "voice": 1.0, "song": 2.0, "router": 2.0}
        self.occupants.tiers = lambda: tiers
        self.occupants.path.write_text("song=voice router trainer\n")
        self.assertTrue(self.occupants.read())
        self.assertEqual(self.occupants.order, ["tester", "trainer", "voice", "router=song"])
        self.assertEqual(self.turns.state()["tiers"], tiers)
        song = self.turns.ask("song", gives_way_s=6.0)
        self.held = [99]
        self.now = 1.0
        router = self.turns.ask("router", waited_s=5.0)
        voice = self.turns.ask("voice")
        trainer = self.turns.ask("trainer")
        # The line by tier, then by when each request arrived.
        self.assertEqual([one["serviceName"] for one in self.turns.state()["queue"]], ["song", "trainer", "voice", "router"])
        self.assertEqual(self.turns.again(song["id"])["giveWayFor"], "trainer")
        self.held = []
        self.turns.done(song["id"])
        self.assertTrue(self.turns.again(trainer["id"])["turn"])
        # Tier 1 waits while tier 0.5 runs, and a turn of tier 0.5 never gives way to it.
        self.held = [99]
        self.assertFalse(self.turns.again(voice["id"])["turn"])
        self.assertFalse(self.turns.again(trainer["id"], next_waited_s=0.0)["giveWay"])
        self.assertTrue(self.turns.again(trainer["id"], next_waited_s=0.0)["keep"])
        self.assertFalse(self.turns.again(router["id"])["turn"])

    def test_a_star_takes_every_declared_service_by_its_tier_and_rules_without_tiers_keep_the_files_order(self) -> None:
        tiers: dict[str, float] = {}
        self.occupants.tiers = lambda: tiers
        self.occupants.path.write_text("desktop router *\n")
        self.occupants.read()
        self.assertEqual(self.occupants.order, ["tester", "desktop", "router", "*"])
        tiers.update({"tester": 0.0, "trainer": 0.5, "voice": 1.0, "router": 2.0})
        self.assertTrue(self.occupants.read())
        # The desktop stands at nought; the claimant first, and never taken in by the star.
        self.assertEqual(self.occupants.order, ["tester", "desktop", "trainer", "voice", "router", "*"])
        self.assertEqual(self.occupants.rank("unnamed"), 5)

    def test_tiers_are_read_off_the_rules_and_an_entry_not_understood_is_passed_over(self) -> None:
        rules = {"tiers": {"runner": 0, "trainer": 0.5, "odd": "low", "flag": True, "below": -1}}
        self.assertEqual(units.tiers_of(rules), {"runner": 0.0, "trainer": 0.5})
        self.assertEqual(units.tiers_of({"tiers": []}), {})
        self.assertEqual(units.tiers_of(None), {})

    def test_a_ticket_stands_by_its_requests_arrival(self) -> None:
        self.held = [99]
        router_late = self.turns.ask("router")
        self.now = 5.0
        router_early = self.turns.ask("router", waited_s=8.0)
        self.assertEqual([one["id"] for one in self.turns.state()["queue"]], [router_early["id"], router_late["id"]])

    def test_a_holder_with_nobody_waiting_keeps_the_card(self) -> None:
        router = self.turns.ask("router")
        self.held = [99]
        self.now = 60.0
        self.assertTrue(self.turns.again(router["id"], next_waited_s=0.0)["keep"])

    def test_a_holder_lets_go_for_an_occupant_above_it_waiting(self) -> None:
        # The order here is desktop, voice, router: voice stands above router.
        router = self.turns.ask("router")
        self.held = [99]
        self.turns.ask("voice")
        self.assertFalse(self.turns.again(router["id"], next_waited_s=5.0)["keep"])

    def test_a_holder_above_the_waiter_carries_on_for_as_long_as_it_has_requests(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.turns.ask("router")
        self.now = 3600.0
        self.assertTrue(self.turns.again(voice["id"], next_waited_s=0.0)["keep"])

    def test_a_holder_lets_go_where_its_own_rank_asked_first_or_a_claim_stands(self) -> None:
        voice = self.turns.ask("voice")
        self.held = [99]
        self.now = 3.0
        self.turns.ask("voice", waited_s=2.0)
        # The other request arrived at 1.0; this holder's next has waited one second, arriving at 2.0.
        self.assertFalse(self.turns.again(voice["id"], next_waited_s=1.0)["keep"])
        self.assertTrue(self.turns.again(voice["id"], next_waited_s=2.5)["keep"])
        self.claim = "tester"
        self.assertFalse(self.turns.again(voice["id"], next_waited_s=2.5)["keep"])

    def test_a_held_answer_goes_out_the_moment_the_holder_gives_its_ticket_back(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        looked = threading.Event()
        # a held answer asks whether its asker left only while it holds: once asked, it is held
        gone = lambda: looked.set() or False  # noqa: E731
        router = self.turns.ask("router")
        self.held = [99]
        answered: list[dict] = []

        def waiter() -> None:
            answered.append(self.turns.ask("voice", wait_s=10.0, gone=gone))

        waiting = threading.Thread(target=waiter)
        started = time.monotonic()
        waiting.start()
        self.assertTrue(looked.wait(5), "the answer was never held")
        self.assertEqual(answered, [])
        self.held = []
        self.turns.done(router["id"])
        waiting.join(5.0)
        self.assertTrue(answered and answered[0]["turn"])
        self.assertLess(time.monotonic() - started, 2.0)

    def test_a_held_answer_finds_a_lock_freed_with_no_ticket_given_back(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        looked = threading.Event()
        # a held answer asks whether its asker left only while it holds: once asked, it is held
        gone = lambda: looked.set() or False  # noqa: E731
        self.held = [99]
        answered: list[dict] = []
        waiting = threading.Thread(target=lambda: answered.append(self.turns.ask("voice", wait_s=10.0, gone=gone)))
        waiting.start()
        self.assertTrue(looked.wait(5), "the answer was never held")
        self.held = []
        waiting.join(5.0)
        self.assertTrue(answered and answered[0]["turn"])

    def test_a_ticket_given_back_while_its_answer_is_held_open_is_answered_as_gone(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        looked = threading.Event()
        # a held answer asks whether its asker left only while it holds: once asked, it is held
        gone = lambda: looked.set() or False  # noqa: E731
        self.held = [99]
        voice = self.turns.ask("voice")
        answered: list = []
        waiting = threading.Thread(target=lambda: answered.append(self.turns.again(voice["id"], wait_s=10.0, gone=gone)))
        waiting.start()
        self.assertTrue(looked.wait(5), "the answer was never held")
        self.turns.done(voice["id"])
        waiting.join(5.0)
        self.assertEqual(answered, [None])

    def test_a_held_answer_comes_back_on_hold_once_its_wait_passes(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        self.held = [99]
        started = time.monotonic()
        answered = self.turns.ask("voice", wait_s=0.3)
        self.assertFalse(answered["turn"])
        self.assertGreaterEqual(time.monotonic() - started, 0.25)

    def test_the_api_answers_the_turn_with_201_a_wait_with_202_and_every_refusal_with_its_code(self) -> None:
        server = serve(self, hold_api.turns_handler(self.turns))
        url = f"http://127.0.0.1:{server.server_address[1]}"

        def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict, dict]:
            data = None if body is None else json.dumps(body).encode()
            asked = urllib.request.Request(url + path, data=data, method=method)
            try:
                with urllib.request.urlopen(asked) as answer:
                    text = answer.read()
                    return answer.status, dict(answer.headers), json.loads(text) if text else {}
            except urllib.error.HTTPError as refused:
                return refused.code, dict(refused.headers), json.loads(refused.read() or b"{}")

        def refused(answered: tuple[int, dict, dict]) -> tuple[int, str]:
            status, _, body = answered
            self.assertEqual(set(body), {"code", "error"})
            return status, body["code"]

        self.held = [99]
        status, headers, body = call("POST", "/tickets", {"serviceName": "voice"})
        self.assertEqual((status, body["turn"], body["position"]), (202, False, 1))
        self.assertEqual(headers["retry-after"], str(max(1, -(-body["waitMs"] // 1000))))
        self.held = []
        status, _, body = call("GET", f"/tickets/{body['id']}")
        self.assertEqual((status, body["turn"], body["position"], body["waitMs"]), (200, True, None, None))
        self.assertEqual(call("GET", "/card")[2]["queue"][0]["serviceName"], "voice")
        status, _, kept = call("GET", f"/tickets/{body['id']}?nextWaitedMs=0")
        self.assertEqual((status, kept["keep"]), (200, True))
        status, _, rested = call("PATCH", f"/tickets/{body['id']}", {"resting": True})
        self.assertEqual((status, rested["resting"], rested["inUse"]), (200, True, False))
        self.assertEqual(refused(call("PATCH", f"/tickets/{body['id']}", {"resting": False})), (409, "conflict"))
        self.assertEqual(refused(call("PATCH", f"/tickets/{body['id']}", {"rest": 1})), (400, "bad-request"))
        self.assertEqual(call("DELETE", f"/tickets/{body['id']}")[0], 204)
        self.assertEqual(refused(call("GET", f"/tickets/{body['id']}")), (404, "not-found"))
        self.assertEqual(refused(call("DELETE", f"/tickets/{body['id']}")), (404, "not-found"))
        self.assertEqual(refused(call("GET", "/tickets/soon")), (400, "bad-request"))
        self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "model"})), (422, "no-place"))
        self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "tester", "need": "much"})), (400, "bad-request"))
        status, headers, body = call("POST", "/tickets", {"serviceName": "tester", "need": {"gpus": None, "vramMiB": 8192}, "ref": "t"})
        self.assertEqual((status, body["turn"], "retry-after" in headers), (202, False, True))
        self.assertEqual(call("GET", "/card")[2]["queue"][0]["need"], {"vramMiB": 8192})
        self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "router", "givesWayMs": "soon"})), (400, "bad-request"))
        self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "router", "givesWayMs": 0})), (400, "bad-request"))
        status, _, body = call("POST", "/tickets", {"serviceName": "router", "givesWayMs": 6000})
        self.assertEqual((status, self.turns.tickets[body["id"]].gives_way_s), (202, 6.0))
        self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "router", "rest": "yes"})), (400, "bad-request"))
        status, _, body = call("POST", "/tickets", {"serviceName": "voice", "rest": True})
        self.assertEqual((status, self.turns.tickets[body["id"]].rest), (202, True))
        self.assertTrue(next(one for one in call("GET", "/card")[2]["queue"] if one["id"] == body["id"])["rest"])
        for wrong in ({}, {"givesWayMs": 1, "rest": True}, {"givesWayMs": 1, "need": {"gpus": 1}}):
            self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "router", "background": True, **wrong})),
                             (400, "bad-request"))
        status, _, body = call("POST", "/tickets", {"serviceName": "router", "givesWayMs": 1, "background": True})
        self.assertEqual((status, body["background"]), (202, True))
        self.assertEqual(refused(call("GET", f"/tickets/{body['id']}?waitMs=soon")), (400, "bad-request"))
        for wrong_pid in (0, -1, True, "1", 2**31 - 1):
            self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "voice", "pid": wrong_pid})), (400, "bad-request"))
        for wrong in ({}, {"pid": os.getpid(), "givesWayMs": 1}, {"pid": os.getpid(), "rest": True},
                      {"pid": os.getpid(), "givesWayMs": 1, "background": True}):
            self.assertEqual(refused(call("POST", "/tickets", {"serviceName": "voice", "untilExit": True, **wrong})),
                             (400, "bad-request"))
        status, _, body = call("POST", "/tickets", {"serviceName": "voice", "untilExit": True, "pid": os.getpid()})
        self.assertEqual((status, self.turns.tickets[body["id"]].until_exit), (202, True))
        self.assertEqual(refused(call("GET", "/turns")), (404, "no-route"))

    def test_a_ticket_whose_asker_left_before_its_held_answer_is_given_back(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        server = serve(self, hold_api.turns_handler(self.turns))
        self.held = [99]
        body = b'{"serviceName": "voice", "waitMs": 10000}'
        asker = socket.create_connection(server.server_address)
        asker.sendall(b"POST /tickets HTTP/1.1\r\nhost: card\r\ncontent-type: application/json\r\n"
                      + f"content-length: {len(body)}\r\n\r\n".encode() + body)
        deadline = time.monotonic() + 5
        while not self.turns.tickets and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(len(self.turns.tickets), 1)
        # the asker goes at once, its connection reset rather than closed
        asker.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        asker.close()
        self.held = []
        deadline = time.monotonic() + 5
        while self.turns.tickets and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(self.turns.tickets, {})

    def test_an_asker_that_closes_its_connection_while_the_card_stays_held_gives_its_ticket_back(self) -> None:
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.02))
        server = serve(self, hold_api.turns_handler(self.turns))
        self.held = [99]
        body = b'{"serviceName": "voice", "waitMs": 20000}'
        asker = socket.create_connection(server.server_address)
        asker.sendall(b"POST /tickets HTTP/1.1\r\nhost: card\r\ncontent-type: application/json\r\n"
                      + f"content-length: {len(body)}\r\n\r\n".encode() + body)
        deadline = time.monotonic() + 5
        while not self.turns.tickets and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(len(self.turns.tickets), 1)
        # the asker stops asking and closes its end, the card still held by another
        closed_at = time.monotonic()
        asker.close()
        deadline = time.monotonic() + 5
        while self.turns.tickets and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(self.turns.tickets, {})
        self.assertLess(time.monotonic() - closed_at, 2)


class StandingTest(TurnsFixture, unittest.TestCase):
    """A service that stays on the card until its process ends, and the tickets whose turn never comes."""

    def setUp(self) -> None:
        super().setUp()
        self.occupants.order = ["desktop", "tester", "quick=coder", "speaker=voice", "router"]
        self.listed = frozenset({"speaker", "coder"})
        self.turns.yields_by_process = lambda: self.listed
        self.enterContext(patch.object(hold_queue, "TURN_LOOK_S", 0.01))

    def stands(self, service: str = "speaker") -> None:
        """The service's process holds the lock with no ticket in line."""
        self.held, self.declared = [99], {99: service}

    def blocked(self, service: str, **asked: object) -> dict | None:
        answered = self.turns.ask(service, **asked)
        self.turns.done(answered["id"])
        return answered["blockedBy"]

    def test_a_background_ticket_hears_at_once_that_the_service_holding_the_lock_stands(self) -> None:
        self.stands()
        looks: list[None] = []
        answered = self.turns.ask("router", background=True, gives_way_s=10.0, wait_s=5.0,
                                  gone=lambda: bool(looks.append(None)))
        self.assertEqual(answered["blockedBy"], {"serviceName": "speaker", "askAs": ["quick", "voice"]})
        self.assertEqual(looks, [])
        self.assertEqual(self.turns.state()["standing"], "speaker")

    def test_the_same_name_and_a_later_tier_are_blocked_an_earlier_and_the_same_tier_are_not(self) -> None:
        self.stands()
        # Another process asking under the standing service's own name.
        self.turns.started = {5: 1}.get
        self.assertIsNotNone(self.blocked("speaker", process=hold_queue.Process(5, 1)))
        self.assertIsNotNone(self.blocked("router"))
        self.assertIsNone(self.blocked("quick"))
        self.assertIsNone(self.blocked("voice"))
        # Asked in the background under its own name, it is another's asking: the service still stands.
        self.assertIsNotNone(self.blocked("speaker", background=True, gives_way_s=10.0))

    def test_a_service_no_tier_names_is_compared_at_the_default_tier(self) -> None:
        self.occupants.order = ["speaker", "*"]
        self.occupants.tiered = {"speaker": 2.0}
        self.stands()
        self.assertIsNone(self.blocked("bench"))

    def test_the_holders_own_ticket_in_line_means_the_service_does_not_stand(self) -> None:
        self.stands()
        self.turns.started = {99: 1, 5: 1}.get
        self.turns.ask("speaker", process=hold_queue.Process(5, 1))
        self.assertEqual(self.turns.state()["standing"], "speaker")
        self.turns.ask("speaker", process=hold_queue.Process(99, 1))
        self.assertIsNone(self.turns.state()["standing"])

    def test_a_turn_stands_only_where_held_until_its_process_ends_and_not_resting(self) -> None:
        for until_exit, stands in ((False, False), (True, True)):
            held = self.turns.ask("speaker", until_exit=until_exit)
            self.assertEqual(self.blocked("router") is not None, stands)
            self.turns.again(held["id"], rest=True)
            self.assertIsNone(self.blocked("router"))
            self.turns.done(held["id"])

    def test_a_rest_ticket_and_a_claimants_are_never_blocked(self) -> None:
        self.stands()
        self.assertIsNone(self.blocked("router", rest=True))
        self.assertIsNone(self.blocked("tester"))

    def test_a_services_own_process_waiting_to_run_is_never_told_its_turn_cannot_come(self) -> None:
        self.stands()
        self.declared[5] = "router"
        self.turns.started = {5: 1}.get
        own = {"process": hold_queue.Process(5, 1)}
        self.assertIsNone(self.blocked("router", **own))
        self.assertIsNone(self.blocked("router", until_exit=True, **own))
        self.assertIsNotNone(self.blocked("router", background=True, gives_way_s=10.0, **own))
        self.declared[5] = "voice"
        self.assertIsNotNone(self.blocked("router", **own))

    def test_the_standing_services_new_process_waits_for_its_previous_one_and_then_has_the_turn(self) -> None:
        self.stands()
        self.declared[5] = "speaker"
        self.turns.started = {5: 1}.get
        waiting = self.turns.ask("speaker", process=hold_queue.Process(5, 1))
        self.assertEqual((waiting["turn"], waiting["blockedBy"]), (False, None))
        self.held = []
        self.assertTrue(self.turns.again(waiting["id"])["turn"])

    def test_an_asked_after_ticket_already_blocked_is_held_open(self) -> None:
        self.stands()
        waiting = self.turns.ask("router")

        def lock_let_go() -> bool:
            self.held = []
            return False

        self.assertTrue(self.turns.again(waiting["id"], wait_s=5.0, gone=lock_let_go)["turn"])

    def test_a_held_answer_comes_back_when_its_ticket_becomes_blocked(self) -> None:
        self.held = [99]
        waiting = self.turns.ask("router")

        def turns_out_to_stand() -> bool:
            self.declared = {99: "speaker"}
            return False

        answered = self.turns.again(waiting["id"], wait_s=5.0, gone=turns_out_to_stand)
        self.assertEqual((answered["turn"], answered["blockedBy"]["serviceName"]), (False, "speaker"))


class PlacesTest(unittest.TestCase):
    """The places of the master's demands in the card's line (docs/node-arbiter.md, 「Places of the master's
    demands」, 「Claimants」), against a stand-in lock and clock."""

    def setUp(self) -> None:
        root = temp_folder(self)
        path = Path(root) / "occupants"
        path.write_text("voice=painter\n")
        self.occupants = occupants_mod.Occupants(path, Path(root) / "log", claimants=lambda: [TESTER])
        self.occupants.read()
        self.now = 0.0
        self.claim: str | None = None
        self.held: list[int] = []
        self.waiting: list[int] = []
        self.declared: dict[int, str] = {}
        self.turns = hold_queue.Turns(self.occupants, Path(root) / ".gpu.lock", lambda: self.claim,
                                holders=lambda lock, mine: self.held, clock=lambda: self.now,
                                claim_holds=lambda: True, waiters=lambda lock, mine: self.waiting,
                                declared=lambda pid: self.declared.get(pid))

    def hand(self, *places: tuple[str, float, bool]) -> None:
        """Places handed as the master hands them: each service, how long its demand has waited, and whether
        it holds the card."""
        self.turns.hand_places([(service, demand, waited, granted)
                                for demand, (service, waited, granted) in enumerate(places, start=1)])

    def test_a_waiting_demand_holds_back_the_requests_that_came_after_it_and_none_that_came_before(self) -> None:
        speaking = self.turns.ask("voice")
        self.assertTrue(speaking["turn"])
        self.held = [99]
        # At 10 s the master hands a drawing demand asked at 5 s.
        self.now = 10.0
        self.hand(("painter", 5.0, False))
        # The voice's next request came at 10 s, after the demand: its turn ends at this boundary. One that came
        # at 2 s, before it, would have been served first.
        self.assertFalse(self.turns.again(speaking["id"], next_waited_s=0.0)["keep"])
        self.assertTrue(self.turns.again(speaking["id"], next_waited_s=8.0)["keep"])
        self.turns.done(speaking["id"])
        self.held = []
        later = self.turns.ask("voice")
        self.assertEqual((later["turn"], later["waitsFor"]), (False, ["painter"]))
        self.assertTrue(self.turns.state()["busy"])
        earlier = self.turns.ask("voice", waited_s=7.0)
        self.assertEqual((earlier["turn"], earlier["waitsFor"]), (True, None))
        self.turns.done(earlier["id"])
        # The places lapse once the master stops handing them, and the line moves on.
        self.now = 10.0 + hold_queue.PLACES_LAPSE_S + 1.0
        self.assertEqual(self.turns.state()["places"], [])
        self.assertTrue(self.turns.again(later["id"])["turn"])

    def ranked(self, order: str) -> None:
        self.occupants.path.write_text(order + "\n")
        self.occupants.read()

    def test_a_seated_service_keeps_the_card_from_a_waiting_demand_of_its_rank_and_takes_it_again_at_once(self) -> None:
        holding = self.turns.ask("voice")
        self.held = [99]
        self.now = 10.0
        self.hand(("voice", 9.0, True), ("painter", 5.0, False))
        self.assertTrue(self.turns.again(holding["id"], next_waited_s=0.0)["keep"])
        self.assertIsNone(self.turns.passes_to(holding["id"]))
        self.assertFalse(self.turns.again(holding["id"], rest=True)["giveWay"])
        self.turns.done(holding["id"])
        self.held = []
        back = self.turns.ask("voice")
        self.assertEqual((back["turn"], back["waitsFor"]), (True, None))

    def test_a_seated_service_stands_ahead_of_an_earlier_request_of_its_rank(self) -> None:
        self.held = [99]
        drawing = self.turns.ask("painter")
        self.now = 5.0
        speaking = self.turns.ask("voice")
        self.hand(("voice", 0.0, True))
        self.assertEqual([one["id"] for one in self.turns.state()["queue"]], [speaking["id"], drawing["id"]])
        self.held = []
        self.assertTrue(self.turns.again(speaking["id"])["turn"])
        self.held = [99]
        self.assertTrue(self.turns.again(speaking["id"], next_waited_s=0.0)["keep"])
        self.assertIsNone(self.turns.passes_to(speaking["id"]))

    def test_an_unseated_holder_lets_go_for_a_seated_service_of_its_rank_that_asked_later(self) -> None:
        drawing = self.turns.ask("painter")
        self.held = [99]
        self.now = 5.0
        self.turns.ask("voice")
        self.hand(("voice", 0.0, True))
        self.assertFalse(self.turns.again(drawing["id"], next_waited_s=5.0)["keep"])
        self.assertEqual(self.turns.passes_to(drawing["id"]), "voice")

    def test_a_seated_rest_gives_way_to_a_higher_rank_another_seated_service_and_a_claim_alone(self) -> None:
        self.ranked("router voice=painter")
        resting = self.turns.ask("voice")
        self.held = [99]
        self.hand(("voice", 0.0, True))
        self.turns.again(resting["id"], rest=True)
        drawing = self.turns.ask("painter")
        self.declared[77] = "painter"
        self.waiting = [77]
        self.assertFalse(self.turns.again(resting["id"])["giveWay"])
        self.hand(("voice", 0.0, True), ("painter", 0.0, True))
        self.assertEqual(self.turns.again(resting["id"])["giveWayFor"], "painter")
        self.turns.done(drawing["id"])
        self.assertEqual(self.turns.again(resting["id"])["giveWayFor"], "painter")
        self.waiting = []
        self.hand(("voice", 0.0, True))
        second = self.turns.ask("voice")
        self.assertEqual(self.turns.again(resting["id"])["giveWayFor"], "voice")
        self.turns.done(second["id"])
        higher = self.turns.ask("router")
        self.assertEqual(self.turns.again(resting["id"])["giveWayFor"], "router")
        self.turns.done(higher["id"])
        self.claim = "tester"
        self.assertEqual(self.turns.again(resting["id"])["giveWayFor"], "tester")

    def test_a_waiting_demand_of_a_higher_rank_waits_for_a_seated_service_until_it_is_no_longer_seated(self) -> None:
        self.ranked("painter voice")
        resting = self.turns.ask("voice")
        self.held = [99]
        self.hand(("voice", 0.0, True), ("painter", 0.0, False))
        self.assertTrue(self.turns.again(resting["id"], next_waited_s=0.0)["keep"])
        self.assertFalse(self.turns.again(resting["id"], rest=True)["giveWay"])
        self.hand(("painter", 0.0, False))
        self.assertEqual(self.turns.again(resting["id"])["giveWayFor"], "painter")

    def test_a_claimants_ticket_waits_behind_the_demands_before_it_for_its_bound_alone(self) -> None:
        self.now = 10.0
        self.hand(("painter", 60.0, True))
        claim = self.turns.ask("tester")
        self.assertEqual((claim["turn"], claim["waitsFor"]), (False, ["painter"]))
        self.assertFalse(self.turns.claim_asked("tester"))
        # Held, it holds back no other occupant's turn.
        voice = self.turns.ask("voice")
        self.assertTrue(voice["turn"])
        self.turns.done(voice["id"])
        # Its claimant's bound passed, it claims, and a ticket asked while its claim stands joins it at once.
        self.now = 10.0 + TESTER.waits_behind_s
        self.assertTrue(self.turns.claim_asked("tester"))
        self.claim = "tester"
        self.assertTrue(self.turns.again(claim["id"])["turn"])
        self.assertTrue(self.turns.ask("tester")["turn"])

    def test_a_place_handed_after_a_claimants_ticket_never_holds_it(self) -> None:
        self.now = 10.0
        claim = self.turns.ask("tester")
        self.hand(("painter", 1.0, False))
        self.assertIsNone(self.turns.again(claim["id"])["waitsFor"])
        self.assertTrue(self.turns.claim_asked("tester"))


class HoldServerTest(unittest.TestCase):
    """The hold API's listener counts the calls in hand: a stop waits for them no longer than the drain
    (docs/api.md, 「A stop」)."""

    def test_a_call_in_hand_is_waited_for_until_the_deadline(self) -> None:
        release = threading.Event()

        class Slow(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                release.wait(10)
                self.send_response(200)
                self.send_header("content-length", "0")
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                pass

        server = serve(self, Slow)
        port = server.server_address[1]
        called = threading.Thread(target=lambda: urllib.request.urlopen(f"http://127.0.0.1:{port}/").read(),
                                  daemon=True)
        called.start()
        deadline = time.monotonic() + 5
        while server.in_hand == 0:
            self.assertLess(time.monotonic(), deadline, "the call never reached the listener")
            time.sleep(0.01)
        server.stop_listening()
        self.assertFalse(server.drain(0.1), "the deadline did not cut the call in hand")
        release.set()
        self.assertTrue(server.drain(5.0), "the call in hand never ended")
        called.join(5.0)


if __name__ == "__main__":
    unittest.main()
