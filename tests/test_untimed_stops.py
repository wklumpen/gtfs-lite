import unittest
from datetime import date

import pandas as pd

from gtfslite import GTFS


DAY = date(2024, 1, 17)


class UntimedStopsTest(unittest.TestCase):
    def setUp(self):
        # Non-consecutive sequence numbers are ordering keys, not distances.
        times = pd.DataFrame([
            ("a", "end", 90, "24:10:00", "24:12:00"),
            ("a", "x", 11, "", ""),
            ("a", "start", 10, "23:50:00", "23:55:00"),
            ("a", "y", 54, None, None),
            ("b", "x", 1, None, None),
            ("b", "end", 2, "24:10:00", "24:10:00"),
            ("c", "x", 1, "24:00:00", "24:00:00"),
        ], columns=["trip_id", "stop_id", "stop_sequence", "arrival_time",
                    "departure_time"])
        trips = pd.DataFrame({"trip_id": ["a", "b", "c"],
                              "service_id": ["on", "on", "off"]})
        dates = pd.DataFrame({"service_id": ["on"], "date": [DAY],
                              "exception_type": [1]})
        self.feed = GTFS(pd.DataFrame(), pd.DataFrame(), pd.DataFrame(),
                         trips, times, calendar_dates=dates)
        self.count = self.feed.unique_trip_count_at_stops

    def test_all_day_needs_no_times(self):
        self.assertEqual(self.count(["x", "y"], DAY), 2)

    def test_intermediate_stops(self):
        original = self.feed.stop_times.copy()
        self.assertEqual(self.count(["x"], DAY, "24:00", "24:00"), 1)
        self.assertEqual(self.count(["y"], DAY, "24:05", "24:05",
                                    time_field="departure_time"), 1)
        self.assertEqual(self.count(["x", "y"], DAY, "24:00", "24:05"), 1)
        self.assertEqual(self.count(["y"], DAY, end_time="24:04:59"), 0)
        self.assertEqual(self.count(["x"], DAY, start_time="24:00:01"), 0)
        pd.testing.assert_frame_equal(self.feed.stop_times, original)

    def test_no_extrapolation_or_cross_trip_fill(self):
        self.assertEqual(self.count(["x"], DAY, "00:00", "30:00"), 1)

    def test_known_times_and_empty_selection(self):
        self.assertEqual(self.count(["end"], DAY, "24:10", "24:10"), 2)
        self.assertEqual(self.count(["end"], DAY, "24:10", "24:10",
                                    time_field="departure_time"), 1)
        self.assertEqual(self.count(["missing"], DAY, start_time="05:00"), 0)

    def test_one_time_at_stop(self):
        self.feed.stop_times.loc[1, "departure_time"] = "23:57:00"
        self.assertEqual(self.count(["x"], DAY, "23:57", "23:57"), 1)
        self.assertEqual(self.count(["y"], DAY, "24:03:30", "24:03:30"), 1)

    def test_whitespace_and_missing_end(self):
        self.feed.stop_times.loc[1, "arrival_time"] = "  "
        self.assertEqual(self.count(["x"], DAY, "24:00", "24:00"), 1)
        self.feed.stop_times.loc[0, ["arrival_time", "departure_time"]] = None
        self.assertEqual(self.count(["y"], DAY, start_time="00:00"), 0)

    def test_reversed_times(self):
        self.feed.stop_times.loc[0, "arrival_time"] = "23:40:00"
        self.assertEqual(self.count(["y"], DAY, start_time="00:00"), 0)
