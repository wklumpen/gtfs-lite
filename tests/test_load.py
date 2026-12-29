from pandas.testing import assert_frame_equal

from gtfslite import GTFS


class TestLoad:
    def test_loading_by_zipfile(self, feed_zipfile):
        gtfs = GTFS.load_zip(feed_zipfile)
        print(gtfs.summary())

    def test_scheduled_feed(self, scheduled_feed, test_date):
        gtfs = GTFS.load_zip(scheduled_feed)
        summary = gtfs.summary()

        assert summary["total_routes"] == 1
        assert summary["total_stops"] == 2
        assert summary["total_stops_made"] == 4
        assert set(gtfs.date_trips(test_date).trip_id) == {"T1", "T2"}
        assert gtfs.frequencies is None

    def test_frequency_round_trip(self, frequency_feed, tmp_path):
        gtfs = GTFS.load_zip(frequency_feed)
        assert gtfs.frequencies.trip_id.tolist() == ["T1"]
        assert gtfs.frequencies.headway_secs.tolist() == [900]

        output = tmp_path / "round_trip.zip"
        gtfs.write_zip(output)
        reloaded = GTFS.load_zip(output)
        assert_frame_equal(reloaded.frequencies, gtfs.frequencies)

    def test_ignore_frequencies(self, frequency_feed):
        gtfs = GTFS.load_zip(frequency_feed, ignore_optional_files="all")
        assert gtfs.frequencies is None
