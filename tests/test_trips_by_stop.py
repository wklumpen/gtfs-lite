from gtfslite import GTFS


def test_trips_by_stop(scheduled_feed, test_date):
    gtfs = GTFS.load_zip(scheduled_feed)

    # Both trips visit both stops, but each trip should count only once.
    assert gtfs.unique_trip_count_at_stops(["A", "B"], test_date) == 2
    assert gtfs.unique_trip_count_at_stops(["B"], test_date, end_time="08:30:00") == 1
