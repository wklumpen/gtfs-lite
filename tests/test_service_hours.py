import pytest

from gtfslite import GTFS, DateNotValidException


def test_service_hours(feed_zipfile, test_date, test_timerange):
    gtfs = GTFS.load_zip(feed_zipfile)
    gtfs.service_hours(test_date, "10:00:00", "12:00:00")


def test_scheduled_service_hours(scheduled_feed, test_date):
    gtfs = GTFS.load_zip(scheduled_feed)

    # Two scheduled trips of 30 minutes each.
    assert gtfs.service_hours(test_date) == 1
    assert gtfs.service_hours(test_date, "08:00:00", "08:30:00") == 0.5


def test_frequency_service_hours(frequency_feed, test_date):
    gtfs = GTFS.load_zip(frequency_feed)

    # One hour at a 15-minute headway, plus one scheduled trip, all 30 minutes long.
    assert gtfs.service_hours(test_date) == 2.5


def test_service_hours_invalid_date(feed_zipfile, test_date_invalid, test_timerange):
    gtfs = GTFS.load_zip(feed_zipfile)
    with pytest.raises(DateNotValidException):
        gtfs.service_hours(test_date_invalid, test_timerange[0], test_timerange[1])
