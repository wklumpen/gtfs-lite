from datetime import date, time
from zipfile import ZipFile

import pytest


def _write_feed(path, service_date, *, frequencies=False):
    """Write a one-day shuttle feed with two half-hour trips."""
    with ZipFile(path, "w") as feed:
        feed.writestr(
            "agency.txt",
            "agency_name,agency_url,agency_timezone\n"
            "Shuttle,https://example.org,America/Toronto\n",
        )
        feed.writestr(
            "stops.txt",
            "stop_id,stop_name,stop_lat,stop_lon\n"
            "A,Station,43.65,-79.38\n"
            "B,Park,43.70,-79.38\n",
        )
        feed.writestr("routes.txt", "route_id,route_short_name,route_type\nR,1,3\n")
        feed.writestr(
            "calendar_dates.txt",
            f"service_id,date,exception_type\nS,{service_date:%Y%m%d},1\n",
        )
        feed.writestr("trips.txt", "route_id,service_id,trip_id\nR,S,T1\nR,S,T2\n")
        feed.writestr(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,A,1\n"
            "T1,08:30:00,08:30:00,B,2\n"
            "T2,09:00:00,09:00:00,A,1\n"
            "T2,09:30:00,09:30:00,B,2\n",
        )
        if frequencies:
            feed.writestr(
                "frequencies.txt",
                "trip_id,start_time,end_time,headway_secs,exact_times\n"
                "T1,08:00:00,09:00:00,900,0\n",
            )
    return path


@pytest.fixture
def scheduled_feed(tmp_path, test_date):
    """Two scheduled departures at 08:00 and 09:00."""
    return _write_feed(tmp_path / "scheduled.zip", test_date)


@pytest.fixture
def frequency_feed(tmp_path, test_date):
    """Use a 15-minute headway for T1 and keep T2 on its fixed schedule."""
    return _write_feed(tmp_path / "frequency.zip", test_date, frequencies=True)


@pytest.fixture
def feed_zipfile():
    return r"data/bart.zip"


@pytest.fixture
def test_date():
    return date(2022, 10, 2)


@pytest.fixture
def test_date_invalid():
    return date(2020, 10, 2)


@pytest.fixture
def test_timerange():
    return ["00:00:00", "24:00:00"]


@pytest.fixture
def test_stop_ids():
    return [time(0, 0), time(23, 59)]
