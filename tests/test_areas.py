from zipfile import ZipFile

import pandas as pd
import pytest

from gtfslite import GTFS


@pytest.fixture
def area_feed(tmp_path):
    path = tmp_path / "feed.zip"
    with ZipFile(path, "w") as feed:
        feed.writestr(
            "feed/agency.txt",
            "agency_name,agency_url,agency_timezone\nBus,https://example.org,UTC\n",
        )
        feed.writestr(
            "feed/stops.txt",
            "stop_id,stop_name,stop_lat,stop_lon\n001,A,1,1\n002,B,2,2\n003,C,3,3\n",
        )
        feed.writestr(
            "feed/routes.txt", "route_id,route_short_name,route_type\nR,1,3\nQ,2,3\n"
        )
        feed.writestr("feed/trips.txt", "route_id,service_id,trip_id\nR,S,T\nQ,S,U\n")
        feed.writestr(
            "feed/stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T,09:00:00,09:00:00,001,1\nT,09:10:00,09:10:00,002,2\n"
            "U,09:15:00,09:15:00,001,1\nU,09:25:00,09:25:00,003,2\n",
        )
        feed.writestr(
            "feed/calendar_dates.txt", "service_id,date,exception_type\nS,20240101,1\n"
        )
        feed.writestr("feed/areas.txt", "area_id,area_name\n01,North\n02,South\n")
        feed.writestr(
            "feed/stop_areas.txt", "area_id,stop_id\n01,001\n02,001\n02,002\n"
        )
    return path


def test_area_round_trip(area_feed, tmp_path):
    feed = GTFS.load_zip(area_feed)
    assert feed.areas.to_dict("list") == {
        "area_id": ["01", "02"],
        "area_name": ["North", "South"],
    }
    assert feed.stop_areas.to_dict("list") == {
        "area_id": ["01", "02", "02"],
        "stop_id": ["001", "001", "002"],
    }

    output = tmp_path / "output.zip"
    feed.write_zip(output)
    reloaded = GTFS.load_zip(output)
    pd.testing.assert_frame_equal(reloaded.areas, feed.areas)
    pd.testing.assert_frame_equal(reloaded.stop_areas, feed.stop_areas)


@pytest.mark.parametrize("mode", ["all", "keep_shapes"])
def test_ignore_area_files(area_feed, mode):
    feed = GTFS.load_zip(area_feed, ignore_optional_files=mode)
    assert feed.areas is None
    assert feed.stop_areas is None


def test_write_without_area_files(area_feed, tmp_path):
    output = tmp_path / "required.zip"
    GTFS.load_zip(area_feed).write_zip(output, include_optional=False)
    with ZipFile(output) as archive:
        assert "areas.txt" not in archive.namelist()
        assert "stop_areas.txt" not in archive.namelist()
    feed = GTFS.load_zip(output)
    assert feed.areas is None
    assert feed.stop_areas is None


def test_clean_stops_removes_area_assignments(area_feed):
    feed = GTFS.load_zip(area_feed)
    feed.delete_routes(["R"], clean_stops=True)
    assert feed.stops["stop_id"].tolist() == ["001", "003"]
    assert feed.stop_areas["stop_id"].tolist() == ["001", "001"]
    assert feed.areas["area_id"].tolist() == ["01", "02"]
