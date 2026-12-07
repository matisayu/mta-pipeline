import io
import zipfile
from datetime import UTC, datetime

import pandas as pd

from silver.schedule import (
    active_service_ids,
    ambiguous_trips,
    attach_schedule,
    dim_stops,
    pick_version,
    previous_day,
    read_schedule,
    schedule_stop_times,
    seconds,
    service_day_info,
    service_day_start,
    shift_trip_code,
)

FILES = {
    "stops": "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
    "R01N,Astoria,40.77,-73.91,,R01\nR01S,Astoria,40.77,-73.91,,R01\n",
    "routes": "route_id,route_long_name\nN,Broadway\nL,Canarsie\n",
    "trips": "route_id,trip_id,service_id,trip_headsign,direction_id,shape_id\n"
    "N,AFA26GEN-N058-Weekday-00_000600_N..S20R,WKD,Coney,1,N..S20R\n"
    "N,BFA26GEN-N058-Saturday-00_000600_N..S20R,SAT,Coney,1,N..S20R\n"
    "N,AFA26GEN-N058-Weekday-00_233000_N..N20R,WKD,Astoria,0,N..N20R\n"
    "L,AFA26GEN-L058-Weekday-00_000600_L..N01R,WKD,8 Av,0,L..N01R\n",
    "stop_times": "trip_id,stop_id,arrival_time,departure_time,stop_sequence\n"
    "AFA26GEN-N058-Weekday-00_000600_N..S20R,R01S,00:06:00,00:06:30,1\n"
    "AFA26GEN-N058-Weekday-00_000600_N..S20R,R02S,00:09:00,00:09:00,2\n"
    "BFA26GEN-N058-Saturday-00_000600_N..S20R,R01S,00:06:00,00:06:00,1\n"
    "AFA26GEN-N058-Weekday-00_233000_N..N20R,R03N,24:10:00,24:10:30,1\n"
    "AFA26GEN-L058-Weekday-00_000600_L..N01R,L01N,00:06:00,00:06:00,1\n",
    "calendar": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
    "start_date,end_date\n"
    "WKD,1,1,1,1,1,0,0,20261101,20270515\n"
    "SAT,0,0,0,0,0,1,0,20261101,20270515\n",
    "calendar_dates": "service_id,date,exception_type\nWKD,20261126,2\nSAT,20261126,1\n",
    "feed_info": "feed_publisher_name,feed_version\nMTA,fall-2026-pick\n",
}


def make_zip(files=FILES) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in files.items():
            archive.writestr(f"{name}.txt", text)
    return buffer.getvalue()


def tables():
    return read_schedule(make_zip())


def test_reads_only_the_requested_routes():
    loaded = tables()
    assert set(loaded["trips"]["route_id"]) == {"N"}
    assert set(loaded["stop_times"]["stop_id"]) == {"R01S", "R02S", "R03N"}
    assert loaded["feed_version"] == "fall-2026-pick"


def test_rt_trip_id_is_the_part_after_the_schedule_prefix():
    ids = set(tables()["trips"]["rt_trip_id"])
    assert ids == {"000600_N..S20R", "233000_N..N20R"}


def test_weekday_pattern_and_date_bounds():
    loaded = tables()
    cal, exc = loaded["calendar"], loaded["calendar_dates"]
    assert active_service_ids(cal, exc, "2026-11-27") == {"WKD"}
    assert active_service_ids(cal, exc, "2026-11-28") == {"SAT"}
    assert active_service_ids(cal, exc, "2026-10-30") == set()


def test_date_exceptions_add_and_remove_services():
    loaded = tables()
    assert active_service_ids(loaded["calendar"], loaded["calendar_dates"], "2026-11-26") == {"SAT"}


def test_service_day_start_is_midnight_in_winter():
    assert service_day_start("2026-11-27") == int(datetime(2026, 11, 27, 5, tzinfo=UTC).timestamp())


def test_service_day_start_shifts_on_the_spring_forward_day():
    assert service_day_start("2027-03-14") == int(datetime(2027, 3, 14, 4, tzinfo=UTC).timestamp())


def test_seconds_allows_hours_past_24():
    assert list(seconds(pd.Series(["00:06:00", "24:10:30"]))) == [360, 87030]


def test_schedule_rows_only_include_trips_running_that_day():
    schedule = schedule_stop_times(tables(), "2026-11-27")
    assert set(schedule["static_trip_id"]) == {
        "AFA26GEN-N058-Weekday-00_000600_N..S20R",
        "AFA26GEN-N058-Weekday-00_233000_N..N20R",
    }
    assert set(schedule["schedule_version"]) == {"fall-2026-pick"}


def test_scheduled_times_are_utc_and_can_pass_midnight():
    schedule = schedule_stop_times(tables(), "2026-11-27").set_index(["rt_trip_id", "stop_id"])
    start = service_day_start("2026-11-27")
    assert schedule.loc[("000600_N..S20R", "R01S"), "scheduled_arrival_ts"] == start + 360
    assert schedule.loc[("000600_N..S20R", "R01S"), "scheduled_departure_ts"] == start + 390
    assert schedule.loc[("233000_N..N20R", "R03N"), "scheduled_arrival_ts"] == start + 87000


def test_a_real_time_trip_id_matches_one_scheduled_trip_per_day():
    schedule = schedule_stop_times(tables(), "2026-11-27")
    assert ambiguous_trips(schedule).empty


def test_two_active_trips_with_the_same_real_time_id_are_flagged():
    files = dict(FILES)
    files["trips"] += "N,CFA26GEN-N058-Weekday-00_000600_N..S20R,WKD,Coney,1,N..S20R\n"
    files["stop_times"] += "CFA26GEN-N058-Weekday-00_000600_N..S20R,R01S,00:06:00,00:06:00,1\n"
    schedule = schedule_stop_times(read_schedule(make_zip(files)), "2026-11-27")
    flagged = ambiguous_trips(schedule)
    assert list(flagged["rt_trip_id"]) == ["000600_N..S20R"]
    assert list(flagged["candidates"]) == [2]


def test_dim_stops_has_typed_coordinates_and_parent_station():
    stops = dim_stops(tables())
    assert list(stops.columns) == ["stop_id", "stop_name", "stop_lat", "stop_lon", "parent_station"]
    assert stops["stop_lat"].dtype == float
    assert set(stops["parent_station"]) == {"R01"}


def with_overnight_trip() -> dict:
    """Adds a Thursday trip that runs past midnight (SAT is active on 2026-11-26)."""
    files = dict(FILES)
    files["trips"] += "N,BFA26GEN-N058-Saturday-00_144600_N..N20R,SAT,Astoria,0,N..N20R\n"
    files["stop_times"] += "BFA26GEN-N058-Saturday-00_144600_N..N20R,R03N,24:06:00,24:06:00,1\n"
    return files


def arrival(trip, stop, actual, day="2026-11-27"):
    return {"start_date": day, "trip_id": trip, "stop_id": stop, "actual_arrival_ts": actual}


def test_shift_trip_code_adds_24_hours_to_the_origin_code():
    assert shift_trip_code("000600_N..S20R") == "144600_N..S20R"
    assert shift_trip_code("002100_Q..S39R") == "146100_Q..S39R"


def test_pick_version_takes_the_latest_fetched_before_the_service_day_ended():
    versions = [
        ("2026-11-26T10:00:00+00:00", "a"),
        ("2026-11-27T23:00:00+00:00", "b"),
        ("2026-11-29T01:00:00+00:00", "c"),
    ]
    assert pick_version(versions, "2026-11-27") == "b"
    assert pick_version(versions, "2026-11-26") == "a"
    assert pick_version(versions, "2026-11-25") is None


def test_attach_schedule_matches_same_day_trips_and_computes_adherence():
    tables = read_schedule(make_zip())
    start = service_day_start("2026-11-27")
    arrivals = pd.DataFrame([arrival("000600_N..S20R", "R01S", start + 400)])
    result = attach_schedule(arrivals, tables)
    assert result.loc[0, "match_kind"] == "same_day"
    assert result.loc[0, "scheduled_arrival_ts"] == start + 360
    assert result.loc[0, "adherence_s"] == 40
    assert result.loc[0, "schedule_version"] == "fall-2026-pick"


def test_attach_schedule_finds_trips_after_midnight_on_the_previous_day():
    tables = read_schedule(make_zip(with_overnight_trip()))
    scheduled = service_day_start("2026-11-26") + 24 * 3600 + 360
    arrivals = pd.DataFrame([arrival("000600_N..N20R", "R03N", scheduled + 20)])
    result = attach_schedule(arrivals, tables)
    assert result.loc[0, "match_kind"] == "previous_day"
    assert result.loc[0, "service_date"] == "2026-11-26"
    assert result.loc[0, "adherence_s"] == 20


def test_attach_schedule_marks_unknown_trips_and_stops_as_unmatched():
    tables = read_schedule(make_zip())
    start = service_day_start("2026-11-27")
    arrivals = pd.DataFrame(
        [arrival("999999_N..S20R", "R01S", start + 400), arrival("000600_N..S20R", "ZZZ", start)]
    )
    result = attach_schedule(arrivals, tables)
    assert list(result["match_kind"]) == ["unmatched", "unmatched"]
    assert result["adherence_s"].isna().all()


def test_attach_schedule_does_not_guess_between_ambiguous_trips():
    files = dict(FILES)
    files["trips"] += "N,CFA26GEN-N058-Weekday-00_000600_N..S20R,WKD,Coney,1,N..S20R\n"
    files["stop_times"] += "CFA26GEN-N058-Weekday-00_000600_N..S20R,R01S,00:06:00,00:06:00,1\n"
    start = service_day_start("2026-11-27")
    arrivals = pd.DataFrame([arrival("000600_N..S20R", "R01S", start + 400)])
    result = attach_schedule(arrivals, read_schedule(make_zip(files)))
    assert result.loc[0, "match_kind"] == "unmatched"


def test_attach_schedule_keeps_every_arrival_exactly_once():
    tables = read_schedule(make_zip(with_overnight_trip()))
    start = service_day_start("2026-11-27")
    arrivals = pd.DataFrame(
        [
            arrival("000600_N..S20R", "R01S", start + 400),
            arrival("000600_N..S20R", "R02S", start + 560),
            arrival("000600_N..N20R", "R03N", start),
            arrival("999999_N..S20R", "R01S", start),
        ]
    )
    assert len(attach_schedule(arrivals, tables)) == len(arrivals)


def calendar_tables(active_ids: list[str]) -> dict:
    calendar = pd.DataFrame(
        {
            "service_id": ["Weekday", "Saturday", "Sunday"],
            "monday": ["1", "0", "0"],
            "tuesday": ["1", "0", "0"],
            "wednesday": ["1", "0", "0"],
            "thursday": ["1", "0", "0"],
            "friday": ["1", "0", "0"],
            "saturday": ["0", "1", "0"],
            "sunday": ["0", "0", "1"],
            "start_date": "20260101",
            "end_date": "20271231",
        }
    )
    dates = pd.DataFrame({"service_id": active_ids, "date": "20261126", "exception_type": "1"})
    removed = pd.DataFrame(
        {"service_id": ["Weekday"], "date": ["20261126"], "exception_type": ["2"]}
    )
    return {"calendar": calendar, "calendar_dates": pd.concat([dates, removed])}


def test_previous_day():
    assert previous_day("2026-03-01") == "2026-02-28"


def test_a_normal_weekday_is_a_weekday_without_a_service_change():
    info = service_day_info(calendar_tables([]), "2026-11-25")
    assert info["day_type"] == "weekday"
    assert not info["is_service_change"]


def test_a_holiday_running_sunday_service_is_a_sunday_day_type():
    info = service_day_info(calendar_tables(["Sunday"]), "2026-11-26")
    assert info["day_type"] == "sunday"
    assert info["service_pattern"] == "Sunday"


def test_supplement_services_flag_a_service_change():
    info = service_day_info(calendar_tables(["Sunday", "L0S3"]), "2026-11-26")
    assert info["is_service_change"]
    assert info["day_type"] == "sunday"


def test_conflicting_base_services_are_called_mixed():
    info = service_day_info(calendar_tables(["Sunday", "Saturday"]), "2026-11-26")
    assert info["day_type"] == "mixed"


def test_attach_schedule_matches_an_id_without_its_path_code():
    tables = read_schedule(make_zip())
    start = service_day_start("2026-11-27")
    arrivals = pd.DataFrame([arrival("000600_N..S", "R01S", start + 400)])
    result = attach_schedule(arrivals, tables)
    assert result.loc[0, "match_kind"] == "path_omitted"
    assert result.loc[0, "scheduled_arrival_ts"] == start + 360
