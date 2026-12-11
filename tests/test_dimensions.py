import pandas as pd

from gold import dimensions


def stops():
    return pd.DataFrame(
        {
            "stop_id": ["R01", "R01N", "R01S", "R03", "R03N", "R03S", "R04N", "X1"],
            "stop_name": ["Astoria", "Astoria", "Astoria", "Main", "Main", "Main", "Main", "Other"],
            "stop_lat": 40.0,
            "stop_lon": -73.0,
            "parent_station": ["", "R01", "R01", None, "R03", "R03", "R04", None],
        }
    )


def order():
    return pd.DataFrame({"parent_station": ["R03", "R01"], "position": [0, 1]})


def test_station_has_one_row_per_platform_in_line_order_with_off_pattern_last():
    result = dimensions.station(stops(), order())
    assert list(result["stop_id"]) == ["R03N", "R03S", "R01N", "R01S", "R04N"]
    assert list(result["line_position"].iloc[:4]) == [0, 0, 1, 1]
    assert list(result["on_scheduled_pattern"]) == [True, True, True, True, False]
    assert set(result["direction_label"]) == {"To Astoria", "To Coney Island"}


def test_stations_sharing_a_name_get_a_label_that_tells_them_apart():
    shared = stops().assign(stop_name=["Main"] * 8)
    labels = dimensions.station(shared, order()).drop_duplicates("parent_station")["station_label"]
    assert list(labels) == ["Main (R03)", "Main (R01)", "Main (R04)"]


def test_time_of_day_and_day_type_are_in_display_order():
    assert list(dimensions.time_bucket()["time_bucket"])[0] == "overnight"
    assert list(dimensions.day_type()["label"]) == ["Weekday", "Saturday", "Sunday"]


def test_service_date_adds_the_weekday():
    info = pd.DataFrame(
        {"service_date": ["2026-12-04"], "day_type": ["weekday"], "is_service_change": [True]}
    )
    row = dimensions.service_date(info).iloc[0]
    assert (row["weekday"], row["weekday_number"]) == ("Friday", 5)
