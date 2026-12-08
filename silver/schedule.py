"""Parse a static GTFS zip into the schedule tables and match real-time trips to scheduled trips."""

import io
import re
import zipfile
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

NEW_YORK = ZoneInfo("America/New_York")
ROUTES = ("N", "Q", "R", "W")
WEEKDAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
CHUNK = 500_000
BASE_SERVICE = re.compile(r"^(Weekday|Saturday|Sunday)")
CHANGE_SERVICE = re.compile(r"^L\d+S\d+$")


def read_schedule(payload: bytes, routes: tuple = ROUTES) -> dict:
    """Tables for the given routes. stop_times is filtered while reading to keep memory flat."""
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:

        def read(name, **kwargs):
            with archive.open(f"{name}.txt") as handle:
                return pd.read_csv(handle, dtype=str, encoding="utf-8-sig", **kwargs)

        trips = read("trips")
        trips = trips[trips["route_id"].isin(routes)].copy()
        trips["rt_trip_id"] = trips["trip_id"].str.partition("_")[2]
        wanted = set(trips["trip_id"])
        times = []
        with archive.open("stop_times.txt") as handle:
            for chunk in pd.read_csv(
                handle,
                dtype=str,
                encoding="utf-8-sig",
                usecols=["trip_id", "stop_id", "arrival_time", "departure_time", "stop_sequence"],
                chunksize=CHUNK,
            ):
                times.append(chunk[chunk["trip_id"].isin(wanted)])
        info = read("feed_info")
        return {
            "stops": read("stops"),
            "routes": read("routes"),
            "trips": trips,
            "stop_times": pd.concat(times, ignore_index=True),
            "calendar": read("calendar"),
            "calendar_dates": read("calendar_dates"),
            "feed_version": info["feed_version"].iloc[0] if len(info) else None,
        }


def active_service_ids(calendar: pd.DataFrame, calendar_dates: pd.DataFrame, day: str) -> set:
    """Service ids running on day (YYYY-MM-DD): weekly pattern, then date exceptions."""
    compact = day.replace("-", "")
    weekday = WEEKDAYS[date.fromisoformat(day).weekday()]
    running = calendar[
        (calendar[weekday] == "1")
        & (calendar["start_date"] <= compact)
        & (calendar["end_date"] >= compact)
    ]
    active = set(running["service_id"])
    exceptions = calendar_dates[calendar_dates["date"] == compact]
    active |= set(exceptions.loc[exceptions["exception_type"] == "1", "service_id"])
    active -= set(exceptions.loc[exceptions["exception_type"] == "2", "service_id"])
    return active


def service_day_start(day: str) -> int:
    """GTFS times count from noon minus 12 hours, which differs from midnight on DST days."""
    noon = datetime.fromisoformat(day).replace(hour=12, tzinfo=NEW_YORK)
    return int((noon.astimezone(UTC) - timedelta(hours=12)).timestamp())


def seconds(times: pd.Series) -> pd.Series:
    """HH:MM:SS to seconds. Hours can pass 24."""
    parts = times.str.split(":", expand=True).astype(int)
    return parts[0] * 3600 + parts[1] * 60 + parts[2]


def schedule_stop_times(tables: dict, day: str, version: str | None = None) -> pd.DataFrame:
    """One row per scheduled stop of every trip running on day, with UTC epoch times."""
    active = active_service_ids(tables["calendar"], tables["calendar_dates"], day)
    trips = tables["trips"]
    trips = trips[trips["service_id"].isin(active)][["trip_id", "route_id", "rt_trip_id"]]
    rows = tables["stop_times"].merge(trips, on="trip_id")
    start = service_day_start(day)
    return pd.DataFrame(
        {
            "service_date": day,
            "rt_trip_id": rows["rt_trip_id"],
            "static_trip_id": rows["trip_id"],
            "route_id": rows["route_id"],
            "stop_id": rows["stop_id"],
            "stop_sequence": rows["stop_sequence"].astype(int),
            "scheduled_arrival_ts": start + seconds(rows["arrival_time"]),
            "scheduled_departure_ts": start + seconds(rows["departure_time"]),
            "schedule_version": version or tables.get("feed_version"),
        }
    )


def ambiguous_trips(schedule: pd.DataFrame) -> pd.DataFrame:
    """Real-time trip ids that map to more than one scheduled trip on a service date."""
    trips = schedule[["service_date", "rt_trip_id", "static_trip_id"]].drop_duplicates()
    counts = trips.groupby(["service_date", "rt_trip_id"])["static_trip_id"].nunique()
    return counts[counts > 1].reset_index(name="candidates")


def dim_stops(tables: dict) -> pd.DataFrame:
    stops = tables["stops"]
    return stops[["stop_id", "stop_name", "stop_lat", "stop_lon", "parent_station"]].astype(
        {"stop_lat": float, "stop_lon": float}
    )


def station_order(schedule: pd.DataFrame, route: str) -> list:
    """Parent station ids north to south, merging every southbound pattern."""
    south = schedule[(schedule["route_id"] == route) & schedule["stop_id"].str.endswith("S")]
    south = south.sort_values(["service_date", "static_trip_id", "stop_sequence"])
    patterns = south.groupby(["service_date", "static_trip_id"])["stop_id"].agg(tuple)
    order = []
    # longest first, then each missing stop goes after the one before it
    for pattern in sorted(set(patterns), key=lambda p: (-len(p), p)):
        previous = -1
        for stop in (s[:-1] for s in pattern):
            if stop not in order:
                order.insert(previous + 1, stop)
            previous = order.index(stop)
    return order


def previous_day(day: str) -> str:
    return (date.fromisoformat(day) - timedelta(days=1)).isoformat()


def shift_trip_code(rt_trip_id: str) -> str:
    """A trip after midnight on the previous service day carries its origin code plus 24 hours."""
    code, _, rest = rt_trip_id.partition("_")
    return f"{int(code) + 144000:06d}_{rest}"


def pick_version(versions: list[tuple[str, str]], day: str) -> str | None:
    """Latest (fetched_at_utc, blob name) version fetched before the service day ended."""
    # the MTA drops past dates, so a later version no longer describes the day
    end = service_day_start((date.fromisoformat(day) + timedelta(days=1)).isoformat())
    usable = [(datetime.fromisoformat(f).timestamp(), name) for f, name in versions]
    usable = [(ts, name) for ts, name in usable if ts <= end]
    return max(usable)[1] if usable else None


SCHEDULE_COLUMNS = [
    "static_trip_id",
    "service_date",
    "stop_sequence",
    "scheduled_arrival_ts",
    "scheduled_departure_ts",
    "schedule_version",
]


def usable_schedule(tables: dict, day: str, version: str | None) -> pd.DataFrame:
    """Schedule rows for a day, without real-time ids that match more than one scheduled trip."""
    schedule = schedule_stop_times(tables, day, version)
    bad = ambiguous_trips(schedule)
    if bad.empty:
        return schedule
    flagged = set(bad["rt_trip_id"])
    return schedule[~schedule["rt_trip_id"].isin(flagged)]


def match_without_path(out: pd.DataFrame, schedule: pd.DataFrame) -> None:
    """Some live ids drop the path code. Match them when only one scheduled trip fits."""
    bare = out["static_trip_id"].isna() & out["trip_id"].str.fullmatch(r"\d+_\w+\.\.[NS]")
    if not bare.any():
        return
    prefix = schedule["trip_id"].str.extract(r"^(\d+_\w+\.\.[NS])", expand=False)
    trips = schedule.assign(prefix=prefix)
    fits = trips.groupby("prefix")["static_trip_id"].nunique()
    trips = trips[trips["prefix"].isin(fits[fits == 1].index)]
    probe = out.loc[bare, ["trip_id", "stop_id"]]
    found = probe.merge(
        trips[["prefix", "stop_id"] + SCHEDULE_COLUMNS],
        left_on=["trip_id", "stop_id"],
        right_on=["prefix", "stop_id"],
        how="left",
    )
    found.index = probe.index
    hit = found["static_trip_id"].notna()
    for column in SCHEDULE_COLUMNS:
        out.loc[found.index[hit], column] = found.loc[hit, column]
    out.loc[found.index[hit], "match_kind"] = "path_omitted"


def attach_schedule(
    arrivals: pd.DataFrame, tables: dict, version: str | None = None
) -> pd.DataFrame:
    """Add scheduled times and match_kind, which says how (or whether) a trip matched."""
    # tables is one schedule, or a function giving the schedule for a service date
    for_day = tables if callable(tables) else lambda _: tables
    parts = []
    for day, group in arrivals.groupby("start_date"):
        previous = previous_day(day)
        same = usable_schedule(for_day(day), day, version).rename(columns={"rt_trip_id": "trip_id"})
        before = usable_schedule(for_day(previous), previous, version).rename(
            columns={"rt_trip_id": "shifted"}
        )
        out = group.reset_index(drop=True).merge(
            same[["trip_id", "stop_id"] + SCHEDULE_COLUMNS], on=["trip_id", "stop_id"], how="left"
        )
        out["match_kind"] = out["static_trip_id"].notna().map({True: "same_day", False: None})
        match_without_path(out, same)
        missing = out["static_trip_id"].isna()
        if missing.any():
            probe = out.loc[missing, ["trip_id", "stop_id"]].copy()
            probe["shifted"] = probe["trip_id"].map(shift_trip_code)
            found = probe.merge(
                before[["shifted", "stop_id"] + SCHEDULE_COLUMNS],
                on=["shifted", "stop_id"],
                how="left",
            )
            found.index = probe.index
            hit = found["static_trip_id"].notna()
            for column in SCHEDULE_COLUMNS:
                out.loc[found.index[hit], column] = found.loc[hit, column]
            out.loc[found.index[hit], "match_kind"] = "previous_day"
        out["match_kind"] = out["match_kind"].fillna("unmatched")
        parts.append(out)
    result = pd.concat(parts, ignore_index=True)
    result["adherence_s"] = result["actual_arrival_ts"] - result["scheduled_arrival_ts"]
    return result


def service_day_info(tables: dict, day: str) -> dict:
    """Day type from the schedule actually run (a holiday can run Sunday service)."""
    active = active_service_ids(tables["calendar"], tables["calendar_dates"], day)
    base = {m.group(1).lower() for s in active if (m := BASE_SERVICE.match(s))}
    return {
        "service_date": day,
        "day_type": base.pop() if len(base) == 1 else "mixed",
        "is_service_change": any(CHANGE_SERVICE.match(s) for s in active),
        "service_pattern": ",".join(sorted(active)),
    }
