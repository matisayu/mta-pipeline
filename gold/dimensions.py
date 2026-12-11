"""Small reference tables for reports: stations, time of day and day type."""

import pandas as pd

from gold.buckets import BUCKET_EDGES, BUCKET_NAMES

TERMINALS = {"N": {"N": "To Astoria", "S": "To Coney Island"}}
DAY_TYPES = ["weekday", "saturday", "sunday"]


def station(stops: pd.DataFrame, order: pd.DataFrame, route: str = "N") -> pd.DataFrame:
    """One row per platform, with its name; platforms off the scheduled pattern sort last."""
    platforms = stops[stops["parent_station"].fillna("") != ""]
    rows = platforms.merge(order, on="parent_station", how="left")
    rows = rows.sort_values(["position", "stop_id"], na_position="last")
    rows = rows.assign(
        direction=rows["stop_id"].str[-1], on_scheduled_pattern=rows["position"].notna()
    )
    rows["direction_label"] = rows["direction"].map(TERMINALS[route])
    stations = rows.drop_duplicates("parent_station")
    shared = stations["stop_name"].duplicated(keep=False)
    labels = stations["stop_name"].where(
        ~shared, stations["stop_name"] + " (" + stations["parent_station"] + ")"
    )
    rows["station_label"] = rows["parent_station"].map(
        dict(zip(stations["parent_station"], labels, strict=True))
    )
    rows = rows.rename(columns={"stop_name": "station_name", "position": "line_position"})
    rows["line_position"] = rows["line_position"].astype("Int64")
    columns = ["stop_id", "station_name", "station_label", "parent_station", "line_position"]
    extra = ["on_scheduled_pattern", "direction", "direction_label", "stop_lat", "stop_lon"]
    return rows[columns + extra].reset_index(drop=True)


def time_bucket() -> pd.DataFrame:
    hours = [
        f"{start:02d}:00 to {end:02d}:00"
        for start, end in zip(BUCKET_EDGES, BUCKET_EDGES[1:], strict=False)
    ]
    return pd.DataFrame(
        {"time_bucket": BUCKET_NAMES, "sort_order": range(len(BUCKET_NAMES)), "hours": hours}
    )


def day_type() -> pd.DataFrame:
    labels = [name.capitalize() for name in DAY_TYPES]
    return pd.DataFrame(
        {"day_type": DAY_TYPES, "sort_order": range(len(DAY_TYPES)), "label": labels}
    )


def service_date(info: pd.DataFrame) -> pd.DataFrame:
    """One row per service date, with its weekday so reports can sort and group."""
    days = pd.to_datetime(info["service_date"])
    return pd.DataFrame(
        {
            "service_date": info["service_date"],
            "weekday": days.dt.day_name(),
            "weekday_number": days.dt.weekday + 1,
            "day_type": info["day_type"],
            "is_service_change": info["is_service_change"].astype(bool),
        }
    )
