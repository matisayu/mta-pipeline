"""New York local time helpers: time buckets and the rail day."""

import pandas as pd

NEW_YORK = "America/New_York"
RAIL_DAY_START_HOUR = 4
BUCKET_EDGES = [0, 6, 10, 15, 20, 24]
BUCKET_NAMES = ["overnight", "morning", "midday", "afternoon", "evening"]


def local_time(epoch_seconds: pd.Series) -> pd.Series:
    return pd.to_datetime(epoch_seconds, unit="s", utc=True).dt.tz_convert(NEW_YORK)


def time_bucket(hour: pd.Series) -> pd.Series:
    return pd.cut(hour, bins=BUCKET_EDGES, labels=BUCKET_NAMES, right=False).astype(str)


def rail_day(local: pd.Series) -> pd.Series:
    """Trips after midnight belong to the previous day, matching the schedule's service day."""
    shifted = local.dt.tz_localize(None) - pd.Timedelta(hours=RAIL_DAY_START_HOUR)
    return shifted.dt.strftime("%Y-%m-%d")
