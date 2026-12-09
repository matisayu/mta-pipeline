import pandas as pd

from validation.official import compare, official_by_period


def official_rows():
    return pd.DataFrame(
        {
            "month": ["2026-12-01T00:00:00.000"] * 4,
            "line": ["N", "N", "N", "Q"],
            "period": ["peak", "peak", "offpeak", "peak"],
            "num_passengers": [100.0, 300.0, 200.0, 50.0],
            "additional_platform_time": [1.0, 2.0, 0.5, 9.0],
        }
    )


def test_official_wait_is_weighted_by_passengers():
    out = official_by_period(official_rows(), "N")
    peak = out[out["period"] == "peak"].iloc[0]
    assert (peak["month"], peak["official_min"]) == ("2026-12", 1.75)


def test_ours_is_split_into_peak_and_off_peak():
    wait = pd.DataFrame(
        {
            "day_type": ["weekday", "weekday", "saturday"],
            "time_bucket": ["morning", "midday", "morning"],
            "n_actual": [10, 10, 10],
            "ewt_s_actual": [600.0, 600.0, 600.0],
            "ewt_s_scheduled": [300.0, 300.0, 300.0],
            "excess_wait_s": [120.0, 60.0, 30.0],
            "low_sample": [False, False, False],
        }
    )
    out = compare(official_rows(), wait, "N", "2026-12").set_index("period")
    assert out.loc["peak", "ours_min"] == 2.0
    assert out.loc["offpeak", "ours_min"] == 0.75
    assert out.loc["offpeak", "official_min"] == 0.5
