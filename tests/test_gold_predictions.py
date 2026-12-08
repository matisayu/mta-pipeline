import pandas as pd

from gold import predictions
from tests.test_gold_tables import BASE, DAYS, NO_GAPS, OPEN, arrival_row


def run(first, last, predicted):
    return {
        "start_date": "d",
        "trip_id": "t",
        "stop_id": "R01N",
        "predicted_arrival": predicted,
        "first_seen_ts": first,
        "last_seen_ts": last,
    }


def test_the_prediction_in_the_feed_at_each_horizon_is_used():
    arrival = {**arrival_row("R01N", BASE, BASE), "start_date": "d", "trip_id": "t"}
    runs = pd.DataFrame([run(BASE - 700, BASE - 330, BASE + 90), run(BASE - 300, BASE, BASE + 30)])
    facts = predictions.error_facts(pd.DataFrame([arrival]), runs, "N", NO_GAPS, OPEN, DAYS)
    errors = dict(zip(facts["horizon_min"], facts["error_s"], strict=True))
    # nothing was in the feed 15 minutes or more before
    assert errors == {1: 30, 2: 30, 5: 30, 10: 90}
    assert predictions.summarize(facts)["n"].sum() == 4
