# Measuring N train reliability

**Question:** does the N run as often as scheduled, and where and when does it fall short? The live feed only shows the present, so the first job was to save it without gaps.

## Built
- A collector that has saved 99.8% of 30 second snapshots since 25 November 2026. In a deliberate outage its alert email arrived after 20 minutes.
- A schedule archive. Matching against the version in effect each day gave a 93% match rate, against 56% with a later version.
- Bronze, silver and gold layers on Databricks, checked against a pandas reference.
- A Power BI report over the gold tables.

## What the data got wrong

| Problem | Response |
|---|---|
| One predicted time per stop, tracking departure | Use the first "stopped at" report as the arrival, the prediction only as fallback |
| 14% of final predictions vanished early | Count one only if its time had passed |
| One trip id given to two trains | Set the rows aside and report them |
| About 5% of live trips match no scheduled trip | Report them separately, never match by guessing |
| Thanksgiving ran Sunday service | Take the day type from the schedule |
| Last stop arrivals often missing, inflating waits | Exclude platforms where trips end |
| Some stations have N service only at night | Mark them |

## Findings, Nov 30 to Dec 6
- Weekday riders waited about 1.8 minutes longer than scheduled (7.6 against 5.8), and 2.7 on Friday Dec 4.
- 91% of scheduled weekday trips were seen running.
- About 1 in 15 gaps between trains was more than double the schedule.
- Predictions were within a minute 90% of the time one minute out, 59% at five minutes and 33% at thirty.

## Limits
A single week with planned service changes every day is not a trend. Measures are not weighted by passengers, and schedule adherence is approximate.

## Cost
About $2 to $6 a month to collect and store the data, plus compute when jobs run.
