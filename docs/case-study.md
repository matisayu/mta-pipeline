# Measuring N train reliability from the MTA's public feeds

## The question
Does the N train run as often as the schedule says, and where and when does it fall short? The MTA publishes a live feed of train positions and predictions, and a schedule. Neither answers this alone. The feed only shows the present, so the first job is to save it, permanently, without gaps.

## What I built
- **Collector.** An Azure Function saves every 30 second snapshot of the NQRW feed to a data lake, unmodified. It has run since 25 November 2026 and captures 99.8% of expected snapshots. When I stopped it on purpose, the freshness alert fired after 20 minutes and the email arrived.
- **Schedule archive.** The MTA rebuilds its schedule file hourly and drops past dates, so I save each new version. Matching trains to the schedule that was actually in effect that day gave a 93% match rate; the later version gave 56%.
- **Medallion layers.** Bronze is raw. Silver decodes the feed, collapses repeated predictions into runs, infers arrivals and matches the schedule. Gold measures headways, waiting time, trips run, gaps, run times and prediction accuracy.
- **Platform as code.** Four Terraform roots (data lake, collector, Databricks workspace, Unity Catalog) with the lake in its own state and protected from deletion. Managed identities, no keys in code. 150+ automated tests and CI on every pull request.
- **Spark.** The same logic is written in PySpark and Spark SQL, one task per table, and matches the pandas version row for row on a week of data. It has not yet run on a Databricks cluster.

## What the data got wrong, and what I did
| Problem found | What I did |
|---|---|
| The feed gives one predicted time per stop, and it tracks departure, not arrival | Take the first "stopped at" report as the arrival, and the prediction only as a fallback |
| 14% of final predictions vanished before their time, because the trip disappeared | Count a prediction as an arrival only if its time had passed |
| The MTA gave one trip id to two trains in the same snapshot | Set those rows aside and report them, rather than guess |
| About 5% of live trips match no scheduled trip. They run normal routes but start a median 4 minutes off an unused scheduled trip | Report them separately and do not match by guessing. Headway metrics do not depend on matching |
| Thanksgiving ran Sunday service on a Thursday | Take the day type from the schedule that ran, not the calendar |
| Arrivals at the last stop are often missing (Ditmars: 71% of scheduled) | Leave last stops out of waiting times, since nobody boards there |
| The N runs express through part of Brooklyn by day, so those stations only have night service | Mark them, so a night time wait is not compared with an all day one |

## Findings (Nov 30 to Dec 6, a single week with planned service changes every day)
- Weekday riders waited about 1.8 minutes longer than the schedule implies (7.6 against 5.8), and 2.7 on the worst day, Friday Dec 4.
- 91% of scheduled weekday trips were seen running. About 1 in 15 gaps between trains was more than double the schedule.
- At Astoria-Ditmars Blvd, overnight trains came about every 22 minutes against 19 scheduled, with the longest gaps around 2 am.
- The feed's predicted arrival was within a minute of the real one 90% of the time one minute out, 59% at five minutes, and 33% at thirty.

## Limits
One week is not a trend. The measures are my own definitions, not official MTA metrics, and are not weighted by passengers. The schedule has one time per stop, so schedule adherence is only approximate and I rely on headway based measures instead.

## Cost
About $2 to $6 a month to collect and store the data. Processing so far has run locally.
