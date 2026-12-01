# Hamburg bus 5 from GTFS timetable data

Bus 5 (Metrobus 5) runs from A Burgwedel through Niendorf, Lokstedt and Hoheluft to
Hauptbahnhof/ZOB. This project takes the public German GTFS feed, cuts it down to this one line,
and looks at two things:

1. How service is spread along the route and over the day.
2. Whether the timetable itself has uneven gaps between buses, which would make bunching more
   likely.

Everything here is based on the **scheduled timetable**, not on where buses actually were. More
on what that means at the end.

## What I found

All numbers are for a typical weekday (Wed 8 Jan 2025; 161 weekdays in the timetable have
exactly the same 513 trips).

**The line is symmetric.** 257 trips run towards Hauptbahnhof and 256 back. The hourly profile is
very similar both ways, with a morning peak at 7-9 and a long afternoon peak from 13 to 18.

![Trips per hour by direction](output/bus5_density/bus5_hourly_by_direction.png)

**It's really three overlapping services.** Not every bus runs the full length:

| Pattern (towards Hauptbahnhof) | Trips |
|---|---|
| from A Burgwedel (full route) | 115 |
| from Nedderfeld | 80 |
| from U Niendorf Markt | 62 |

The return direction mirrors this (109 / 86 / 60). So the outer end towards Burgwedel gets fewer
than half the buses, and the full frequency only starts at Nedderfeld. The map shows the
service stepping up as each branch joins:

![Trips per segment towards Hauptbahnhof](output/bus5_density/bus5_path_density_direction_0.png)

**The timetable is evenly spaced.** At a stop every trip passes, buses are scheduled every
3.3 minutes in the peaks (18 an hour), every 5 minutes around midday, and every 10 minutes late
in the evening. At that stop, in both directions over the whole day, there is exactly one
scheduled gap shorter than 3 minutes. My
bunching index (explained below) never goes above 0.07 out of 1.

![Bunching index by hour](output/bus5_density/bus5_bunching_hourly_direction.png)

So the three branches are timed to merge into an even pattern on the shared section. If bus 5
bunches in practice, it's not built into the timetable; it would come from traffic and boarding
delays on the street. Checking that needs real-time vehicle positions (see "What I'd do next").

## Correction (December 2026)

The first version of this README said direction 1 had about five times the service of
direction 2, with 2-minute headways and "elevated bunching risk" at 9:00. That was a bug, not a
finding:

- Directions were guessed from each trip's first and last stop. Only the two most common
  patterns got their own label, and every other trip, including buses going the opposite way,
  was counted as direction 1. The code now uses GTFS's `direction_id` column. Current gtfs.de
  exports leave that column out, so when it's missing the direction is worked out from stop
  order instead (on the 2025 snapshot both methods agree for all 1,281 trips).
- Headways were measured at each trip's first stop. With three different starting points those
  times can't be compared, so they're now measured at one stop on the shared section.
- The density counts added up the weekday, Saturday and Sunday timetables. They now count one
  service day.
- The analysed day was the busiest one in the feed (Thu 17 Apr 2025, the day before Good
  Friday), which had extra trips. It's now a typical weekday, or any date you pass with `--date`.

## Data

The data is the free **"Local transit Germany"** GTFS feed from [gtfs.de](https://gtfs.de/en/feeds/de_nv/),
built from DELFI e.V.'s national dataset and published under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Map tiles are
© [OpenStreetMap](https://www.openstreetmap.org/copyright) contributors.

The full feed is about 320 MB zipped (2.4 GB of `stop_times.txt` alone), so it isn't in this
repo. What is included is the bus 5 extract I used, in `input/gtfs5bus/`. It contains hvv's 2025
timetable (valid 8 Jan to 13 Dec 2025).

gtfs.de updates the free feed weekly, and each version only covers about 30 days. If you
download it today you'll get a different timetable, so your numbers won't match mine exactly.
The snapshot is there so the results above can be reproduced.

As a check, I also ran the full pipeline on the feed published 28 Nov 2026. A typical weekday
there (Mon 30 Nov 2026) has 523 trips, 265 towards Hauptbahnhof and 258 back, and the bunching
index again stays below 0.08 all day. Same picture as 2025.

## Running it

```bash
pip install -r requirements.txt
```

**From the included snapshot** (quick, no download):

```bash
python run_bus5_pipeline.py
```

**From the full feed:** download <https://download.gtfs.de/germany/nv_free/latest.zip>, unzip it
to `input/gtfs_de/`, then:

```bash
python run_bus5_pipeline.py --source-gtfs input/gtfs_de
```

This filters the feed to Hamburg (`output/gtfs_hamburg/`), then to bus 5 (`output/gtfs_5bus/`),
then runs both analyses. Filtering reads the whole 2.4 GB `stop_times.txt`, which took about
3 minutes on my laptop.

Useful options: `--date 2025-03-15` analyses a specific day (e.g. a Saturday), `--line` picks
another line, and `bus5bunching.py --reference-stop "U Gänsemarkt"` measures headways at a stop
of your choice.

Maps download tiles from OpenStreetMap and cache them in `.tile_cache/`. Please set
`OSM_USER_AGENT` to something that identifies you if you run it a lot, as the
[tile usage policy](https://operations.osmfoundation.org/policies/tiles/) asks.

## How it works

| Script | What it does |
|---|---|
| `filter_hamburg_gtfs.py` | Keeps stops inside a Hamburg bounding box. `strict` keeps only those stops; `connected` keeps whole trips that touch Hamburg. |
| `filter_bus5_gtfs.py` | Keeps one line (`route_short_name` 5, `route_type` 3 = bus) and the trips, stop times, stops, agency and calendar rows that belong to it. |
| `analyze_bus5_density.py` | Counts trips per stop and per stop-to-stop segment for one day, by hour and direction, and draws the maps and charts. |
| `bus5bunching.py` | Computes scheduled headways per hour, by direction and at the busiest stops. |
| `gtfs_common.py` | Shared code: picking the service day, working out which trips run on it, and direction labels (from `direction_id`, or from stop order if the feed doesn't have it). |
| `run_bus5_pipeline.py` | Runs everything in order. |

Some details that matter:

- **Service day.** GTFS stores timetables as patterns (weekdays, Saturdays...) plus exceptions in
  `calendar_dates.txt`. The scripts expand these into real dates and analyse one date. The
  default is the most common weekday trip count, which avoids holidays and one-off days.
- **Times after midnight.** GTFS writes a 00:30 trip that belongs to the previous day as
  `24:30:00`. The scripts handle that.
- **Headways.** For each hour, the gap between consecutive departures at a stop. A gap is counted
  in the hour of the later bus, so gaps across an hour boundary aren't lost.
- **Bunching index.** My own simple score, not a standard measure:
  `0.6 × (share of gaps under 3 min) + 0.4 × min(CV of gaps, 2) / 2`, where CV is the standard
  deviation of the gaps divided by their mean. 0 means perfectly even, 1 means very uneven. The
  weights are a judgement call; the short-gap share and CV are in the CSVs if you'd rather
  look at them directly.

## Outputs

Everything goes to `output/bus5_density/`:

- `bus5_path_density*.png`, `bus5_stop_density*.png`: maps for all trips and per direction
  (`direction_0` = towards Hauptbahnhof, `direction_1` = towards Burgwedel)
- `bus5_hourly_activity.png`, `bus5_hourly_by_direction.png` and `.csv`: segment traversals per hour
- `bus5_top_stops.csv`, `bus5_top_segments.csv`: busiest stops and segments
- `bus5_bunching_hourly_direction.csv/.png`: headway stats per hour at the reference stop
- `bus5_bunching_hourly_keystops.csv`, `bus5_bunching_keystops_heatmap.png`: the same at the four
  busiest stops per direction
- `bus5_density_summary.txt`, `bus5_bunching_summary.txt`: short text summaries

## What I'd do next

- Compare against real-time vehicle data (a GTFS-Realtime feed or logged departure times) to see
  whether buses actually bunch on the shared section, and where.
- Look at Saturdays and Sundays with `--date`.
- Run the same comparison for other Metrobus lines.
