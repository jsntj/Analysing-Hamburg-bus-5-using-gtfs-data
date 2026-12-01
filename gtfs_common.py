"""Small helpers shared by the analysis scripts: times, service days and directions."""
from __future__ import annotations

import csv
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

WEEKDAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]


def read_rows(path: Path):
    with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as f:
        yield from csv.DictReader(f)


def parse_time_to_seconds(value: str) -> int | None:
    """GTFS times can go past 24:00:00 (e.g. 25:10:00 for a trip after midnight)."""
    parts = (value or "").strip().split(":")
    if len(parts) != 3:
        return None
    try:
        h, m, s = map(int, parts)
    except ValueError:
        return None
    if not (0 <= h <= 99 and 0 <= m <= 59 and 0 <= s <= 59):
        return None
    return h * 3600 + m * 60 + s


def _parse_date(value: str) -> date:
    return datetime.strptime(value.strip(), "%Y%m%d").date()


def active_dates_by_service(gtfs_dir: Path, service_ids: set[str]) -> dict[str, set[date]]:
    """Expand calendar.txt + calendar_dates.txt into the actual dates each service runs."""
    active: dict[str, set[date]] = {sid: set() for sid in service_ids}

    if (gtfs_dir / "calendar.txt").exists():
        for row in read_rows(gtfs_dir / "calendar.txt"):
            sid = (row.get("service_id") or "").strip()
            if sid not in active or not row.get("start_date") or not row.get("end_date"):
                continue
            d, end = _parse_date(row["start_date"]), _parse_date(row["end_date"])
            while d <= end:
                if (row.get(WEEKDAYS[d.weekday()]) or "").strip() == "1":
                    active[sid].add(d)
                d += timedelta(days=1)

    if (gtfs_dir / "calendar_dates.txt").exists():
        for row in read_rows(gtfs_dir / "calendar_dates.txt"):
            sid = (row.get("service_id") or "").strip()
            if sid not in active or not row.get("date"):
                continue
            d = _parse_date(row["date"])
            if (row.get("exception_type") or "").strip() == "1":
                active[sid].add(d)
            elif (row.get("exception_type") or "").strip() == "2":
                active[sid].discard(d)

    return active


def pick_service_date(
    active: dict[str, set[date]],
    trips_per_service: Counter[str],
    requested: str | None = None,
) -> tuple[date, int, str]:
    """Return (date, scheduled trips, how it was chosen).

    By default this picks a *typical weekday*: the most common daily trip count among
    Monday-Friday dates, and the first date with that count. The busiest single day is
    usually a one-off (extra trips added for a holiday or event), so it isn't used.
    """
    trips_by_date: Counter[date] = Counter()
    for sid, days in active.items():
        for d in days:
            trips_by_date[d] += trips_per_service.get(sid, 0)
    if not trips_by_date:
        raise RuntimeError("No active service dates found for the selected line.")

    if requested:
        d = _parse_date(requested.replace("-", ""))
        return d, trips_by_date.get(d, 0), "requested with --date"

    weekday_counts = Counter(n for d, n in trips_by_date.items() if d.weekday() < 5 and n > 0)
    typical = weekday_counts.most_common(1)[0][0]
    d = min(day for day, n in trips_by_date.items() if day.weekday() < 5 and n == typical)
    return d, typical, f"typical weekday ({weekday_counts[typical]} weekdays have exactly {typical} trips)"


def direction_labels(
    trips: dict[str, dict[str, str]],
    trip_rows: dict[str, list[tuple[int, str, int | None, int | None]]],
    stop_names: dict[str, str],
) -> dict[str, str]:
    """Label every trip with its direction.

    Uses GTFS direction_id when the feed has it. Some feeds (including recent gtfs.de
    exports) leave it out, so then the direction is inferred from stop order instead; see
    infer_directions_from_stop_order. The label adds the most common final stop, so charts
    read "direction_0 (to Hauptbahnhof/ZOB)".
    """
    has_direction_id = all((trips[t].get("direction_id") or "").strip() in {"0", "1"} for t in trip_rows)

    if has_direction_id:
        group_of = {t: f"direction_{trips[t]['direction_id'].strip()}" for t in trip_rows}
    else:
        group_of = infer_directions_from_stop_order(trip_rows, stop_names)

    # Most common final stop per group gives a readable name for the direction.
    last_stops: dict[str, Counter[str]] = defaultdict(Counter)
    for t, rows in trip_rows.items():
        if rows:
            last_stop = max(rows, key=lambda r: r[0])[1]
            last_stops[group_of[t]][stop_names.get(last_stop, last_stop)] += 1

    pretty = {g: f"{g} (to {c.most_common(1)[0][0]})" for g, c in last_stops.items()}
    return {t: pretty.get(g, g) for t, g in group_of.items()}


def infer_directions_from_stop_order(
    trip_rows: dict[str, list[tuple[int, str, int | None, int | None]]],
    stop_names: dict[str, str],
) -> dict[str, str]:
    """Infer direction when the feed has no direction_id.

    The trip with the most stops is the reference. Every other trip is compared by stop
    *name* (each direction usually has its own platform id, but the name is shared): if it
    visits the reference's stops in the same order it is direction_0, if in reverse order
    direction_1. Short trips that only cover part of the route still work, because they
    are a section of the reference.
    """
    def names_in_order(rows: list[tuple[int, str, int | None, int | None]]) -> list[str]:
        return [stop_names.get(sid, sid) for _, sid, _, _ in sorted(rows, key=lambda r: r[0])]

    ref_trip = max(trip_rows, key=lambda t: (len(trip_rows[t]), t))
    position: dict[str, int] = {}
    for i, name in enumerate(names_in_order(trip_rows[ref_trip])):
        position.setdefault(name, i)

    labels: dict[str, str] = {}
    for t, rows in trip_rows.items():
        pos = [position[n] for n in names_in_order(rows) if n in position]
        if len(pos) < 2 or pos[-1] == pos[0]:
            labels[t] = "direction_unknown"
        else:
            labels[t] = "direction_0" if pos[-1] > pos[0] else "direction_1"
    return labels
