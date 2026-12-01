from __future__ import annotations

import argparse
import csv
import statistics
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import matplotlib.pyplot as plt

from gtfs_common import (
    active_dates_by_service,
    direction_labels,
    parse_time_to_seconds,
    pick_service_date,
    read_rows,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute hourly bus bunching metrics for bus 5 by direction and key stops."
    )
    parser.add_argument("--gtfs-dir", default="input/gtfs5bus", help="Path to GTFS folder.")
    parser.add_argument(
        "--date",
        default=None,
        help="Service date to analyse (YYYY-MM-DD). Default: a typical weekday.",
    )
    parser.add_argument(
        "--reference-stop",
        default=None,
        help="Stop name where route-level headways are measured. "
        "Default: the busiest stop name served in every direction.",
    )
    parser.add_argument(
        "--output-dir",
        default="output/bus5_density",
        help="Directory for bunching CSV and chart outputs.",
    )
    parser.add_argument("--line", default="5", help="Route short name filter.")
    parser.add_argument("--route-type", default="3", help="Route type filter (3=bus).")
    parser.add_argument(
        "--short-headway-min",
        type=float,
        default=3.0,
        help="Headway threshold (minutes) used as short-gap bunching proxy.",
    )
    parser.add_argument(
        "--key-stops-per-direction",
        type=int,
        default=4,
        help="How many highest-departure stops to keep per direction.",
    )
    return parser.parse_args()


def bunching_index(cv_headway: float, short_ratio: float) -> float:
    # Keep index on [0, 1] by capping CV contribution.
    cv_component = min(cv_headway, 2.0) / 2.0
    return round(0.6 * short_ratio + 0.4 * cv_component, 4)


def ensure_files(gtfs_dir: Path) -> None:
    needed = [
        "routes.txt",
        "trips.txt",
        "stops.txt",
        "stop_times.txt",
        "calendar.txt",
        "calendar_dates.txt",
    ]
    missing = [name for name in needed if not (gtfs_dir / name).exists()]
    if missing:
        raise FileNotFoundError(f"Missing GTFS files in {gtfs_dir}: {', '.join(missing)}")


def load_routes(gtfs_dir: Path, line: str, route_type: str) -> set[str]:
    route_ids: set[str] = set()
    line_l = line.strip().lower()
    rt = route_type.strip()
    with (gtfs_dir / "routes.txt").open("r", encoding="utf-8", errors="ignore", newline="") as f:
        for row in csv.DictReader(f):
            short_name = (row.get("route_short_name") or "").strip()
            current_rt = (row.get("route_type") or "").strip()
            if short_name.lower() != line_l:
                continue
            if rt.lower() != "all" and current_rt != rt:
                continue
            rid = (row.get("route_id") or "").strip()
            if rid:
                route_ids.add(rid)
    return route_ids


def load_trips(gtfs_dir: Path, route_ids: set[str]) -> dict[str, dict[str, str]]:
    trips: dict[str, dict[str, str]] = {}
    for row in read_rows(gtfs_dir / "trips.txt"):
        if (row.get("route_id") or "").strip() not in route_ids:
            continue
        tid = (row.get("trip_id") or "").strip()
        if tid:
            trips[tid] = row
    return trips


def load_stop_names(gtfs_dir: Path) -> dict[str, str]:
    names: dict[str, str] = {}
    with (gtfs_dir / "stops.txt").open("r", encoding="utf-8", errors="ignore", newline="") as f:
        for row in csv.DictReader(f):
            sid = (row.get("stop_id") or "").strip()
            if sid:
                names[sid] = (row.get("stop_name") or "").strip()
    return names


def load_trip_rows_for_day(
    gtfs_dir: Path,
    active_trip_ids: set[str],
) -> dict[str, list[tuple[int, str, int | None, int | None]]]:
    rows: dict[str, list[tuple[int, str, int | None, int | None]]] = defaultdict(list)
    with (gtfs_dir / "stop_times.txt").open("r", encoding="utf-8", errors="ignore", newline="") as f:
        for row in csv.DictReader(f):
            tid = (row.get("trip_id") or "").strip()
            if tid not in active_trip_ids:
                continue
            sid = (row.get("stop_id") or "").strip()
            seq_raw = (row.get("stop_sequence") or "").strip()
            if not sid or not seq_raw:
                continue
            try:
                seq = int(seq_raw)
            except ValueError:
                continue
            dep = parse_time_to_seconds((row.get("departure_time") or "").strip())
            arr = parse_time_to_seconds((row.get("arrival_time") or "").strip())
            rows[tid].append((seq, sid, dep, arr))
    return rows


def pick_reference_stop(
    stop_trips: dict[tuple[str, str], set[str]],
    directions: set[str],
    requested: str | None,
) -> str:
    """Busiest stop *name* that every direction serves (platforms differ per direction)."""
    trips_by_name: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for (direction, name), trips in stop_trips.items():
        trips_by_name[name][direction] += len(trips)
    if requested:
        if requested not in trips_by_name:
            raise RuntimeError(f"Reference stop {requested!r} is not served on this date.")
        return requested
    shared = {n: d for n, d in trips_by_name.items() if set(d) >= directions}
    if not shared:
        raise RuntimeError("No stop is served in every direction; pass --reference-stop.")
    return max(shared, key=lambda n: (sum(shared[n].values()), n))


def compute_hourly_metrics(
    stop_departures: list[int],
    short_threshold: float,
) -> dict[int, dict[str, float | int]]:
    # Headways are taken over the whole day, then each gap is assigned to the hour of the
    # later departure. (Grouping departures by hour first would drop every gap that
    # crosses an hour boundary.)
    times = sorted(stop_departures)
    departures_by_hour: Counter[int] = Counter((t // 3600) % 24 for t in times)
    gaps_by_hour: dict[int, list[float]] = defaultdict(list)
    for a, b in zip(times, times[1:]):
        if b > a:
            gaps_by_hour[(b // 3600) % 24].append((b - a) / 60.0)

    result: dict[int, dict[str, float | int]] = {}
    for hour in range(24):
        hw = gaps_by_hour.get(hour, [])
        if not hw:
            result[hour] = {
                "departures": departures_by_hour.get(hour, 0),
                "headways_n": 0,
                "mean_headway_min": 0.0,
                "median_headway_min": 0.0,
                "cv_headway": 0.0,
                "short_ratio": 0.0,
                "bunching_index": 0.0,
            }
            continue

        mean_hw = statistics.mean(hw)
        cv_hw = (statistics.pstdev(hw) / mean_hw) if mean_hw > 0 else 0.0
        short_ratio = sum(1 for x in hw if x < short_threshold) / len(hw)

        result[hour] = {
            "departures": departures_by_hour.get(hour, 0),
            "headways_n": len(hw),
            "mean_headway_min": round(mean_hw, 3),
            "median_headway_min": round(statistics.median(hw), 3),
            "cv_headway": round(cv_hw, 3),
            "short_ratio": round(short_ratio, 3),
            "bunching_index": bunching_index(cv_hw, short_ratio),
        }

    return result


def write_direction_csv(path: Path, metrics: dict[str, dict[int, dict[str, float | int]]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "direction",
                "hour",
                "departures",
                "headways_n",
                "mean_headway_min",
                "median_headway_min",
                "cv_headway",
                "short_ratio",
                "bunching_index",
            ]
        )
        for direction in sorted(metrics):
            for hour in range(24):
                m = metrics[direction][hour]
                writer.writerow(
                    [
                        direction,
                        hour,
                        m["departures"],
                        m["headways_n"],
                        m["mean_headway_min"],
                        m["median_headway_min"],
                        m["cv_headway"],
                        m["short_ratio"],
                        m["bunching_index"],
                    ]
                )


def write_key_stop_csv(
    path: Path,
    metrics: dict[tuple[str, str, str], dict[int, dict[str, float | int]]],
) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "direction",
                "stop_id",
                "stop_name",
                "hour",
                "departures",
                "headways_n",
                "mean_headway_min",
                "median_headway_min",
                "cv_headway",
                "short_ratio",
                "bunching_index",
            ]
        )
        keys = sorted(metrics.keys(), key=lambda item: (item[0], item[2]))
        for direction, stop_id, stop_name in keys:
            for hour in range(24):
                m = metrics[(direction, stop_id, stop_name)][hour]
                writer.writerow(
                    [
                        direction,
                        stop_id,
                        stop_name,
                        hour,
                        m["departures"],
                        m["headways_n"],
                        m["mean_headway_min"],
                        m["median_headway_min"],
                        m["cv_headway"],
                        m["short_ratio"],
                        m["bunching_index"],
                    ]
                )


def plot_direction_hourly(path: Path, metrics: dict[str, dict[int, dict[str, float | int]]]) -> None:
    hours = list(range(24))
    colors = ["#2563eb", "#dc2626", "#059669", "#7c3aed"]

    fig, ax = plt.subplots(figsize=(12, 5))
    for idx, direction in enumerate(sorted(metrics)):
        y = [float(metrics[direction][h]["bunching_index"]) for h in hours]
        ax.plot(hours, y, marker="o", linewidth=2.0, color=colors[idx % len(colors)], label=direction)

    ax.set_xlabel("Hour of day")
    ax.set_ylabel("Bunching index")
    ax.set_title("Bus 5 hourly bunching index by direction")
    ax.set_xticks(hours)
    ax.set_ylim(0, 1)
    ax.grid(alpha=0.25)
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=220)
    plt.close(fig)


def plot_key_stop_heatmap(
    path: Path,
    metrics: dict[tuple[str, str, str], dict[int, dict[str, float | int]]],
) -> None:
    rows = sorted(metrics.keys(), key=lambda item: (item[0], item[2]))
    labels = [f"{direction.split(':')[0]} | {stop_name}" for direction, _, stop_name in rows]
    matrix: list[list[float]] = []

    for key in rows:
        row = [float(metrics[key][h]["bunching_index"]) for h in range(24)]
        matrix.append(row)

    values = [value for row in matrix for value in row]
    sorted_values = sorted(values)
    if sorted_values:
        p95_index = int(round(0.95 * (len(sorted_values) - 1)))
        vmax = max(sorted_values[p95_index], 0.01)
    else:
        vmax = 1.0

    fig, ax = plt.subplots(figsize=(14, max(4, len(rows) * 0.55)))
    image = ax.imshow(matrix, aspect="auto", cmap="YlOrRd", vmin=0, vmax=vmax)
    ax.set_title("Bus 5 bunching index heatmap by key stop and hour")
    ax.set_xlabel("Hour of day")
    ax.set_ylabel("Direction and key stop")
    ax.set_xticks(list(range(24)))
    ax.set_yticks(list(range(len(labels))))
    ax.set_yticklabels(labels)

    # Annotate non-zero cells to make subtle differences readable.
    for y, row in enumerate(matrix):
        for x, value in enumerate(row):
            if value <= 0:
                continue
            text_color = "#111111" if value < vmax * 0.6 else "white"
            ax.text(x, y, f"{value:.2f}", ha="center", va="center", fontsize=7, color=text_color)

    fig.colorbar(image, ax=ax, label=f"Bunching index (p95-scaled, vmax={vmax:.3f})")
    fig.tight_layout()
    fig.savefig(path, dpi=220)
    plt.close(fig)


def write_summary(
    path: Path,
    service_date: date,
    day_trips: int,
    date_reason: str,
    reference_stop: str,
    trips_by_direction: Counter[str],
    direction_metrics: dict[str, dict[int, dict[str, float | int]]],
    key_stop_metrics: dict[tuple[str, str, str], dict[int, dict[str, float | int]]],
) -> None:
    with path.open("w", encoding="utf-8") as f:
        f.write("Bus 5 bunching report (scheduled timetable, not real-time)\n")
        f.write("=" * 60 + "\n")
        f.write(f"Service date: {service_date.isoformat()} ({service_date:%A}), {date_reason}\n")
        f.write(f"Scheduled trips that day: {day_trips}\n")
        for direction, n in sorted(trips_by_direction.items()):
            f.write(f"  {direction}: {n} trips\n")
        f.write(f"Route-level headways measured at: {reference_stop}\n")

        f.write("\nDirection-level worst hour (at the reference stop)\n")
        f.write("-" * 60 + "\n")
        for direction in sorted(direction_metrics):
            best_hour = max(range(24), key=lambda h: float(direction_metrics[direction][h]["bunching_index"]))
            m = direction_metrics[direction][best_hour]
            f.write(
                f"{direction} | hour={best_hour:02d} | bunching_index={m['bunching_index']} | "
                f"short_ratio={m['short_ratio']} | cv={m['cv_headway']}\n"
            )

        f.write("\nKey-stop peak bunching by hour\n")
        f.write("-" * 60 + "\n")
        for direction, stop_id, stop_name in sorted(key_stop_metrics.keys(), key=lambda item: (item[0], item[2])):
            best_hour = max(
                range(24),
                key=lambda h: float(key_stop_metrics[(direction, stop_id, stop_name)][h]["bunching_index"]),
            )
            m = key_stop_metrics[(direction, stop_id, stop_name)][best_hour]
            f.write(
                f"{direction} | {stop_name} ({stop_id}) | hour={best_hour:02d} | "
                f"bunching_index={m['bunching_index']} | short_ratio={m['short_ratio']} | cv={m['cv_headway']}\n"
            )


def main() -> None:
    args = parse_args()
    gtfs_dir = Path(args.gtfs_dir)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    ensure_files(gtfs_dir)
    route_ids = load_routes(gtfs_dir, args.line, args.route_type)
    if not route_ids:
        raise RuntimeError("No matching routes found for line and route_type.")

    trips = load_trips(gtfs_dir, route_ids)
    if not trips:
        raise RuntimeError("No trips found for selected routes.")
    trips_per_service = Counter((row.get("service_id") or "").strip() for row in trips.values())

    active = active_dates_by_service(gtfs_dir, set(trips_per_service))
    service_date, day_trips, date_reason = pick_service_date(active, trips_per_service, args.date)

    active_services = {sid for sid, days in active.items() if service_date in days}
    active_trip_ids = {tid for tid, row in trips.items() if row.get("service_id", "").strip() in active_services}

    stop_names = load_stop_names(gtfs_dir)
    trip_rows = load_trip_rows_for_day(gtfs_dir, active_trip_ids)
    if not trip_rows:
        raise RuntimeError(f"No stop_times found for trips running on {service_date}.")

    direction_by_trip = direction_labels(trips, trip_rows, stop_names)
    trips_by_direction = Counter(direction_by_trip.values())

    # Departure times per (direction, stop) and which trips serve each stop name.
    stop_direction_departures: dict[tuple[str, str, str], list[int]] = defaultdict(list)
    stop_name_trips: dict[tuple[str, str], set[str]] = defaultdict(set)
    for tid, rows in trip_rows.items():
        direction = direction_by_trip[tid]
        for _, sid, dep, arr in rows:
            t = dep if dep is not None else arr
            if t is None:
                continue
            name = stop_names.get(sid, sid)
            stop_direction_departures[(direction, sid, name)].append(t)
            stop_name_trips[(direction, name)].add(tid)

    # Direction-level metrics: headways at one stop that (nearly) every trip passes.
    # Trip start times are not comparable here, because bus 5 trips start at three
    # different terminals (A Burgwedel, Nedderfeld, U Niendorf Markt).
    reference_stop = pick_reference_stop(stop_name_trips, set(trips_by_direction), args.reference_stop)
    direction_hourly: dict[str, dict[int, dict[str, float | int]]] = {}
    for direction in sorted(trips_by_direction):
        departures = [
            t
            for (d, _, name), times in stop_direction_departures.items()
            if d == direction and name == reference_stop
            for t in times
        ]
        direction_hourly[direction] = compute_hourly_metrics(departures, args.short_headway_min)

    # Key stops: top N by departures per direction.
    key_stop_hourly: dict[tuple[str, str, str], dict[int, dict[str, float | int]]] = {}
    for direction in sorted(trips_by_direction):
        candidates = [
            (key, len(values))
            for key, values in stop_direction_departures.items()
            if key[0] == direction
        ]
        top_keys = [key for key, _ in sorted(candidates, key=lambda item: item[1], reverse=True)[: args.key_stops_per_direction]]
        for key in top_keys:
            key_stop_hourly[key] = compute_hourly_metrics(stop_direction_departures[key], args.short_headway_min)

    direction_csv = output_dir / "bus5_bunching_hourly_direction.csv"
    key_stop_csv = output_dir / "bus5_bunching_hourly_keystops.csv"
    direction_png = output_dir / "bus5_bunching_hourly_direction.png"
    key_stop_png = output_dir / "bus5_bunching_keystops_heatmap.png"
    summary_txt = output_dir / "bus5_bunching_summary.txt"

    write_direction_csv(direction_csv, direction_hourly)
    write_key_stop_csv(key_stop_csv, key_stop_hourly)
    plot_direction_hourly(direction_png, direction_hourly)
    plot_key_stop_heatmap(key_stop_png, key_stop_hourly)
    write_summary(
        summary_txt, service_date, day_trips, date_reason, reference_stop,
        trips_by_direction, direction_hourly, key_stop_hourly,
    )

    print("Bus 5 bunching analysis created")
    print(f"Service date: {service_date.isoformat()} ({date_reason})")
    print(f"Scheduled trips: {day_trips} {dict(trips_by_direction)}")
    print(f"Reference stop: {reference_stop}")
    print(f"Direction CSV: {direction_csv.resolve()}")
    print(f"Key-stop CSV: {key_stop_csv.resolve()}")
    print(f"Direction chart: {direction_png.resolve()}")
    print(f"Key-stop heatmap: {key_stop_png.resolve()}")
    print(f"Summary: {summary_txt.resolve()}")


if __name__ == "__main__":
    main()
