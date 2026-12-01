"""Run the whole bus 5 workflow.

Two ways to run it:

* From the snapshot in this repo (default): skips the filtering and runs both analyses on
  input/gtfs5bus.

      python run_bus5_pipeline.py

* From a full GTFS feed (e.g. gtfs.de's "Local transit Germany", unzipped):
  filter to Hamburg, then to bus 5, then analyse.

      python run_bus5_pipeline.py --source-gtfs input/gtfs_de
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the GTFS bus 5 workflow.")
    parser.add_argument(
        "--source-gtfs",
        default=None,
        help="Full GTFS folder to filter from. Leave out to use the bus 5 snapshot in --bus5-dir.",
    )
    parser.add_argument("--hamburg-dir", default="output/gtfs_hamburg", help="Output folder for the Hamburg subset.")
    parser.add_argument(
        "--bus5-dir",
        default=None,
        help="Bus 5 GTFS folder. Default: input/gtfs5bus (snapshot), or output/gtfs_5bus when filtering.",
    )
    parser.add_argument("--density-dir", default="output/bus5_density", help="Output folder for charts and CSVs.")
    parser.add_argument("--line", default="5", help="Route short name to filter.")
    parser.add_argument("--route-type", default="3", help="GTFS route_type to filter (3 = bus).")
    parser.add_argument("--date", default=None, help="Service date to analyse (YYYY-MM-DD). Default: a typical weekday.")
    parser.add_argument("--zoom", type=int, default=13, help="Basemap zoom level.")
    parser.add_argument("--hamburg-mode", choices=["strict", "connected"], default="strict", help="Hamburg filter mode.")
    return parser.parse_args()


def run_step(step_name: str, command: list[str]) -> None:
    print(f"\n[{step_name}] {' '.join(command)}")
    subprocess.run(command, check=True)


def main() -> None:
    args = parse_args()
    root = Path(__file__).resolve().parent
    python = sys.executable
    date_args = ["--date", args.date] if args.date else []

    if args.source_gtfs:
        bus5_dir = args.bus5_dir or "output/gtfs_5bus"
        run_step("filter Hamburg", [
            python, str(root / "filter_hamburg_gtfs.py"),
            "--input-dir", args.source_gtfs, "--output-dir", args.hamburg_dir, "--mode", args.hamburg_mode,
        ])
        run_step("filter bus line", [
            python, str(root / "filter_bus5_gtfs.py"),
            "--input-dir", args.hamburg_dir, "--output-dir", bus5_dir,
            "--line", args.line, "--route-type", args.route_type,
        ])
    else:
        bus5_dir = args.bus5_dir or "input/gtfs5bus"
        print(f"Using the bus {args.line} snapshot in {bus5_dir} (pass --source-gtfs to filter a full feed).")

    run_step("density analysis", [
        python, str(root / "analyze_bus5_density.py"),
        "--gtfs-dir", bus5_dir, "--output-dir", args.density_dir,
        "--line", args.line, "--route-type", args.route_type, "--zoom", str(args.zoom), *date_args,
    ])
    run_step("bunching analysis", [
        python, str(root / "bus5bunching.py"),
        "--gtfs-dir", bus5_dir, "--output-dir", args.density_dir,
        "--line", args.line, "--route-type", args.route_type, *date_args,
    ])

    print("\nPipeline completed.")


if __name__ == "__main__":
    main()
