"""CLI:  python -m cryptolake run --mode live|synthetic  [--as-of YYYY-MM-DD]"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from cryptolake import load, pipeline
from cryptolake.config import Settings


def main() -> None:
    parser = argparse.ArgumentParser(prog="cryptolake")
    sub = parser.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run the full pipeline once")
    run.add_argument("--mode", choices=["live", "synthetic"], default="live")
    run.add_argument("--as-of", type=date.fromisoformat, help="synthetic mode: pretend 'today' is this date")
    run.add_argument("--skip-dbt", action="store_true")
    run.add_argument("--skip-report", action="store_true")

    sub.add_parser("runs", help="show recent pipeline runs")
    sub.add_parser("dq", help="show latest data-quality results")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    settings = Settings.from_env()

    if args.cmd == "run":
        pipeline.run_pipeline(args.mode, args.as_of, settings, skip_dbt=args.skip_dbt,
                              skip_report=args.skip_report)
    elif args.cmd in ("runs", "dq"):
        con = load.connect(settings, read_only=True)
        sql = (
            "SELECT run_id, mode, as_of, status, started_at, finished_at FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 10"
            if args.cmd == "runs"
            else "SELECT check_name, severity, passed, detail FROM ops.dq_results "
                 "WHERE run_id = (SELECT run_id FROM ops.dq_results ORDER BY checked_at DESC LIMIT 1)"
        )
        print(con.execute(sql).fetchdf().to_string(index=False))


if __name__ == "__main__":
    main()
