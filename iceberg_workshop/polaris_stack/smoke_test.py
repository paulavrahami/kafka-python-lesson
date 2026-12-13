"""Run the exact live two-engine exercise (explicit --live required)."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from polaris_stack.lab import PolarisLab
from polaris_stack.startup import prepare_restart


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--fresh-start", action="store_true", help="Restart this project with available ports; preserve data volumes")
    parser.add_argument("--stop", action="store_true", help="Stop this lab's containers after cleanup; never delete volumes")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    if args.fresh_start:
        preparation = prepare_restart(live=args.live, restart=True, output_dir=args.output_dir)
        print("Startup:", json.dumps(preparation, indent=2), flush=True)
    lab = PolarisLab(live=args.live, output_dir=args.output_dir)
    try:
        print(json.dumps(lab.plan(), indent=2), flush=True)
        if args.live:
            for label, call in [
                ("start", lambda: lab.start(build=not args.no_build)),
                ("readiness", lab.wait_ready), ("bootstrap", lab.bootstrap),
                ("pipeline", lab.create_pipeline), ("batch1", lambda: lab.publish_batch("batch1"))
            ]:
                print(label, json.dumps(call()), flush=True)
            first = lab.compare_engines(lab.expected1)
            print("First shared snapshot:", first["snapshot_id"], flush=True)
            lab.publish_batch("batch2")
            second = lab.compare_engines(lab.expected_all, previous_snapshot=first["snapshot_id"])
            print("Second shared snapshot:", second["snapshot_id"], flush=True)
            lab.time_travel(first["snapshot_id"], lab.expected1)
            lab.check_readonly()
        report = lab.report()
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        if args.live and report["status"] != "LIVE_INTEGRATION_VERIFIED":
            raise AssertionError("Live verification did not complete")
    except BaseException:
        if args.live:
            print("Diagnostics:", lab.diagnostics(), flush=True)
        raise
    finally:
        if args.live:
            lab.cleanup(stop_stack=args.stop)


if __name__ == "__main__":
    main()
