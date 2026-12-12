"""Exercise the same sequence as notebook 07; only --live starts services."""
import argparse
import json
from pathlib import Path

from lab import SupersetCubeLab


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--reuse-base", action="store_true")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    lab = SupersetCubeLab(live=args.live, output_dir=args.output_dir)
    try:
        print(json.dumps(lab.plan(), ensure_ascii=False, indent=2), flush=True)
        if args.live:
            steps = [
                ("base", lambda: lab.prepare_base(start_stack=not args.reuse_base, build=not args.no_build)),
                ("publish batch1", lambda: lab.publish_batch("batch1")),
                ("compare batch1", lambda: lab.compare_base("batch1")),
                ("start cube", lab.start_cube),
                ("start superset", lambda: lab.start_superset(build=not args.no_build)),
                ("create dashboard", lab.create_dashboard),
                ("verify saved charts batch1", lambda: lab.verify_dashboard("batch1")),
                ("publish batch2", lambda: lab.publish_batch("batch2")),
                ("compare batch2", lambda: lab.compare_base("batch2")),
                ("verify saved charts batch2", lambda: lab.verify_dashboard("batch2")),
            ]
            for name, action in steps:
                print("STAGE:", name, flush=True)
                print(json.dumps(action(), ensure_ascii=False), flush=True)
        report = lab.report()
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        if args.live and report["status"] != "LIVE_SUPERSET_CUBE_INTEGRATION_VERIFIED":
            raise AssertionError("The live integration did not complete all required checks")
    except BaseException:
        if args.live:
            try:
                print(json.dumps(lab.diagnostics(), ensure_ascii=False), flush=True)
            except Exception as exc:
                print("Diagnostics failed:", str(exc), flush=True)
        raise
    finally:
        if args.live:
            print("CLEANUP:", json.dumps(lab.cleanup(), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
