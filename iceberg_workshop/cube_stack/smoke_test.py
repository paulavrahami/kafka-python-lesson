"""Run notebook 06's exact experiment; live Docker work requires --live."""
import argparse
import json
from pathlib import Path
from lab import CubeDorisLab


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--live', action='store_true')
    parser.add_argument('--no-build', action='store_true')
    parser.add_argument('--reuse-base', action='store_true', help='Keep the running base stack; still create this run\'s fresh table and writer')
    parser.add_argument('--output-dir', type=Path)
    args = parser.parse_args()
    lab = CubeDorisLab(live=args.live, output_dir=args.output_dir)
    try:
        print(json.dumps(lab.plan(), indent=2), flush=True)
        if args.live:
            print('base', json.dumps(lab.prepare_base(start_stack=not args.reuse_base, build=not args.no_build)), flush=True)
            print('batch1', json.dumps(lab.publish_batch('batch1')), flush=True)
            print('baseline1', json.dumps(lab.compare_base('batch1')), flush=True)
            print('Cube startup', json.dumps(lab.start_cube()), flush=True)
            print('Cube batch1', json.dumps(lab.verify_cube('batch1')), flush=True)
            print('batch2', json.dumps(lab.publish_batch('batch2')), flush=True)
            print('baseline2', json.dumps(lab.compare_base('batch2')), flush=True)
            print('Cube batch2', json.dumps(lab.verify_cube('batch2')), flush=True)
        report = lab.report()
        print(json.dumps(report, indent=2), flush=True)
        if args.live and report['status'] != 'LIVE_CUBE_INTEGRATION_VERIFIED':
            raise AssertionError('The live Cube experiment did not complete')
    except BaseException:
        if args.live:
            print('Diagnostics:', lab.diagnostics(), flush=True)
        raise
    finally:
        if args.live:
            print('Cleanup:', lab.cleanup(), flush=True)


if __name__ == '__main__':
    main()
