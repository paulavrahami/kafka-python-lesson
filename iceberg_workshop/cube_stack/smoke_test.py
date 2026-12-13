"""Run notebook 06's exact experiment; live Docker work requires --live."""
import argparse
import json
import sys
from pathlib import Path

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))

from cube_stack.lab import CubeDorisLab


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--live', action='store_true')
    parser.add_argument('--no-build', action='store_true')
    parser.add_argument('--reuse-base', action='store_true', help='Keep the running base stack; still create this run\'s fresh table and writer')
    parser.add_argument('--fresh-start', action='store_true', help='Restart the two workshop projects, preserve volumes and select free host ports')
    parser.add_argument('--mcp', action='store_true', help='Also verify real MCP discovery and tool calls against live Cube; no OpenAI call')
    parser.add_argument('--output-dir', type=Path)
    args = parser.parse_args()
    if args.fresh_start and args.reuse_base:
        parser.error('--fresh-start and --reuse-base cannot be combined')
    if args.fresh_start:
        from cube_stack.startup import prepare_cube_restart
        print('startup', json.dumps(prepare_cube_restart(live=args.live,
              output_dir=args.output_dir / 'startup' if args.output_dir else None)), flush=True)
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
            if args.mcp:
                from cube_stack.mcp_smoke_test import verify_mcp_sync
                mcp_report = verify_mcp_sync(lab.cube_url, lab.expected_metrics('batch2'))
                (lab.output_dir / 'mcp_report.json').write_text(
                    json.dumps(mcp_report, ensure_ascii=False, indent=2), encoding='utf-8')
                print('MCP', json.dumps(mcp_report, ensure_ascii=False), flush=True)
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
