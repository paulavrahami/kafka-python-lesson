"""Execute the actual teaching notebook and retain its outputs and live evidence.

The teaching cells run unchanged, in order, in this interpreter's Jupyter kernel.
An injected cell sets documented parameters. An optional Gradio smoke cell uses
real localhost HTTP and Ontop with an explicitly mocked model transport. A
finally cell cleans up an interrupted lab before the kernel is shut down.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import nbformat
from jupyter_client import KernelManager
from nbclient import NotebookClient

HERE = Path(__file__).resolve().parent
WORKSHOP = HERE.parent
NOTEBOOK = WORKSHOP / "09_ontop_doris_virtual_graph_HE.ipynb"


def execute(args):
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    executed_path = output / "09_ontop_doris_virtual_graph_HE.executed.ipynb"
    if executed_path.exists():
        raise FileExistsError("Use a fresh output directory; keep earlier notebook evidence.")
    notebook = nbformat.read(NOTEBOOK, as_version=4)
    nbformat.validate(notebook)
    tagged = [i for i, cell in enumerate(notebook.cells)
              if "parameters" in cell.metadata.get("tags", [])]
    if len(tagged) != 1:
        raise ValueError("The teaching notebook must contain exactly one parameters cell")
    params = {
        "RUN_LIVE_ONTOP": args.live,
        "BUILD_RUNTIME": not args.no_build,
        "BUILD_STACK": not args.no_build,
        "RUN_ID": args.run_id,
        "ENABLE_NATURAL_LANGUAGE": False,
        "LAUNCH_GRADIO": False,
    }
    injection = "# CI overrides: the teaching cells below remain unchanged.\n"
    injection += "\n".join(f"{key} = {value!r}" for key, value in params.items())
    injection += f"\nOUTPUT_DIR = Path({str(output)!r})\n"
    if args.jdbc_dir is not None:
        injection += f"JDBC_DIR = Path({str(args.jdbc_dir.resolve())!r})\n"
    injection += "import sys as _ci_sys\n"
    injection += f"assert Path(_ci_sys.executable).resolve() == Path({sys.executable!r}).resolve()\n"
    injection += f"assert Path(_ci_sys.prefix).resolve() == Path({sys.prefix!r}).resolve()\n"
    notebook.cells.insert(tagged[0] + 1, nbformat.v4.new_code_cell(
        injection, metadata={"tags": ["injected-parameters"]}))
    if args.gradio_smoke:
        if not args.live:
            raise ValueError("--gradio-smoke requires --live; the separate smoke CLI labels source fixtures explicitly")
        cleanup_indices = [i for i, cell in enumerate(notebook.cells)
                           if "ontop-cleanup" in cell.metadata.get("tags", [])]
        if len(cleanup_indices) != 1:
            raise ValueError("Expected exactly one tagged teaching cleanup cell")
        notebook.cells.insert(cleanup_indices[0], nbformat.v4.new_code_cell(
            "# CI: real Gradio HTTP and Ontop; explicitly mocked OpenAI transport.\n"
            "from ontop_bank_poc.gradio_smoke import run_smoke\n"
            "GRADIO_SMOKE = run_smoke(ontop_lab, output_path=OUTPUT_DIR / 'gradio_smoke.json', live_source=True)\n",
            metadata={"tags": ["ci-gradio-http-smoke"]},
        ))
    manager = KernelManager(kernel_name="python3")
    manager.kernel_spec.argv = [sys.executable, "-m", "ipykernel_launcher", "-f", "{connection_file}"]
    client = NotebookClient(notebook, km=manager, timeout=3000,
                            resources={"metadata": {"path": str(WORKSHOP)}},
                            allow_errors=False, record_timing=True,
                            interrupt_on_timeout=True,
                            timeout_func=lambda cell: 900 if "ci-cleanup" in cell.metadata.get("tags", []) else 3000)
    execution_error = cleanup_error = None
    client.reset_execution_trackers()
    try:
        with client.setup_kernel(cwd=str(WORKSHOP), cleanup_kc=True):
            try:
                for index, cell in enumerate(notebook.cells):
                    if cell.cell_type == "code":
                        print(f"Executing notebook cell {index + 1}/{len(notebook.cells)}", flush=True)
                    client.execute_cell(cell, index, execution_count=client.code_cells_executed + 1)
            except BaseException as exc:
                execution_error = exc
            finally:
                cleanup_cell = nbformat.v4.new_code_cell(
                    "# CI finalizer: also runs when an earlier teaching cell failed.\n"
                    "if globals().get('ontop_chat_ui') is not None:\n"
                    "    from ontop_bank_poc.chat_ui import close_chat_interface\n"
                    "    close_chat_interface(ontop_chat_ui)\n"
                    "if 'ontop_lab' in globals() and not ontop_lab.closed:\n"
                    "    print(ontop_lab.cleanup())\n",
                    metadata={"tags": ["ci-cleanup"]},
                )
                notebook.cells.append(cleanup_cell)
                try:
                    client.execute_cell(cleanup_cell, len(notebook.cells) - 1,
                                        execution_count=client.code_cells_executed + 1)
                except BaseException as exc:
                    cleanup_error = exc
                client.set_widgets_metadata()
    finally:
        nbformat.write(notebook, executed_path)
    if execution_error is not None:
        raise execution_error
    if cleanup_error is not None:
        raise cleanup_error
    report = json.loads((output / "report.json").read_text(encoding="utf-8"))
    if args.live and report["status"] != "LIVE_VIRTUAL_GRAPH_VERIFIED":
        raise AssertionError(f"Live notebook did not verify the graph: {report['status']}")
    if not report["cleanup"]["closed"] or report["cleanup"]["cleanup_errors"]:
        raise AssertionError("Notebook cleanup did not complete")
    summary = {
        "status": "LIVE_NOTEBOOK_VERIFIED" if args.live else "OFFLINE_NOTEBOOK_EXECUTED",
        "notebook": NOTEBOOK.name, "executed_notebook": str(executed_path),
        "python": sys.version, "report_status": report["status"],
        "live_verified": args.live, "cleanup": report["cleanup"]["status"],
        "code_cells_executed": client.code_cells_executed,
        "gradio_http_checked": args.gradio_smoke,
        "openai_api_exercised": False,
        "host_jdk": report.get("prerequisites", {}).get("host_jdk"),
        "host_java_version": report.get("prerequisites", {}).get("checks", {}).get("java", {}).get("output"),
        "host_javac_version": report.get("prerequisites", {}).get("checks", {}).get("javac", {}).get("output"),
        "jdbc_metadata_export": report.get("jdbc_metadata_export"),
    }
    (output / "notebook_execution.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--gradio-smoke", action="store_true",
                        help="Before cleanup, test Gradio HTTP with real Ontop and explicitly mocked OpenAI responses")
    parser.add_argument("--no-build", action="store_true", help="Use already verified JDBC/adapter artifacts and prebuilt source images")
    parser.add_argument("--jdbc-dir", type=Path)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--run-id")
    execute(parser.parse_args())


if __name__ == "__main__":
    main()
