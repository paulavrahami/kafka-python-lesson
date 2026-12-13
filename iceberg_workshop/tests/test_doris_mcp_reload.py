"""Notebook reload regression, isolated from other tests' imported config types."""
from __future__ import annotations

import os
import subprocess
import sys
import unittest
from pathlib import Path

WORKSHOP = Path(__file__).resolve().parents[1]


def exercise_notebook_sequence():
    import html
    import importlib
    import json
    import tempfile
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock, patch

    sys.path.insert(0, str(WORKSHOP))
    from doris_mcp_lab import bridge, natural_language
    from doris_mcp_lab.lab import DorisMcpLab

    case = unittest.TestCase()
    notebook = json.loads((WORKSHOP / "05c_doris_mcp_openai_HE.ipynb").read_text(encoding="utf-8"))
    cells = {cell["id"]: "".join(cell["source"]) for cell in notebook["cells"]
             if cell["cell_type"] == "code"}
    # Keep the real property and reader fields without constructing a Docker lab.
    lab = object.__new__(DorisMcpLab)
    lab.live, lab._reader_created = True, True
    lab.reader_user = "mcp_reload_fixture"
    lab._reader_password = "fixture-reader-password"
    lab.base = SimpleNamespace(config={"doris_mysql": "127.0.0.1:19030"},
                               namespace="lab_reload_fixture", table="ticket_events")
    previous_config = lab.mcp_config
    launch = Mock(return_value=SimpleNamespace(close=lambda: None))
    real_reload = importlib.reload

    def reload_with_local_ui_boundary(module):
        reloaded = real_reload(module)
        if module.__name__ == "doris_mcp_lab.chat_ui":
            # Reload the actual UI module, then replace only server startup.
            reloaded.launch_chat_interface = launch
        return reloaded

    with tempfile.TemporaryDirectory() as directory:
        workshop = Path(directory) / "iceberg_workshop"
        workshop.mkdir()
        (workshop / ".env").write_text(
            "OPENAI_API_KEY=fixture-openai-secret\nOPENAI_MODEL=fixture-model\n", encoding="utf-8")
        scope = {
            "RUN_LIVE_DORIS_MCP": True, "ENABLE_NATURAL_LANGUAGE": True,
            "WORKSHOP_DIR": workshop, "lab": lab, "MCP_CONFIG": previous_config,
            "html": html, "HTML": lambda value: value, "display": Mock(), "show_json": Mock(),
            "require_stage": lambda stage: case.assertEqual(stage, "mcp2"),
        }
        with patch.dict(os.environ, {"OPENAI_API_KEY": "", "OPENAI_MODEL": ""}), \
                patch.object(importlib, "reload", side_effect=reload_with_local_ui_boundary), \
                patch.object(natural_language, "_ask_impl", new_callable=AsyncMock,
                             return_value={"status": "CONTROLLED_FIXTURE_BOUNDARY"}) as boundary:
            # Two complete runs reproduce both initial setup and cell re-execution.
            # The third imitates an older key cell followed by only the new chat cell.
            for attempt in range(3):
                if attempt < 2:
                    exec(compile(cells["local-key"], "notebook05c:local-key", "exec"), scope)
                    case.assertIsInstance(scope["MCP_CONFIG"], bridge.MCPConfig)
                else:
                    real_reload(bridge)
                exec(compile(cells["chat-ui"], "notebook05c:chat-ui", "exec"), scope)
                options = launch.call_args.kwargs
                current_config = options["config"]
                # Exercise the real sync/async entrypoint and its strict type guard.
                result = natural_language.ask_doris_sync(
                    "כמה אירועים?", config=current_config,
                    api_key=options["api_key"], model=options["model"])
                case.assertEqual(result["status"], "CONTROLLED_FIXTURE_BOUNDARY")
                case.assertIsInstance(current_config, bridge.MCPConfig)
                case.assertIsNot(current_config, previous_config)
                case.assertEqual(current_config.public_context(), previous_config.public_context())
                case.assertEqual(current_config.user, lab.reader_user)
                case.assertEqual(current_config.password, lab._reader_password)
                case.assertEqual(options["api_key"], "fixture-openai-secret")
                case.assertEqual(options["model"], "fixture-model")
                boundary.assert_awaited_once_with(
                    "כמה אירועים?", current_config, "fixture-openai-secret", "fixture-model", 6)
                boundary.reset_mock()
                with case.assertRaisesRegex(TypeError, "config must be the MCPConfig"):
                    natural_language.ask_doris_sync(
                        "כמה אירועים?", config=previous_config,
                        api_key=options["api_key"], model=options["model"])
                boundary.assert_not_awaited()
                previous_config = current_config
            case.assertEqual(launch.call_count, 3)


class DorisNotebookReloadTests(unittest.TestCase):
    def test_real_key_and_chat_cells_rebuild_config_after_reload(self):
        # A child process keeps class redefinitions out of the rest of the suite.
        result = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--notebook-sequence"],
            cwd=WORKSHOP, env={**os.environ, "PYTHONUTF8": "1"},
            capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    if "--notebook-sequence" in sys.argv:
        exercise_notebook_sequence()
    else:
        unittest.main()
