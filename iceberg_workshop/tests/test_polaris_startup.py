"""Regression checks for recovering from occupied Docker host ports."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from polaris_stack import lab as lab_module
from polaris_stack import startup


class PolarisStartupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.environment = patch.dict(os.environ, {}, clear=True)
        self.environment.start()
        self.addCleanup(self.environment.stop)

    @staticmethod
    def docker_response(args, **kwargs):
        if args[:2] == ["docker", "version"]:
            output = "linux\n"
        elif args[:2] == ["docker", "inspect"]:
            output = "{}\n"
        else:
            output = ""
        return subprocess.CompletedProcess(args, 0, stdout=output, stderr="")

    def test_offline_plan_never_probes_or_runs_docker_or_changes_environment(self):
        before = dict(os.environ)
        with patch.object(startup.subprocess, "run", side_effect=AssertionError("Docker used offline")), \
             patch.object(startup.socket, "socket", side_effect=AssertionError("Socket used offline")):
            result = startup.prepare_restart(live=False, output_dir=self.temp.name)
        self.assertEqual(result["status"], "OFFLINE_PLAN")
        self.assertFalse(result["ports_checked"])
        self.assertEqual(result["changes"], [])
        self.assertEqual(dict(os.environ), before)

    def test_bound_flink_port_is_replaced_and_all_client_endpoints_match(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen(1)
            requested = occupied.getsockname()[1]
            with patch.object(startup.shutil, "which", return_value="docker"), \
                 patch.object(startup.subprocess, "run", side_effect=self.docker_response):
                result = startup.prepare_restart(live=True, preferred_ports={"flink": requested},
                                                 output_dir=self.temp.name)
            self.assertNotEqual(result["ports"]["flink"], requested)
        ports = result["ports"]
        self.assertEqual(set(ports), set(lab_module.PORTS))
        self.assertEqual(len(ports), len(set(ports.values())))
        lab = lab_module.PolarisLab(live=True, output_dir=self.temp.name)
        for name, (env_name, _) in lab_module.PORTS.items():
            self.assertEqual(os.environ[env_name], str(ports[name]))
            config_key = "kafka_bootstrap" if name == "kafka" else "doris_mysql" if name == "doris_mysql" else name + "_url"
            expected = ("" if name in {"kafka", "doris_mysql"} else "http://") + "127.0.0.1:" + str(ports[name])
            self.assertEqual(lab.config[config_key], expected)
            self.assertEqual(result["urls"][config_key], expected)
        self.assertTrue(result["ports_checked"])
        self.assertEqual(result["status"], "READY_TO_START")

    def test_docker_published_port_is_avoided_even_when_host_probe_could_bind(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            requested = probe.getsockname()[1]
        def docker(args, **kwargs):
            if args[:3] == ["docker", "ps", "-q"]:
                output = "other-project-container\n"
            elif args[:2] == ["docker", "inspect"]:
                output = json.dumps({"8081/tcp": [{"HostIp": "0.0.0.0", "HostPort": str(requested)}]}) + "\n"
            else:
                return self.docker_response(args, **kwargs)
            return subprocess.CompletedProcess(args, 0, stdout=output, stderr="")
        with patch.object(startup.shutil, "which", return_value="docker"), \
             patch.object(startup.subprocess, "run", side_effect=docker):
            result = startup.prepare_restart(live=True, preferred_ports={"flink": requested},
                                             output_dir=self.temp.name)
        self.assertNotEqual(result["ports"]["flink"], requested)

    def test_restart_only_stops_this_compose_project_and_preserves_volumes(self):
        with patch.object(startup.shutil, "which", return_value="docker"), \
             patch.object(startup.subprocess, "run", side_effect=self.docker_response) as run:
            result = startup.prepare_restart(live=True, output_dir=self.temp.name)
        commands = [call.args[0] for call in run.call_args_list]
        shutdowns = [cmd for cmd in commands if "down" in cmd]
        self.assertEqual(len(shutdowns), 1)
        shutdown = shutdowns[0]
        self.assertEqual(shutdown[shutdown.index("--project-name") + 1], "ai-polaris-lab")
        self.assertIn("--remove-orphans", shutdown)
        self.assertNotIn("-v", shutdown)
        self.assertNotIn("--volumes", shutdown)
        self.assertFalse(any("prune" in cmd or "kill" in cmd for cmd in commands))
        self.assertFalse(result["volumes_deleted"])

    def test_no_restart_refuses_a_partially_running_copy_of_same_project(self):
        def docker(args, **kwargs):
            if args[:2] == ["docker", "ps"] and "--filter" in args:
                self.assertIn("label=com.docker.compose.project=ai-polaris-lab", args)
                return subprocess.CompletedProcess(args, 0, stdout="partial-project-container\n", stderr="")
            return self.docker_response(args, **kwargs)
        with patch.object(startup.shutil, "which", return_value="docker"), \
             patch.object(startup.subprocess, "run", side_effect=docker) as run:
            with self.assertRaisesRegex(RuntimeError, "restart|Restart|RESTART"):
                startup.prepare_restart(live=True, restart=False, output_dir=self.temp.name)
        self.assertFalse(any("down" in call.args[0] for call in run.call_args_list))
        self.assertFalse(any(env in os.environ for env, _ in lab_module.PORTS.values()))

    def test_invalid_manual_port_is_rejected_before_docker_changes(self):
        for value in (0, -1, 65536, "not-a-port"):
            with self.subTest(value=value), \
                 patch.object(startup.subprocess, "run", side_effect=AssertionError("Docker called before validation")):
                with self.assertRaises((ValueError, TypeError)):
                    startup.prepare_restart(live=True, preferred_ports={"flink": value}, output_dir=self.temp.name)

    def test_lab_commands_keep_port_snapshot_when_notebook_environment_changes(self):
        os.environ["POLARIS_FLINK_PORT"] = "28081"
        lab = lab_module.PolarisLab(live=True, output_dir=self.temp.name)
        os.environ["POLARIS_FLINK_PORT"] = "28082"
        os.environ["POLARIS_RESTART_TEST_OTHER"] = "current-value"
        child = Mock(returncode=0)
        child.poll.return_value = 0
        with patch.object(lab_module.subprocess, "Popen", return_value=child) as popen:
            lab._command(["docker", "compose", "config"], "test_snapshot", timeout=1)
        env = popen.call_args.kwargs["env"]
        self.assertEqual(env["POLARIS_FLINK_PORT"], "28081")
        self.assertEqual(lab.config["flink_url"], "http://127.0.0.1:28081")
        self.assertEqual(env["POLARIS_RESTART_TEST_OTHER"], "current-value")
        self.assertEqual(os.environ["POLARIS_FLINK_PORT"], "28082")


if __name__ == "__main__":
    unittest.main()
