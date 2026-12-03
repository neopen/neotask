"""
@FileName: test_cli.py
@Description: CLI 入口测试 - 覆盖 --help / --version / --benchmark 与 python -m neotask
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/10
"""

import json
import subprocess
import sys

import pytest

from neotask import __version__
from neotask.cli import main


@pytest.mark.parametrize("argv", [[], ["-h"], ["--help"], ["help"]])
def test_help_prints_usage(capsys, argv):
    assert main(argv) == 0

    out = capsys.readouterr().out
    assert "NeoTask CLI" in out
    assert "--version" in out
    assert "--benchmark" in out


@pytest.mark.parametrize("argv", [["-v"], ["--version"], ["version"]])
def test_version_prints_package_version(capsys, argv):
    assert main(argv) == 0

    assert capsys.readouterr().out.strip() == f"neotask {__version__}"


def test_unknown_command_returns_usage_error(capsys):
    assert main(["run"]) == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "未知命令: run" in captured.err
    assert "neotask --help" in captured.err


def test_python_dash_m_entry_point():
    result = subprocess.run(
        [sys.executable, "-m", "neotask", "--version"],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0
    assert result.stdout.strip() == f"neotask {__version__}"


class TestCliBenchmark:
    """验证 --benchmark 参数分发与帮助信息"""

    def test_help_lists_benchmark(self, capsys):
        exit_code = main([])
        assert exit_code == 0
        output = capsys.readouterr().out
        assert "--benchmark" in output
        assert "--executor" in output

    def test_benchmark_flag(self, capsys):
        exit_code = main(["--benchmark", "--tasks", "6", "--concurrency", "2", "--json"])
        assert exit_code == 0

        data = json.loads(capsys.readouterr().out)
        assert data["tasks"] == 6
        assert data["succeeded"] == 6
        assert data["warmup"] == 0
        assert data["payload_template"] is None

    def test_benchmark_subcommand_alias(self, capsys):
        exit_code = main(["benchmark", "--tasks", "4", "--concurrency", "2", "--json"])
        assert exit_code == 0
        assert json.loads(capsys.readouterr().out)["tasks"] == 4

    def test_benchmark_passes_custom_parameters(self, capsys):
        exit_code = main(
            [
                "--benchmark",
                "--tasks",
                "5",
                "--concurrency",
                "2",
                "--warmup",
                "2",
                "--payload",
                '{"size": 3}',
                "--json",
            ]
        )
        assert exit_code == 0

        data = json.loads(capsys.readouterr().out)
        assert data["warmup"] == 2
        assert data["payload_template"] == {"size": 3}


class TestCliWebui:
    """验证 webui 子命令分发与参数校验"""

    def test_help_lists_webui(self, capsys):
        assert main([]) == 0
        output = capsys.readouterr().out
        assert "webui" in output
        assert "--executor" in output

    @pytest.mark.parametrize("command", ["webui", "--webui"])
    def test_webui_dispatches_remaining_arguments(self, monkeypatch, command):
        import neotask.cli.commands.webui as webui_module

        captured = {}

        def fake_main(argv):
            captured["argv"] = argv
            return 7

        monkeypatch.setattr(webui_module, "main", fake_main)

        assert main([command, "--executor", "tasks:handle"]) == 7
        assert captured["argv"] == ["--executor", "tasks:handle"]

    def test_webui_requires_executor(self):
        from neotask.cli.commands.webui import main as webui_main

        with pytest.raises(SystemExit) as excinfo:
            webui_main([])
        assert excinfo.value.code == 2

    def test_webui_rejects_invalid_executor(self, capsys):
        pytest.importorskip("fastapi")
        pytest.importorskip("uvicorn")
        from neotask.cli.commands.webui import main as webui_main

        assert webui_main(["--executor", "notarget"]) == 2
        assert "加载执行器失败" in capsys.readouterr().err

    def test_webui_redis_storage_requires_url(self):
        from neotask.cli.commands.webui import main as webui_main

        with pytest.raises(SystemExit) as excinfo:
            webui_main(["--executor", "tasks:handle", "--storage", "redis"])
        assert excinfo.value.code == 2

    def test_webui_metrics_flags(self):
        from neotask.cli.commands.webui import _build_parser

        parser = _build_parser()
        default = parser.parse_args(["--executor", "tasks:handle"])
        custom = parser.parse_args([
            "--executor", "tasks:handle", "--metrics", "--metrics-path", "/prom"
        ])
        assert default.metrics is False
        assert default.metrics_path == "/metrics"
        assert custom.metrics is True
        assert custom.metrics_path == "/prom"

    def test_build_config_selects_backend(self):
        from neotask.cli.commands.webui import _build_config, _build_parser

        parser = _build_parser()
        memory = _build_config(parser.parse_args(["--executor", "tasks:handle"]))
        sqlite = _build_config(parser.parse_args(
            ["--executor", "tasks:handle", "--storage", "sqlite", "--sqlite-path", "/tmp/x.db"]
        ))
        redis = _build_config(parser.parse_args(
            ["--executor", "tasks:handle", "--storage", "redis", "--redis-url", "redis://127.0.0.1:6379/0"]
        ))
        assert memory.storage_type == "memory"
        assert sqlite.storage_type == "sqlite"
        assert sqlite.sqlite_path == "/tmp/x.db"
        assert redis.storage_type == "redis"
