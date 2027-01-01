"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: main.py
@Description: CLI 入口 - 提供 --benchmark / --version / --help
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/10
"""

import sys
from typing import Optional, Sequence

_HELP = """NeoTask CLI

用法：
  neotask webui --executor M:F    启动单节点任务操作台（查看任务、signal/cancel/retry）
  neotask events [参数...]        只读查看持久化事件（sqlite / redis 事件存储）
  neotask analytics [参数...]     只读本地质量报表（按 task_type/session/group 聚合）
  neotask deadletters [操作...]   巡检 / 重放 / 清理事件或任务死信
  neotask diagnose [参数...]      导出脱敏诊断信息包（JSON）
  neotask worker [参数...]        单机多进程受管启动（workers > 1 仅 Redis）
  neotask worker status --state-file FILE  查看多进程聚合指标
  neotask cluster status --redis-url URL   只读查看节点心跳与进程摘要
  neotask backup|restore|migrate  存储逻辑归档、恢复与迁移（sqlite/redis）
  neotask storage compact --sqlite-path FILE   SQLite 空间整理（可加 --vacuum）
  neotask --benchmark [参数...]   运行轻量性能自测（用自己的 executor 验证吞吐/延迟）
  neotask benchmark [参数...]     同上（子命令写法）
  neotask --version               显示版本号
  neotask --help                  显示本帮助

事件参数（neotask events --help 查看全部）：
  --storage sqlite|redis  事件存储后端（默认 sqlite）
  --sqlite-path PATH      sqlite 数据库路径
  --redis-url URL         redis 连接地址
  --task-id ID            只看某个任务的事件
  --after N               只返回序号大于 N 的事件
  --limit N               最多返回条数（默认 100）
  --event-type TYPE       按事件类型过滤，可重复传入
  --json                  输出 JSON，便于脚本消费

死信操作（neotask deadletters --help 查看全部）：
  list|count|status       巡检事件死信；任务死信需 --kind task 且存储为 redis
  replay --event-id ID    重放单条事件死信
  purge --yes             清理死信（必须显式确认）

诊断参数（neotask diagnose --help 查看全部）：
  --storage sqlite|redis  离线读取的任务存储
  --output FILE           写入文件；默认 - 输出到 stdout

基准参数（与 python -m neotask.benchmark 完全一致）：
  --executor MODULE:FUNC  执行器，如 my_tasks:handle 或 ./bench.py:my_task
  --tasks N               测量的任务数（默认 200）
  --concurrency N         Worker 并发数（默认 10）
  --warmup N              预热任务数（默认 0）
  --payload JSON          任务数据模板（默认 {"index": i}）
  --timeout S             等待完成的超时时间（秒，默认 120）
  --no-prefetch           关闭 Worker 预取
  --json                  输出 JSON，便于 CI/脚本消费
"""


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI 分发入口，返回进程退出码。"""
    args = list(sys.argv[1:] if argv is None else argv)

    if not args or args[0] in ("-h", "--help", "help"):
        print(_HELP)
        return 0

    if args[0] in ("-v", "--version", "version"):
        from neotask import __version__

        print(f"neotask {__version__}")
        return 0

    if args[0] in ("webui", "--webui"):
        # 延迟导入：仅在启动操作台时加载 Web UI 依赖
        from neotask.cli.commands.webui import main as webui_main

        return webui_main(args[1:])

    if args[0] in ("events", "--events"):
        # 延迟导入：只有真正读事件时才加载存储依赖
        from neotask.cli.commands.events import main as events_main

        return events_main(args[1:])

    if args[0] in ("analytics", "--analytics"):
        # 延迟导入：只读消费持久化事件生成质量报表
        from neotask.cli.commands.analytics import main as analytics_main

        return analytics_main(args[1:])

    if args[0] in ("deadletters", "--deadletters", "dlq"):
        from neotask.cli.commands.deadletters import main as dlq_main

        return dlq_main(args[1:])

    if args[0] in ("diagnose", "--diagnose"):
        from neotask.cli.commands.diagnose import main as diagnose_main

        return diagnose_main(args[1:])

    if args[0] in ("worker", "--worker"):
        from neotask.cli.commands.worker import main as worker_main

        return worker_main(args[1:])

    if args[0] in ("cluster", "--cluster"):
        from neotask.cli.commands.cluster import main as cluster_main

        return cluster_main(args[1:])

    if args[0] in ("backup", "restore", "migrate", "storage"):
        from neotask.cli.commands.storage import main as storage_main

        if args[0] == "storage":
            return storage_main(args[1:])
        return storage_main([args[0], *args[1:]])

    if args[0] in ("--benchmark", "benchmark"):
        # 延迟导入：只有真正跑基准时才加载任务池依赖
        from neotask.benchmark import main as benchmark_main

        return benchmark_main(args[1:], prog="neotask --benchmark")

    print(f"未知命令: {args[0]}", file=sys.stderr)
    print("使用 neotask --help 查看可用命令。", file=sys.stderr)
    return 2
