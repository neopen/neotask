"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: process_supervisor.py
@Description: v1.9 单机多进程受管启动器（control + workers，Redis 共享队列/锁/心跳）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import json
import multiprocessing
import os
import signal
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from neotask.common.logger import critical, error, info, warning

_SUM_KEYS = (
    "completed",
    "failed",
    "cancelled",
    "active_workers",
    "worker_concurrency",
    "retry_queue_size",
    "unenqueued_pending",
    "group_deferrals_total",
)
_SHARED_KEYS = (
    "pending",
    "running",
    "waiting",
    "queue_depth_by_priority",
    "oldest_pending_age_seconds",
    "storage_backend",
    "storage_healthy",
    "checkpoint_count",
    "context_key_count",
    "event_store",
)
_RESTART_WINDOW = 60.0
_MAX_RESTARTS = 5


@dataclass
class _Child:
    index: int
    role: str
    process: Any
    conn: Any
    restarts: int = 0
    restart_times: List[float] = field(default_factory=list)
    metrics: Optional[Dict[str, Any]] = None
    ready: bool = False


def validate_workers(storage: str, workers: int) -> None:
    if workers < 1:
        raise ValueError("workers 必须 >= 1")
    if workers > 1 and storage != "redis":
        raise ValueError("多进程（workers > 1）仅支持 Redis 存储与 Redis 锁")


def aggregate_metrics(
    snapshots: Dict[int, Dict[str, Any]],
    processes: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """按“进程级求和、共享存储取 control”规则汇总指标。"""
    if not snapshots:
        return {"processes": processes, "aggregate": {}}
    control = snapshots.get(0) or next(iter(snapshots.values()))
    aggregate: Dict[str, Any] = {key: control.get(key) for key in _SHARED_KEYS}
    for key in _SUM_KEYS:
        aggregate[key] = sum(int(snapshot.get(key) or 0) for snapshot in snapshots.values())

    lock_total = {
        "renew_fail": {},
        "regrab_total": 0,
        "lost_total": 0,
        "lost_uncertain_total": 0,
        "stale_fence_total": 0,
    }
    internal = {}
    for snapshot in snapshots.values():
        lock = snapshot.get("lock_metrics") or {}
        renew = lock.get("renew_fail") or {}
        for reason, value in renew.items():
            lock_total["renew_fail"][reason] = lock_total["renew_fail"].get(reason, 0) + int(
                value or 0
            )
        for key in (
            "regrab_total",
            "lost_total",
            "lost_uncertain_total",
            "stale_fence_total",
        ):
            lock_total[key] += int(lock.get(key) or 0)
        for source, value in (snapshot.get("internal_requeues") or {}).items():
            internal[source] = internal.get(source, 0) + int(value or 0)
    for key in ("group_running", "group_deferrals"):
        merged: Dict[str, int] = {}
        for snapshot in snapshots.values():
            for group, value in (snapshot.get(key) or {}).items():
                merged[group] = merged.get(group, 0) + int(value or 0)
        aggregate[key] = merged
    aggregate["lock_metrics"] = lock_total
    aggregate["internal_requeues"] = internal
    aggregate["node_id"] = control.get("node_id")
    return {
        "updated_at": datetime.now().astimezone().isoformat(),
        "processes": processes,
        "aggregate": aggregate,
    }


def _child_config(
    index: int,
    role: str,
    args: Dict[str, Any],
) -> Any:
    from neotask.models.config import (
        SchedulerConfig,
        StorageType,
        TaskPoolConfig,
    )

    storage = StorageType.coerce(args["storage"])
    if role == "control":
        return SchedulerConfig(
            storage_type=storage,
            sqlite_path=args["sqlite_path"] or "/data/neotask.db",
            redis_url=args["redis_url"],
            worker_concurrency=args["concurrency"],
            maintenance_enabled=True,
            event_dispatcher_enabled=True,
            startup_recovery_enabled=True,
            shutdown_drain_scope="local",
        )

    config = TaskPoolConfig(
        storage_type=storage,
        sqlite_path=args["sqlite_path"] or "/data/neotask.db",
        redis_url=args["redis_url"],
        worker_concurrency=args["concurrency"],
        maintenance_enabled=False,
        event_dispatcher_enabled=False,
        startup_recovery_enabled=False,
        shutdown_drain_scope="local",
    )
    if storage == StorageType.REDIS:
        config.lock_type = "redis"
    return config


def _child_main(
    index: int,
    role: str,
    args: Dict[str, Any],
    conn: Any,
) -> None:
    os.environ["NEOTASK_LOG_TAG"] = f"w{index}"
    from neotask.common.logger import set_process_tag

    set_process_tag(f"w{index}")
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            signal.signal(sig, signal.SIG_IGN)
        except (ValueError, OSError, AttributeError):
            continue

    app = None
    try:
        from neotask.api.task_scheduler import TaskScheduler
        from neotask.benchmark import load_executor

        executor = load_executor(args["executor"])
        config = _child_config(index, role, args)
        if role == "control":
            app = TaskScheduler(executor, config=config)
        else:
            from neotask import TaskPool

            app = TaskPool(executor, config)
        app.start()
        conn.send(("ready", index, role, os.getpid()))
    except Exception as exc:
        try:
            conn.send(("error", index, f"{type(exc).__name__}: {exc}"))
        except Exception:
            pass
        return

    last_metrics = 0.0
    try:
        while True:
            try:
                if conn.poll(0.5):
                    message = conn.recv()
                    if isinstance(message, tuple) and message[0] == "drain":
                        break
                    if isinstance(message, tuple) and message[0] == "metrics_request":
                        try:
                            conn.send(("metrics", index, app.get_metrics()))
                        except (EOFError, OSError, BrokenPipeError):
                            break
            except (EOFError, OSError):
                break
            interval = float(args["metrics_interval"])
            if interval > 0 and time.time() - last_metrics >= interval:
                try:
                    conn.send(("metrics", index, app.get_metrics()))
                except (EOFError, OSError, BrokenPipeError):
                    break
                last_metrics = time.time()
    finally:
        try:
            app.shutdown(
                graceful=True,
                timeout=float(args["shutdown_timeout"]),
            )
        except Exception as exc:
            error(f"Worker {index} shutdown failed: {exc}")
        try:
            conn.send(("stopped", index))
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


class ProcessSupervisor:
    """单机多进程受管启动器。

    control 进程运行 TaskScheduler（周期任务/维护/事件消费者），其余进程只执行
    任务；写入 state file 的指标按进程级求和、共享队列取 control 快照。
    """

    def __init__(
        self,
        *,
        executor: str,
        workers: int = 1,
        storage: str = "redis",
        sqlite_path: Optional[str] = None,
        redis_url: Optional[str] = None,
        concurrency: int = 10,
        shutdown_timeout: float = 30.0,
        metrics_interval: float = 5.0,
        state_file: Optional[str] = None,
    ) -> None:
        validate_workers(storage, workers)
        if storage == "redis" and not redis_url:
            raise ValueError("Redis 存储需要 --redis-url")
        if concurrency < 1:
            raise ValueError("concurrency 必须 >= 1")
        if shutdown_timeout <= 0:
            raise ValueError("shutdown_timeout 必须 > 0")
        if metrics_interval < 0:
            raise ValueError("metrics_interval 不能为负")
        self._workers = workers
        self._state_file = state_file
        self._args: Dict[str, Any] = {
            "executor": executor,
            "storage": storage,
            "sqlite_path": sqlite_path,
            "redis_url": redis_url,
            "concurrency": concurrency,
            "shutdown_timeout": shutdown_timeout,
            "metrics_interval": metrics_interval,
        }
        self._ctx = multiprocessing.get_context("spawn")
        self._children: Dict[int, _Child] = {}
        self._stop = threading.Event()
        self._failed = False

    def run(self) -> int:
        previous = self._install_signal_handlers()
        try:
            self._spawn(0, "control")
            self._wait_ready(0)
            for index in range(1, self._workers):
                self._spawn(index, "worker")
                self._wait_ready(index)
            info(
                f"NeoTask supervisor started: workers={self._workers}, "
                f"storage={self._args['storage']}"
            )
            self._monitor()
        except Exception as exc:
            critical(f"NeoTask supervisor failed: {exc}")
            self._failed = True
        finally:
            self._drain()
            self._restore_signal_handlers(previous)
            self._write_state()
        if self._failed:
            return 1
        info("NeoTask supervisor stopped")
        return 0

    def _spawn(self, index: int, role: str) -> None:
        parent_conn, child_conn = self._ctx.Pipe(duplex=True)
        process = self._ctx.Process(
            target=_child_main,
            args=(index, role, self._args, child_conn),
            name=f"neotask-w{index}",
        )
        process.start()
        child_conn.close()
        existing = self._children.get(index)
        restarts = existing.restarts if existing else 0
        times = existing.restart_times if existing else []
        self._children[index] = _Child(
            index=index,
            role=role,
            process=process,
            conn=parent_conn,
            restarts=restarts,
            restart_times=times,
        )

    def _wait_ready(self, index: int, timeout: float = 60.0) -> None:
        child = self._children[index]
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if child.conn.poll(0.2):
                    message = child.conn.recv()
                    if message[0] == "ready":
                        child.ready = True
                        return
                    if message[0] == "error":
                        raise RuntimeError(f"process {index} failed: {message[2]}")
                    if message[0] == "metrics":
                        child.metrics = message[2]
            except (EOFError, OSError):
                break
        raise RuntimeError(f"process {index} did not become ready")

    def _monitor(self) -> None:
        last_state = 0.0
        state_interval = max(1.0, float(self._args["metrics_interval"]))
        while not self._stop.is_set():
            for index in list(self._children):
                child = self._children[index]
                self._drain_messages(child)
                if child.process.is_alive() or self._stop.is_set():
                    continue
                code = child.process.exitcode
                if not self._restart_allowed(index):
                    critical(
                        f"NeoTask process {index} exited ({code}) too often; stopping supervisor"
                    )
                    self._failed = True
                    self._stop.set()
                    break
                warning(f"NeoTask process {index} exited ({code}); restarting")
                self._spawn(index, child.role)
                try:
                    self._wait_ready(index)
                except RuntimeError as exc:
                    critical(str(exc))
                    self._failed = True
                    self._stop.set()
                    break
            if time.time() - last_state >= state_interval:
                self._write_state()
                last_state = time.time()
            time.sleep(0.2)

    def _drain_messages(self, child: _Child) -> None:
        try:
            while child.conn.poll():
                message = child.conn.recv()
                if message[0] == "metrics":
                    child.metrics = message[2]
                elif message[0] == "stopped":
                    child.ready = False
        except (EOFError, OSError):
            pass

    def _restart_allowed(self, index: int) -> bool:
        now = time.time()
        child = self._children[index]
        child.restart_times = [
            item for item in child.restart_times if now - item <= _RESTART_WINDOW
        ]
        if len(child.restart_times) >= _MAX_RESTARTS:
            return False
        child.restart_times.append(now)
        child.restarts += 1
        return True

    def _drain(self) -> None:
        if not self._children:
            return
        for child in self._children.values():
            try:
                child.conn.send(("metrics_request",))
            except (EOFError, OSError):
                pass
        deadline = time.time() + 2.0
        while time.time() < deadline:
            for child in self._children.values():
                self._drain_messages(child)
            time.sleep(0.05)

        info("Draining NeoTask processes...")
        for child in self._children.values():
            try:
                child.conn.send(("drain",))
            except (EOFError, OSError):
                pass
        deadline = time.time() + float(self._args["shutdown_timeout"]) + 5
        for child in self._children.values():
            remaining = max(0.0, deadline - time.time())
            child.process.join(remaining)
        for child in self._children.values():
            if child.process.is_alive():
                warning(f"Process {child.index} did not stop in time; terminating")
                child.process.terminate()
                child.process.join(5)
            if child.process.is_alive():
                child.process.kill()
                child.process.join(5)
            try:
                child.conn.close()
            except Exception:
                pass

    def _write_state(self) -> None:
        if not self._state_file:
            return
        snapshots = {
            index: child.metrics for index, child in self._children.items() if child.metrics
        }
        processes = [
            {
                "index": child.index,
                "role": child.role,
                "pid": child.process.pid,
                "alive": child.process.is_alive(),
                "restarts": child.restarts,
            }
            for child in self._children.values()
        ]
        payload = aggregate_metrics(snapshots, processes)
        target = Path(self._state_file)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + ".tmp")
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False, default=str) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, target)

    def _install_signal_handlers(self):
        if threading.current_thread() is not threading.main_thread():
            return None
        previous = {}

        def _handler(signum, frame):
            warning(f"Received signal {signum}; draining")
            self._stop.set()

        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            sig = getattr(signal, name, None)
            if sig is None:
                continue
            try:
                previous[sig] = signal.getsignal(sig)
                signal.signal(sig, _handler)
            except (ValueError, OSError):
                continue
        return previous

    @staticmethod
    def _restore_signal_handlers(previous) -> None:
        if not previous:
            return
        for sig, handler in previous.items():
            try:
                signal.signal(sig, handler)
            except (ValueError, OSError):
                continue
