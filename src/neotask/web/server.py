"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: server.py
@Description: 内嵌只读 Web 运营台
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 18:19
"""

import asyncio
import inspect
import json
import math
import re
import secrets
import threading
import time
import webbrowser
from datetime import datetime
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse

from neotask.common.logger import error, info, warning

_STATUS_FIELDS = {
    "pending": "pending",
    "running": "running",
    "waiting": "waiting",
    "success": "completed",
    "failed": "failed",
    "cancelled": "cancelled",
}

# 明确的主题选项与调色板：UI、初始化和 WCAG 测试共用同一份颜色来源。
_THEME_OPTIONS = (
    ("light", "常规白"),
    ("dark", "中性暗灰"),
    ("green", "护眼浅绿"),
    ("black", "纯黑"),
)

_THEME_PALETTES = {
    "light": {
        "bg": "#f4f6fb", "surface": "#ffffff", "soft": "#f8faff", "hover": "#eef2ff",
        "border": "#dce3ee", "border-strong": "#7c899f", "control-border": "#7c899f",
        "text": "#172033", "muted": "#5d6b82", "faint": "#647186",
        "primary": "#514bd4", "primary-soft": "#eeedff", "cyan": "#08738f",
        "green": "#087b55", "green-soft": "#e5f5ed", "amber": "#8a5700",
        "amber-soft": "#fff4d6", "red": "#bc2949", "red-soft": "#ffebf0",
        "violet": "#7040bc", "violet-soft": "#f2ebff", "blue": "#275fb7",
        "blue-soft": "#e9f1ff", "action": "#514bd4", "on-action": "#ffffff",
        "shadow": "0 12px 36px rgba(40,55,95,.07)",
    },
    "dark": {
        "bg": "#17181b", "surface": "#202125", "soft": "#26272b", "hover": "#303136",
        "border": "#3a3c42", "border-strong": "#777b84", "control-border": "#777b84",
        "text": "#f1f2f4", "muted": "#b7bbc4", "faint": "#9da2ad",
        "primary": "#b5b1ff", "primary-soft": "#302e49", "cyan": "#70d4e8",
        "green": "#6bd6aa", "green-soft": "#1c3a31", "amber": "#f0c26d",
        "amber-soft": "#3b321f", "red": "#ff95a6", "red-soft": "#432831",
        "violet": "#c5a9ff", "violet-soft": "#352a48", "blue": "#96baff",
        "blue-soft": "#253754", "action": "#6660d5", "on-action": "#ffffff",
        "shadow": "0 16px 44px rgba(0,0,0,.22)",
    },
    "green": {
        "bg": "#edf3e9", "surface": "#f8fbf5", "soft": "#e7efe1", "hover": "#dce9d5",
        "border": "#cfdcc7", "border-strong": "#77866f", "control-border": "#77866f",
        "text": "#233027", "muted": "#52634f", "faint": "#5f705b",
        "primary": "#3f6b3c", "primary-soft": "#dfead8", "cyan": "#216a65",
        "green": "#2b6d46", "green-soft": "#dcebdc", "amber": "#835600",
        "amber-soft": "#f7efcf", "red": "#a83c3c", "red-soft": "#f5e1dc",
        "violet": "#68478c", "violet-soft": "#eae0f0", "blue": "#355f96",
        "blue-soft": "#dee9ee", "action": "#4a7044", "on-action": "#ffffff",
        "shadow": "0 12px 36px rgba(40,55,70,.07)",
    },
    "black": {
        "bg": "#000000", "surface": "#0a0a0a", "soft": "#121212", "hover": "#1e1e1e",
        "border": "#303030", "border-strong": "#858585", "control-border": "#858585",
        "text": "#f5f5f5", "muted": "#c4c4c4", "faint": "#a8a8a8",
        "primary": "#c5bfff", "primary-soft": "#26233f", "cyan": "#78d6e5",
        "green": "#73d6a7", "green-soft": "#153428", "amber": "#f0c576",
        "amber-soft": "#392f1d", "red": "#ff98a8", "red-soft": "#40252c",
        "violet": "#c8a9ff", "violet-soft": "#312642", "blue": "#9cbcff",
        "blue-soft": "#202f4b", "action": "#5b55d6", "on-action": "#ffffff",
        "shadow": "0 16px 44px rgba(0,0,0,.35)",
    },
}


def _build_theme_css() -> str:
    """由调色板生成主题变量，避免页面样式与对比度验证使用不同颜色。"""
    blocks = []
    for theme, _ in _THEME_OPTIONS:
        selector = ':root, [data-theme="light"]' if theme == "light" else f'[data-theme="{theme}"]'
        color_scheme = "dark" if theme in ("dark", "black") else "light"
        variables = "\n".join(f"            --{name}: {value};"
                              for name, value in _THEME_PALETTES[theme].items())
        blocks.append(f"        {selector} {{\n            color-scheme: {color_scheme};\n{variables}\n        }}")
    return "\n".join(blocks)


_DASHBOARD_HTML = r"""
<!DOCTYPE html>
<html lang="zh-CN" data-theme="light">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <meta name="color-scheme" content="light">
    <title>NeoTask · 任务运营台</title>
    <script>
        const themeNames = ['light', 'dark', 'green', 'black'];
        let savedTheme = null;
        try { savedTheme = localStorage.getItem('neotask-theme'); } catch (_) {}
        const initialTheme = themeNames.includes(savedTheme) ? savedTheme :
            (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
        document.documentElement.dataset.theme = initialTheme;
    </script>
    <script>
        const webuiConfig = __WEBUI_CONFIG__;
    </script>
    <style>
__THEME_CSS__
        * { box-sizing: border-box; scrollbar-width: thin; scrollbar-color: var(--border-strong) transparent; }
        body { margin: 0; min-width: 320px; background: var(--bg); color: var(--text);
            font: 14px/1.5 Inter,ui-sans-serif,system-ui,-apple-system,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
            -webkit-font-smoothing: antialiased; }
        button,input,select { font: inherit; }
        button,select { cursor: pointer; }
        button { color: inherit; }
        button:disabled { cursor: not-allowed; opacity: .45; }
        button,input,select { outline: none; }
        :focus-visible { outline: 3px solid var(--primary); }
        ::selection { background: var(--primary-soft); color: var(--primary); }
        ::-webkit-scrollbar { width: 9px; height: 9px; }
        ::-webkit-scrollbar-track { background: transparent; }
        ::-webkit-scrollbar-thumb { background: var(--border-strong); border: 2px solid var(--surface); border-radius: 10px; }
        .icon { width: 18px; height: 18px; fill: none; stroke: currentColor; stroke-width: 1.8;
            stroke-linecap: round; stroke-linejoin: round; flex: none; }
        .shell { max-width: 1480px; margin: auto; padding: 30px 34px 44px; }
        .topbar,.brand,.top-actions,.control-bar,.connection,.controls,.panel-title { display: flex; align-items: center; }
        .topbar { justify-content: space-between; gap: 20px; }
        .brand { gap: 13px; min-width: 0; }
        .logo { width: 44px; height: 44px; display: grid; place-items: center; border-radius: 14px;
            background: var(--action); color: var(--on-action); font-size: 21px; font-weight: 800;
            box-shadow: 0 8px 20px color-mix(in srgb,var(--action) 25%,transparent); }
        h1 { margin: 0; font-size: 20px; letter-spacing: -.4px; }
        .brand p { margin: 4px 0 0; color: var(--muted); font-size: 12px; }
        .top-actions { gap: 10px; }
        .theme-control { display: flex; align-items: center; gap: 8px; color: var(--muted); font-size: 12px; white-space: nowrap; }
        .theme-control label { font-weight: 600; }
        .theme-control select { color: var(--text); font-weight: 600; }
        .token-control { display: flex; align-items: center; gap: 6px; padding: 5px 6px 5px 10px;
            border: 1px solid var(--control-border); border-radius: 10px; background: var(--surface); }
        .token-control[hidden] { display: none; }
        .token-control label { color: var(--muted); font-size: 11px; font-weight: 600; white-space: nowrap; }
        .token-control input { width: 132px; padding: 5px 7px; color: var(--text); background: var(--soft);
            border: 1px solid var(--border); border-radius: 7px; font-size: 12px; }
        .token-control .btn { min-height: 30px; padding: 4px 10px; }
        .node-pill { display: flex; align-items: center; gap: 8px; max-width: 270px; padding: 8px 12px;
            border: 1px solid var(--border); border-radius: 10px; background: var(--surface); color: var(--muted); font-size: 12px; }
        .node-pill strong { color: var(--text); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
        .live-dot { width: 7px; height: 7px; border-radius: 50%; background: var(--green);
            box-shadow: 0 0 0 4px var(--green-soft); flex: none; }
        .live-dot.paused { background: var(--amber); box-shadow: 0 0 0 4px var(--amber-soft); }
        .icon-btn { width: 40px; height: 40px; display: grid; place-items: center; border: 1px solid var(--control-border);
            border-radius: 11px; background: var(--surface); transition: .18s; }
        .icon-btn:hover { background: var(--hover); border-color: var(--border-strong); }
        .control-bar { justify-content: space-between; gap: 16px; margin: 25px 0 18px; padding: 13px 16px;
            border: 1px solid var(--border); border-radius: 14px; background: var(--surface); }
        .connection { gap: 10px; min-width: 0; }
        .connection-text { font-size: 13px; font-weight: 650; }
        .updated { margin-top: 1px; color: var(--muted); font-size: 12px; }
        .controls { gap: 8px; flex-wrap: wrap; justify-content: flex-end; }
        .btn { min-height: 36px; display: inline-flex; align-items: center; justify-content: center; gap: 7px;
            padding: 7px 12px; border: 1px solid var(--control-border); border-radius: 9px; background: var(--surface);
            font-size: 12px; font-weight: 600; white-space: nowrap; transition: .18s; }
        .btn:hover:not(:disabled) { background: var(--hover); border-color: var(--border-strong); }
        .btn:active:not(:disabled) { transform: translateY(1px); }
        .btn.primary { color: var(--on-action); border-color: transparent; background: var(--action); }
        .btn.primary:hover:not(:disabled) { background: var(--action); border-color: transparent; }
        .btn.danger { color: var(--red); border-color: color-mix(in srgb,var(--red) 45%,transparent); background: var(--red-soft); }
        .btn.danger:hover:not(:disabled) { background: var(--red-soft); border-color: var(--red); }
        .btn .icon { width: 15px; height: 15px; }
        .select-wrap { position: relative; }
        .select-wrap select { appearance: none; min-height: 36px; padding: 7px 31px 7px 11px; color: var(--text);
            background: var(--surface); border: 1px solid var(--control-border); border-radius: 9px; font-size: 12px; }
        .select-wrap option { color: var(--text); background: var(--surface); }
        .select-wrap::after { content: ""; position: absolute; right: 12px; top: 14px; width: 6px; height: 6px;
            border-right: 1.5px solid var(--muted); border-bottom: 1.5px solid var(--muted); transform: rotate(45deg); pointer-events: none; }
        .error-banner { display: none; align-items: center; gap: 12px; margin-bottom: 18px; padding: 13px 16px;
            color: var(--red); background: var(--red-soft); border: 1px solid color-mix(in srgb,var(--red) 25%,transparent); border-radius: 12px; }
        .error-banner.visible { display: flex; animation: slide-in .2s ease-out; }
        .error-copy { flex: 1; min-width: 0; }
        .error-copy strong,.error-copy span { display: block; }
        .error-copy span { font-size: 12px; }
        .kpis { display: grid; grid-template-columns: repeat(4,minmax(0,1fr)); gap: 15px; }
        .kpi { position: relative; overflow: hidden; padding: 20px; border: 1px solid var(--border); border-radius: 16px;
            background: var(--surface); box-shadow: var(--shadow); animation: rise-in .35s both; }
        .kpi:nth-child(2) { animation-delay: .04s; } .kpi:nth-child(3) { animation-delay: .08s; } .kpi:nth-child(4) { animation-delay: .12s; }
        .kpi::after { content: ""; position: absolute; right: -34px; top: -38px; width: 90px; height: 90px;
            border-radius: 50%; background: var(--accent-soft); opacity: .75; }
        .kpi-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
        .kpi-label { color: var(--muted); font-size: 12px; }
        .kpi-icon { z-index: 1; width: 34px; height: 34px; display: grid; place-items: center; border-radius: 10px;
            color: var(--accent); background: var(--accent-soft); }
        .kpi-value { margin-top: 11px; font-size: 30px; line-height: 1.15; font-weight: 750; letter-spacing: -.8px; font-variant-numeric: tabular-nums; }
        .kpi-foot { margin-top: 8px; color: var(--muted); font-size: 11px; }
        .kpi-foot strong { color: var(--accent); }
        .total { --accent: var(--primary); --accent-soft: var(--primary-soft); }
        .queue { --accent: var(--cyan); --accent-soft: var(--blue-soft); }
        .workers { --accent: var(--green); --accent-soft: var(--green-soft); }
        .success { --accent: var(--violet); --accent-soft: var(--violet-soft); }
        .panel { overflow: hidden; margin-top: 18px; border: 1px solid var(--border); border-radius: 17px; background: var(--surface); box-shadow: var(--shadow); }
        .panel-head { padding: 20px 22px 15px; }
        .panel-title { gap: 9px; }
        .panel-title h2 { margin: 0; font-size: 15px; }
        .readonly { padding: 2px 7px; color: var(--muted); background: var(--soft); border: 1px solid var(--border); border-radius: 5px; font-size: 10px; }
        .panel-subtitle { margin: 5px 0 0; color: var(--muted); font-size: 11px; }
        .chips { display: flex; flex-wrap: wrap; gap: 7px; padding: 0 22px 17px; }
        .chip { display: inline-flex; align-items: center; gap: 7px; padding: 7px 10px; color: var(--muted);
            background: var(--surface); border: 1px solid var(--control-border); border-radius: 9px; font-size: 11px; transition: .18s; }
        .chip:hover { color: var(--text); background: var(--hover); }
        .chip.active { color: var(--primary); background: var(--primary-soft); border-color: var(--primary); font-weight: 650; }
        .chip-dot { width: 6px; height: 6px; border-radius: 50%; background: var(--dot,var(--faint)); }
        .chip-count { font-variant-numeric: tabular-nums; }
        .toolbar { display: flex; align-items: center; gap: 9px; padding: 14px 22px; background: var(--soft);
            border-top: 1px solid var(--border); border-bottom: 1px solid var(--border); }
        .search { position: relative; flex: 1; max-width: 390px; }
        .search .icon { position: absolute; left: 11px; top: 10px; width: 16px; height: 16px; color: var(--faint); }
        .search input { width: 100%; height: 36px; padding: 8px 33px 8px 35px; color: var(--text);
            background: var(--surface); border: 1px solid var(--control-border); border-radius: 9px; font-size: 12px; }
        .search input::placeholder { color: var(--faint); }
        .search-clear { display: none; position: absolute; right: 6px; top: 6px; width: 24px; height: 24px;
            place-items: center; color: var(--muted); background: transparent; border: 0; border-radius: 6px; }
        .search-clear.visible { display: grid; }
        .toolbar-spacer { flex: 1; }
        .result-count { color: var(--muted); font-size: 11px; white-space: nowrap; }
        .table-wrap { position: relative; min-height: 260px; overflow-x: auto; }
        table { width: 100%; min-width: 940px; border-collapse: collapse; table-layout: fixed; }
        th { padding: 12px 16px; color: var(--muted); background: var(--surface); border-bottom: 1px solid var(--border);
            text-align: left; text-transform: uppercase; letter-spacing: .6px; font-size: 10px; }
        th:first-child,td:first-child { padding-left: 22px; } th:last-child,td:last-child { padding-right: 22px; }
        td { padding: 14px 16px; border-bottom: 1px solid var(--border); vertical-align: middle; font-size: 12px; transition: background .15s; }
        tbody tr:last-child td { border-bottom: 0; } tbody tr:hover td { background: var(--soft); }
        .task-link { padding: 0; color: var(--primary); background: transparent; border: 0; text-align: left;
            font: 600 11px ui-monospace,SFMono-Regular,Consolas,monospace; word-break: break-all; }
        .task-link:hover { text-decoration: underline; }
        .task-name { max-width: 210px; margin-top: 4px; overflow: hidden; color: var(--muted); font-size: 10px; text-overflow: ellipsis; white-space: nowrap; }
        .badge { display: inline-flex; align-items: center; gap: 6px; padding: 4px 8px; border-radius: 7px;
            color: var(--status-color); background: var(--status-bg); font-size: 10px; font-weight: 650; white-space: nowrap; }
        .badge::before { content: ""; width: 5px; height: 5px; border-radius: 50%; background: currentColor; }
        .status-pending { --status-color: var(--amber); --status-bg: var(--amber-soft); }
        .status-running { --status-color: var(--blue); --status-bg: var(--blue-soft); }
        .status-running::before { animation: pulse 1.6s infinite; }
        .status-waiting { --status-color: var(--violet); --status-bg: var(--violet-soft); }
        .status-success { --status-color: var(--green); --status-bg: var(--green-soft); }
        .status-failed { --status-color: var(--red); --status-bg: var(--red-soft); }
        .status-cancelled { --status-color: var(--muted); --status-bg: var(--soft); }
        .priority { display: inline-flex; align-items: center; gap: 5px; color: var(--muted); font-size: 11px; }
        .priority-bars { display: inline-flex; align-items: flex-end; gap: 2px; height: 11px; }
        .priority-bars i { width: 3px; border-radius: 1px; background: var(--border-strong); }
        .priority-bars i:nth-child(1) { height: 4px; } .priority-bars i:nth-child(2) { height: 7px; } .priority-bars i:nth-child(3) { height: 10px; }
        .priority-bars i.on { background: var(--primary); }
        .progress-meta { display: flex; justify-content: space-between; gap: 8px; margin-bottom: 6px; color: var(--muted); font-size: 10px; }
        .progress-meta span:last-child { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
        .progress-track { height: 4px; overflow: hidden; background: var(--border); border-radius: 4px; }
        .progress-fill { height: 100%; border-radius: inherit; background: var(--primary); transition: width .3s; }
        .time { color: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; white-space: nowrap; }
        .error-text { display: block; max-width: 150px; overflow: hidden; color: var(--red); font-size: 10px; text-overflow: ellipsis; white-space: nowrap; }
        .state { min-height: 250px; display: flex; flex-direction: column; align-items: center; justify-content: center; padding: 35px 20px; text-align: center; }
        .state-icon { width: 52px; height: 52px; display: grid; place-items: center; margin-bottom: 14px; color: var(--primary); background: var(--primary-soft); border-radius: 16px; }
        .state-icon .icon { width: 25px; height: 25px; }
        .state h3 { margin: 0; font-size: 14px; }
        .state p { max-width: 360px; margin: 7px 0 0; color: var(--muted); font-size: 12px; }
        .state .btn { margin-top: 16px; }
        .loading .table-wrap::after { content: ""; position: absolute; inset: 0; pointer-events: none;
            background: linear-gradient(90deg,transparent,color-mix(in srgb,var(--surface) 65%,transparent),transparent); animation: shimmer 1.1s infinite; }
        .pagination { display: flex; align-items: center; justify-content: space-between; gap: 14px; padding: 14px 22px;
            background: var(--soft); border-top: 1px solid var(--border); }
        .page-info,.page-number { color: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; }
        .page-actions { display: flex; align-items: center; gap: 8px; }
        .page-number { min-width: 68px; text-align: center; }
        .footer { display: flex; justify-content: space-between; gap: 12px; margin-top: 18px; color: var(--faint); font-size: 10px; }
        .footer span { display: inline-flex; align-items: center; gap: 6px; }
        dialog { width: min(620px,calc(100vw - 30px)); max-height: 80vh; padding: 0; color: var(--text); background: var(--surface);
            border: 1px solid var(--border); border-radius: 17px; box-shadow: var(--shadow); }
        dialog::backdrop { background: rgba(7,12,25,.52); backdrop-filter: blur(3px); }
        .dialog-head { display: flex; align-items: center; justify-content: space-between; padding: 18px 20px; border-bottom: 1px solid var(--border); }
        .dialog-head h3 { margin: 0; font-size: 14px; }
        .dialog-body { max-height: calc(80vh - 170px); overflow: auto; padding: 20px; }
        .dialog-actions { display: flex; flex-wrap: wrap; align-items: flex-end; gap: 10px; padding: 16px 20px 20px;
            border-top: 1px solid var(--border); background: var(--soft); }
        .dialog-actions .action-field { display: flex; flex-direction: column; gap: 5px; }
        .dialog-actions label { color: var(--muted); font-size: 10px; font-weight: 600; }
        .dialog-actions textarea,.dialog-actions input { min-height: 34px; padding: 7px 9px; color: var(--text);
            background: var(--surface); border: 1px solid var(--control-border); border-radius: 8px; font-size: 12px; }
        .dialog-actions textarea { width: 250px; min-height: 62px; resize: vertical;
            font: 11px/1.5 ui-monospace,SFMono-Regular,Consolas,monospace; }
        .dialog-actions input { width: 110px; }
        .dialog-actions .result-count { margin-left: auto; }
        .detail-grid { display: grid; grid-template-columns: repeat(2,minmax(0,1fr)); gap: 14px; }
        .detail-item label { display: block; margin-bottom: 4px; color: var(--muted); font-size: 10px; }
        .detail-item span { font-size: 12px; word-break: break-word; }
        .detail-section { margin-top: 18px; }
        .detail-section h4 { margin: 0 0 8px; color: var(--muted); font-size: 11px; }
        pre { max-height: 250px; overflow: auto; margin: 0; padding: 13px; color: var(--text); background: var(--soft);
            border: 1px solid var(--border); border-radius: 10px; font: 11px/1.65 ui-monospace,SFMono-Regular,Consolas,monospace; white-space: pre-wrap; word-break: break-word; }
        .spin { animation: spin .8s linear infinite; }
        .toast { position: fixed; left: 50%; bottom: 28px; z-index: 60; max-width: min(90vw,460px);
            padding: 11px 16px; color: var(--text); background: var(--surface); border: 1px solid var(--border-strong);
            border-radius: 10px; box-shadow: var(--shadow); font-size: 12px; font-weight: 600;
            opacity: 0; transform: translate(-50%,10px); pointer-events: none; transition: .22s; }
        .toast.visible { opacity: 1; transform: translate(-50%,0); }
        .toast.success { color: var(--green); background: var(--green-soft); border-color: color-mix(in srgb,var(--green) 45%,transparent); }
        .toast.error { color: var(--red); background: var(--red-soft); border-color: color-mix(in srgb,var(--red) 45%,transparent); }
        @keyframes spin { to { transform: rotate(360deg); } } @keyframes pulse { 50% { opacity: .35; } }
        @keyframes rise-in { from { opacity: 0; transform: translateY(7px); } to { opacity: 1; transform: none; } }
        @keyframes slide-in { from { opacity: 0; transform: translateY(-5px); } to { opacity: 1; transform: none; } }
        @keyframes shimmer { from { transform: translateX(-100%); } to { transform: translateX(100%); } }
        @media (max-width:1050px) { .shell { padding: 24px; } .kpis { grid-template-columns: repeat(2,minmax(0,1fr)); } .node-pill { display: none; } }
        @media (max-width:700px) {
            .shell { padding: 18px 14px 30px; } h1 { font-size: 17px; } .brand p { font-size: 10px; }
            .topbar { flex-wrap: wrap; } .top-actions { margin-left: auto; }
            .theme-control .select-wrap { min-width: 120px; }
            .logo { width: 39px; height: 39px; } .control-bar { align-items: flex-start; flex-direction: column; }
            .controls { width: 100%; justify-content: flex-start; } .controls .select-wrap { flex: 1; }
            .controls select { width: 100%; } .kpis { gap: 10px; } .kpi { padding: 15px; }
            .kpi-value { font-size: 25px; } .kpi-foot { font-size: 10px; }
            .panel-head { padding: 17px 15px 13px; } .chips { padding: 0 15px 14px; gap: 6px; } .chip { padding: 6px 8px; }
            .toolbar { flex-wrap: wrap; padding: 12px 15px; } .search { max-width: none; flex-basis: 100%; }
            .toolbar-spacer { display: none; } .result-count { flex: 1; }
            .table-wrap { min-height: 220px; overflow: visible; } table,tbody { display: block; min-width: 0; } thead { display: none; }
            tbody { padding: 10px; } tbody tr { display: grid; grid-template-columns: 1fr 1fr; gap: 11px 14px; padding: 14px;
                margin-bottom: 9px; background: var(--soft); border: 1px solid var(--border); border-radius: 12px; }
            td { display: block; min-width: 0; padding: 0 !important; border: 0; }
            td::before { content: attr(data-label); display: block; margin-bottom: 4px; color: var(--faint); font-size: 9px; text-transform: uppercase; letter-spacing: .5px; }
            td.task-cell { grid-column: 1/-1; } td.task-cell::before { display: none; } .task-name { max-width: 100%; }
            .state-row { display: block; padding: 0; border: 0; background: transparent; }
            .state-row td { grid-column: 1/-1; } .state-row td::before { display: none; }
            .state { min-height: 220px; } .pagination { padding: 12px 15px; } .page-info { max-width: 130px; }
            .footer { flex-direction: column; align-items: flex-start; } .detail-grid { grid-template-columns: 1fr; }
        }
        @media (prefers-reduced-motion:reduce) { *,*::before,*::after { animation-duration: .01ms !important; transition-duration: .01ms !important; } }
    </style>
</head>
<body>
    <svg width="0" height="0" style="position:absolute" aria-hidden="true">
        <symbol id="i-pause" viewBox="0 0 24 24"><path d="M8 5v14M16 5v14"/></symbol>
        <symbol id="i-play" viewBox="0 0 24 24"><path d="m8 5 11 7-11 7Z"/></symbol>
        <symbol id="i-refresh" viewBox="0 0 24 24"><path d="M20 7v5h-5M4 17v-5h5"/><path d="M6.1 8a7 7 0 0 1 11.6-2L20 8M4 16l2.3 2A7 7 0 0 0 18 16"/></symbol>
        <symbol id="i-alert" viewBox="0 0 24 24"><path d="M10.3 4.2 2.8 17a2 2 0 0 0 1.7 3h15a2 2 0 0 0 1.7-3L13.7 4.2a2 2 0 0 0-3.4 0Z"/><path d="M12 9v4m0 3v.1"/></symbol>
        <symbol id="i-layers" viewBox="0 0 24 24"><path d="m12 3 9 5-9 5-9-5 9-5Z"/><path d="m3 12 9 5 9-5M3 16l9 5 9-5"/></symbol>
        <symbol id="i-queue" viewBox="0 0 24 24"><path d="M4 6h16M4 12h16M4 18h10"/><circle cx="19" cy="18" r="2"/></symbol>
        <symbol id="i-workers" viewBox="0 0 24 24"><rect x="3" y="7" width="7" height="7" rx="2"/><rect x="14" y="10" width="7" height="7" rx="2"/><path d="M6.5 17v2m11-2v2M10 10.5h4"/></symbol>
        <symbol id="i-check" viewBox="0 0 24 24"><path d="m5 12 4 4L19 6"/></symbol>
        <symbol id="i-search" viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="m20 20-4-4"/></symbol>
        <symbol id="i-download" viewBox="0 0 24 24"><path d="M12 3v12m-5-5 5 5 5-5M4 20h16"/></symbol>
        <symbol id="i-left" viewBox="0 0 24 24"><path d="m14 6-6 6 6 6"/></symbol>
        <symbol id="i-right" viewBox="0 0 24 24"><path d="m10 6 6 6-6 6"/></symbol>
        <symbol id="i-close" viewBox="0 0 24 24"><path d="m6 6 12 12M18 6 6 18"/></symbol>
        <symbol id="i-lock" viewBox="0 0 24 24"><rect x="5" y="10" width="14" height="11" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3"/></symbol>
        <symbol id="i-empty" viewBox="0 0 24 24"><path d="M4 7h16v13H4zM8 4h8v3M4 12h16M10 16h4"/></symbol>
        <symbol id="i-info" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 11v6m0-10v.1"/></symbol>
    </svg>
    <main class="shell">
        <header class="topbar">
            <div class="brand"><div class="logo" aria-hidden="true">N</div>
                <div><h1>NeoTask 任务运营台</h1><p>单节点实时可观测 · 运维操作</p></div></div>
            <div class="top-actions"><div class="token-control" id="tokenControl" hidden>
                    <label for="tokenInput">令牌</label>
                    <input id="tokenInput" type="password" autocomplete="off" placeholder="X-NeoTask-Token" aria-label="写操作访问令牌">
                    <button class="btn" id="tokenSave" type="button">保存</button></div>
                <div class="node-pill"><span class="live-dot" id="nodeDot"></span><span>节点</span><strong id="nodeId">连接中</strong></div>
                <div class="theme-control"><label for="themeSelect">主题</label><div class="select-wrap"><select id="themeSelect">
                    <option value="light">常规白</option><option value="dark">中性暗灰</option>
                    <option value="green">护眼浅绿</option><option value="black">纯黑</option>
                </select></div></div></div>
        </header>
        <section class="control-bar" aria-label="轮询控制">
            <div class="connection"><span class="live-dot" id="pollDot"></span><div>
                <div class="connection-text" id="pollState">正在连接</div><div class="updated" id="updatedAt">等待首次数据</div></div></div>
            <div class="controls"><button class="btn" id="pollToggle" type="button"><svg class="icon"><use href="#i-pause"/></svg><span>暂停轮询</span></button>
                <div class="select-wrap"><select id="interval" aria-label="刷新间隔"><option value="2000">每 2 秒</option><option value="5000" selected>每 5 秒</option><option value="10000">每 10 秒</option><option value="30000">每 30 秒</option></select></div>
                <button class="btn primary" id="refreshButton" type="button"><svg class="icon" id="refreshIcon"><use href="#i-refresh"/></svg><span>立即刷新</span></button></div>
        </section>
        <div class="error-banner" id="errorBanner" role="alert" aria-live="assertive"><svg class="icon"><use href="#i-alert"/></svg>
            <div class="error-copy"><strong>数据读取失败</strong><span id="errorMessage">服务暂时不可用</span></div>
            <button class="btn" id="retryButton" type="button"><svg class="icon"><use href="#i-refresh"/></svg>重试</button></div>
        <section class="kpis" aria-label="关键指标">
            <article class="kpi total"><div class="kpi-head"><span class="kpi-label">任务总数</span><span class="kpi-icon"><svg class="icon"><use href="#i-layers"/></svg></span></div><div class="kpi-value" id="kpiTotal">--</div><div class="kpi-foot" id="kpiTotalFoot">等待数据</div></article>
            <article class="kpi queue"><div class="kpi-head"><span class="kpi-label">队列长度</span><span class="kpi-icon"><svg class="icon"><use href="#i-queue"/></svg></span></div><div class="kpi-value" id="kpiQueue">--</div><div class="kpi-foot" id="kpiQueueFoot">等待调度</div></article>
            <article class="kpi workers"><div class="kpi-head"><span class="kpi-label">活跃 Worker</span><span class="kpi-icon"><svg class="icon"><use href="#i-workers"/></svg></span></div><div class="kpi-value" id="kpiWorkers">--</div><div class="kpi-foot" id="kpiWorkersFoot">实时指标</div></article>
            <article class="kpi success"><div class="kpi-head"><span class="kpi-label">任务成功率</span><span class="kpi-icon"><svg class="icon"><use href="#i-check"/></svg></span></div><div class="kpi-value" id="kpiSuccess">--</div><div class="kpi-foot" id="kpiSuccessFoot">终态任务口径</div></article>
        </section>
        <section class="panel" aria-labelledby="tasksTitle">
            <div class="panel-head"><div class="panel-title"><h2 id="tasksTitle">任务明细</h2><span class="readonly">运维操作</span></div><p class="panel-subtitle">指标与筛选计数来自同一次统计快照</p></div>
            <div class="chips" id="statusChips" role="group" aria-label="按状态筛选">
                <button class="chip active" data-status="" type="button" aria-pressed="true"><span class="chip-dot"></span>全部<span class="chip-count" id="countAll">--</span></button>
                <button class="chip" data-status="pending" type="button" aria-pressed="false"><span class="chip-dot" style="--dot:var(--amber)"></span>待执行<span class="chip-count" id="countPending">--</span></button>
                <button class="chip" data-status="running" type="button" aria-pressed="false"><span class="chip-dot" style="--dot:var(--blue)"></span>运行中<span class="chip-count" id="countRunning">--</span></button>
                <button class="chip" data-status="waiting" type="button" aria-pressed="false"><span class="chip-dot" style="--dot:var(--violet)"></span>等待中<span class="chip-count" id="countWaiting">--</span></button>
                <button class="chip" data-status="success" type="button" aria-pressed="false"><span class="chip-dot" style="--dot:var(--green)"></span>已成功<span class="chip-count" id="countSuccess">--</span></button>
                <button class="chip" data-status="failed" type="button" aria-pressed="false"><span class="chip-dot" style="--dot:var(--red)"></span>失败<span class="chip-count" id="countFailed">--</span></button>
                <button class="chip" data-status="cancelled" type="button" aria-pressed="false"><span class="chip-dot" style="--dot:var(--muted)"></span>已取消<span class="chip-count" id="countCancelled">--</span></button>
            </div>
            <div class="toolbar"><div class="search"><svg class="icon"><use href="#i-search"/></svg><input id="searchInput" type="search" maxlength="120" placeholder="搜索任务 ID、类型或数据…" aria-label="搜索任务" autocomplete="off">
                <button class="search-clear" id="searchClear" type="button" aria-label="清除搜索"><svg class="icon" style="width:13px;height:13px"><use href="#i-close"/></svg></button></div>
                <div class="toolbar-spacer"></div><span class="result-count" id="resultCount">等待数据</span>
                <div class="select-wrap"><select id="pageSize" aria-label="每页条数"><option value="10">10 条 / 页</option><option value="25" selected>25 条 / 页</option><option value="50">50 条 / 页</option><option value="100">100 条 / 页</option></select></div>
                <button class="btn" id="exportButton" type="button" disabled><svg class="icon"><use href="#i-download"/></svg>导出本页</button></div>
            <div class="table-wrap" id="tableWrap"><table aria-label="任务列表">
                <colgroup><col style="width:25%"><col style="width:11%"><col style="width:11%"><col style="width:18%"><col style="width:16%"><col style="width:19%"></colgroup>
                <thead><tr><th>任务</th><th>状态</th><th>优先级</th><th>进度</th><th>创建时间</th><th>耗时 / 信息</th></tr></thead>
                <tbody id="taskRows"><tr class="state-row"><td colspan="6"><div class="state"><div class="state-icon"><svg class="icon"><use href="#i-refresh"/></svg></div><h3>正在读取任务</h3><p>首次加载通常只需要一瞬间</p></div></td></tr></tbody>
            </table></div>
            <div class="pagination"><span class="page-info" id="pageInfo">第 0–0 条</span><div class="page-actions">
                <button class="btn" id="prevPage" type="button" disabled><svg class="icon"><use href="#i-left"/></svg>上一页</button><span class="page-number" id="pageNumber">0 / 0</span>
                <button class="btn" id="nextPage" type="button" disabled>下一页<svg class="icon"><use href="#i-right"/></svg></button></div></div>
        </section>
        <footer class="footer"><span><svg class="icon"><use href="#i-lock"/></svg>写操作仅限信号 / 取消 / 重试，均记入审计日志</span><span><svg class="icon"><use href="#i-info"/></svg>NeoTask Embedded Observability</span></footer>
    </main>
    <div class="toast" id="toast" role="status" aria-live="polite"></div>
    <dialog id="taskDialog" aria-labelledby="dialogTitle"><div class="dialog-head"><h3 id="dialogTitle">任务详情</h3>
        <button class="icon-btn" id="dialogClose" type="button" aria-label="关闭详情"><svg class="icon"><use href="#i-close"/></svg></button></div><div class="dialog-body" id="dialogBody"></div>
        <div class="dialog-actions" id="dialogActions"></div></dialog>
    <script>
        'use strict';
        const $ = id => document.getElementById(id);
        const state = { status: '', search: '', limit: 25, offset: 0, total: 0, stats: null, tasks: [],
            loaded: false, failed: false, paused: false, interval: 5000, loading: false,
            timer: null, controller: null, requestId: 0 };
        const labels = { pending: '待执行', running: '运行中', waiting: '等待中', success: '已成功', failed: '失败', cancelled: '已取消' };
        const countIds = { all: 'countAll', pending: 'countPending', running: 'countRunning', waiting: 'countWaiting',
            success: 'countSuccess', failed: 'countFailed', cancelled: 'countCancelled' };
        const missing = value => value === null || value === undefined || value === '';
        const number = value => missing(value) || !Number.isFinite(Number(value)) ? '--' : Number(value).toLocaleString('zh-CN');
        const percent = value => missing(value) || !Number.isFinite(Number(value)) ? '--' : `${(Number(value) * 100).toFixed(1)}%`;
        const icon = name => `<svg class="icon" aria-hidden="true"><use href="#i-${name}"/></svg>`;
        const escapeHtml = value => String(value ?? '').replace(/[&<>"']/g, char =>
            ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
        const formatTime = value => { if (!value) return '--'; const date = new Date(value);
            return Number.isNaN(date.getTime()) ? '--' : date.toLocaleString('zh-CN', {hour12:false}); };
        const parseJson = value => { if (missing(value)) return null; if (typeof value !== 'string') return value;
            try { return JSON.parse(value); } catch (_) { return value; } };
        const taskName = task => { const data = parseJson(task.data);
            return data && typeof data === 'object' ? (data.name || data.type || data.task_name || '') : ''; };

        function applyTheme(theme, persist) {
            if (!themeNames.includes(theme)) return;
            document.documentElement.dataset.theme = theme;
            $('themeSelect').value = theme;
            if (persist) try { localStorage.setItem('neotask-theme', theme); } catch (_) {}
        }
        // 首次初始化沿用系统偏好；只有用户操作选择控件时才写入持久化存储。
        applyTheme(document.documentElement.dataset.theme, false);
        function updatePollUI() {
            $('pollDot').classList.toggle('paused', state.paused || state.failed);
            $('pollToggle').innerHTML = icon(state.paused ? 'play' : 'pause') + `<span>${state.paused ? '继续轮询' : '暂停轮询'}</span>`;
            $('pollState').textContent = state.failed ? '连接异常' : state.paused ? '轮询已暂停' :
                state.loading && !state.loaded ? '正在连接' : '实时监测中';
        }
        function showError(message) {
            $('errorMessage').textContent = message; $('errorBanner').classList.add('visible'); state.failed = true; updatePollUI();
        }
        let toastTimer = null;
        function showToast(message, kind) {
            const toast = $('toast');
            toast.textContent = message; toast.className = `toast visible ${kind || ''}`.trim();
            clearTimeout(toastTimer);
            toastTimer = setTimeout(() => { toast.classList.remove('visible'); }, 4200);
        }
        const tokenStore = {
            read() { try { return sessionStorage.getItem('neotask-token') || ''; } catch (_) { return ''; } },
            write(value) { try { value ? sessionStorage.setItem('neotask-token', value)
                : sessionStorage.removeItem('neotask-token'); } catch (_) {} }
        };
        function detailFromPayload(payload, fallback) {
            if (typeof payload === 'string') return payload;
            if (payload && typeof payload.detail === 'string') return payload.detail;
            if (Array.isArray(payload && payload.detail)) return payload.detail.map(item => item.msg || '参数无效').join('；');
            return fallback;
        }
        async function fetchJson(url, signal) {
            let response;
            try { response = await fetch(url, {signal, cache:'no-store'}); }
            catch (err) { if (err.name === 'AbortError') throw err;
                throw new Error('无法连接到 NeoTask 服务，请检查服务是否仍在运行。'); }
            let payload = null;
            try { payload = await response.json(); } catch (_) {}
            if (!response.ok) throw new Error(detailFromPayload(payload, `请求失败（HTTP ${response.status}）`));
            if (!payload || typeof payload !== 'object') throw new Error('服务返回了无法识别的数据。');
            return payload;
        }
        async function writeJson(url, body) {
            const headers = {'Content-Type': 'application/json'};
            const token = tokenStore.read();
            if (token) headers['X-NeoTask-Token'] = token;
            let response;
            try {
                response = await fetch(url, {method: 'POST', headers, body: JSON.stringify(body),
                    cache: 'no-store', credentials: 'same-origin'});
            } catch (_) {
                throw new Error('无法连接到 NeoTask 服务，请检查服务是否仍在运行。');
            }
            let payload = null;
            try { payload = await response.json(); } catch (_) {}
            if (!response.ok) {
                if (response.status === 401) throw new Error('令牌无效或缺失，请在页面顶部填写访问令牌后重试。');
                throw new Error(detailFromPayload(payload, `请求失败（HTTP ${response.status}）`));
            }
            return payload;
        }
        function setLoading(loading) {
            state.loading = loading; document.body.classList.toggle('loading', loading && !state.loaded);
            $('refreshIcon').classList.toggle('spin', loading); $('refreshButton').disabled = loading;
            $('refreshButton').setAttribute('aria-busy', String(loading)); updatePollUI();
        }
        function schedulePoll() { clearTimeout(state.timer); if (!state.paused && !document.hidden)
            state.timer = setTimeout(loadData, state.interval); }
        async function loadData() {
            if (state.controller) state.controller.abort();
            const controller = new AbortController(); state.controller = controller;
            const requestId = ++state.requestId;
            const params = new URLSearchParams({limit:String(state.limit), offset:String(state.offset)});
            if (state.status) params.set('status', state.status);
            if (state.search) params.set('search', state.search);
            setLoading(true); const scrollTop = $('tableWrap').scrollTop;
            try {
                const data = await fetchJson(`/api/tasks?${params}`, controller.signal);
                if (requestId !== state.requestId) return;
                state.stats = data.stats; state.tasks = Array.isArray(data.tasks) ? data.tasks : [];
                state.total = Number(data.total) || 0;
                if (state.offset > 0 && state.offset >= state.total) {
                    state.offset = state.total ? Math.max(0,(Math.ceil(state.total/state.limit)-1)*state.limit) : 0;
                    return loadData();
                }
                state.loaded = true; state.failed = false; $('errorBanner').classList.remove('visible');
                renderStats(data.stats); renderTasks();
                $('updatedAt').textContent = `更新于 ${new Date().toLocaleTimeString('zh-CN',{hour12:false})}`;
                $('tableWrap').scrollTop = scrollTop;
            } catch (err) {
                if (requestId !== state.requestId || err.name === 'AbortError') return;
                showError(err.message || '读取数据失败，请稍后重试。');
                if (!state.loaded) renderState('error');
                $('resultCount').textContent = state.loaded ? '显示上次成功数据' : '暂无可用数据';
                $('exportButton').disabled = true;
            } finally {
                if (requestId === state.requestId) { state.controller = null; setLoading(false); schedulePoll(); }
            }
        }
        function renderStats(stats) {
            $('kpiTotal').textContent = number(stats.total); $('kpiQueue').textContent = number(stats.queue_size);
            $('kpiWorkers').textContent = number(stats.active_workers); $('kpiSuccess').textContent = percent(stats.success_rate);
            $('kpiTotalFoot').textContent = `${number(stats.running)} 运行中 · ${number(stats.waiting)} 等待中`;
            $('kpiQueueFoot').textContent = missing(stats.retry_queue_size) ? '等待调度' : `${number(stats.retry_queue_size)} 个任务等待重试`;
            $('kpiWorkersFoot').textContent = missing(stats.worker_concurrency) ? '实时指标' : `并发上限 ${number(stats.worker_concurrency)}`;
            $('kpiSuccessFoot').textContent = `${number(stats.completed)} 成功 · ${number(stats.failed)} 失败`;
            $('nodeId').textContent = stats.node_id || '未知节点';
            $('nodeDot').title = stats.storage_backend ? `存储：${stats.storage_backend}` : '节点在线';
            $('countAll').textContent = number(stats.total);
            for (const status of Object.keys(labels)) $(countIds[status]).textContent = number(stats[status === 'success' ? 'completed' : status]);
        }
        function cell(text, label, className = '') {
            const td = document.createElement('td'); td.dataset.label = label; if (className) td.className = className;
            td.textContent = text ?? '--'; return td;
        }
        function renderTasks() {
            $('taskRows').replaceChildren();
            if (!state.tasks.length) renderState(state.search ? 'search' : state.status ? 'filtered' : 'empty');
            else for (const task of state.tasks) {
                const row = document.createElement('tr'); const taskCell = cell('', '任务', 'task-cell');
                const button = document.createElement('button'); button.type = 'button'; button.className = 'task-link';
                button.textContent = task.task_id || '--'; button.addEventListener('click', () => openTask(task)); taskCell.appendChild(button);
                const name = document.createElement('div'); name.className = 'task-name'; name.textContent = taskName(task) || '未命名任务'; taskCell.appendChild(name);
                row.appendChild(taskCell);
                const status = labels[task.status] ? task.status : 'cancelled'; const statusCell = cell('', '状态');
                const badge = document.createElement('span'); badge.className = `badge status-${status}`; badge.textContent = labels[status] || task.status || '未知';
                statusCell.appendChild(badge); row.appendChild(statusCell);
                const priority = Math.max(0,Math.min(3,Number(task.priority)||0)); const priorityCell = cell('', '优先级');
                const priorityWrap = document.createElement('span'); priorityWrap.className = 'priority';
                priorityWrap.innerHTML = `<span class="priority-bars">${[1,2,3].map(level => `<i class="${level <= priority ? 'on' : ''}"></i>`).join('')}</span>${['紧急','高','普通','低'][priority]}`;
                priorityCell.appendChild(priorityWrap); row.appendChild(priorityCell);
                const progress = Math.max(0,Math.min(1,Number(task.progress)||0)); const progressCell = cell('', '进度');
                const meta = document.createElement('div'); meta.className = 'progress-meta';
                const value = document.createElement('span'); value.textContent = percent(progress);
                const message = document.createElement('span'); message.textContent = task.progress_message || ''; message.title = task.progress_message || '';
                meta.append(value,message); const track = document.createElement('div'); track.className = 'progress-track';
                const fill = document.createElement('div'); fill.className = 'progress-fill'; fill.style.width = `${progress*100}%`; track.appendChild(fill);
                progressCell.append(meta,track); row.appendChild(progressCell); row.appendChild(cell(formatTime(task.created_at),'创建时间','time'));
                const infoCell = cell('','耗时 / 信息','time'); infoCell.textContent = missing(task.duration_ms) ? '--' : `${number(task.duration_ms)} ms`;
                const failure = task.error || task.failure_reason;
                if (failure) { const error = document.createElement('span'); error.className = 'error-text'; error.textContent = failure; error.title = failure; infoCell.appendChild(error); }
                row.appendChild(infoCell); $('taskRows').appendChild(row);
            }
            const start = state.total ? state.offset+1 : 0; const end = Math.min(state.offset+state.tasks.length,state.total);
            $('resultCount').textContent = state.search ? `搜索匹配 ${number(state.total)} 条` : `共 ${number(state.total)} 条任务`;
            $('pageInfo').textContent = `第 ${number(start)}–${number(end)} 条 / 共 ${number(state.total)} 条`;
            const pages = Math.max(1,Math.ceil(state.total/state.limit)); const current = state.total ? Math.floor(state.offset/state.limit)+1 : 0;
            $('pageNumber').textContent = `${current} / ${pages}`; $('prevPage').disabled = state.offset <= 0;
            $('nextPage').disabled = state.offset+state.limit >= state.total; $('exportButton').disabled = !state.tasks.length;
        }
        function renderState(kind) {
            const content = {
                empty: ['empty','这里还没有任务','新提交的任务会出现在这里，无需手动操作。'],
                filtered: ['empty','当前筛选暂无任务','调整状态筛选或搜索条件后再试。'],
                search: ['search','没有找到匹配任务','试试更短的关键词，或清除当前状态筛选。'],
                error: ['alert','暂时无法读取任务','这不是空列表。请检查服务连接后点击重试。']
            }[kind];
            $('taskRows').innerHTML = `<tr class="state-row"><td colspan="6"><div class="state"><div class="state-icon">${icon(content[0])}</div>
                <h3>${content[1]}</h3><p>${content[2]}</p>${kind === 'error' ? `<button class="btn" type="button" id="stateRetry">${icon('refresh')}重新读取</button>` : ''}</div></td></tr>`;
            if (kind === 'error') $('stateRetry').addEventListener('click',loadData);
            $('prevPage').disabled = true; $('nextPage').disabled = true; $('exportButton').disabled = true;
        }
        function renderDetail(task) {
            const details = [['状态',labels[task.status]||task.status],['优先级',task.priority],['节点',task.node_id],['重试次数',task.retry_count],
                ['创建时间',formatTime(task.created_at)],['开始时间',formatTime(task.started_at)],['完成时间',formatTime(task.completed_at)]];
            $('dialogBody').innerHTML = `<div class="detail-grid">${details.map(([label,value]) =>
                `<div class="detail-item"><label>${label}</label><span>${escapeHtml(missing(value)?'--':value)}</span></div>`).join('')}</div>
                <div class="detail-section"><h4>任务数据</h4><pre></pre></div><div class="detail-section"><h4>执行结果</h4><pre></pre></div>
                <div class="detail-section"><h4>失败原因</h4><pre></pre></div>`;
            const pres = $('dialogBody').querySelectorAll('pre');
            pres[0].textContent = JSON.stringify(parseJson(task.data),null,2) ?? '--';
            pres[1].textContent = JSON.stringify(parseJson(task.result),null,2) ?? '--';
            pres[2].textContent = task.error || task.failure_reason || '--';
            renderActions(task);
        }
        function actionField(label, node) {
            const wrap = document.createElement('div'); wrap.className = 'action-field';
            const text = document.createElement('label'); text.textContent = label;
            wrap.append(text, node); return wrap;
        }
        function actionButton(label, className, handler) {
            const button = document.createElement('button'); button.type = 'button';
            button.className = `btn ${className}`.trim(); button.textContent = label;
            button.addEventListener('click', () => handler(button)); return button;
        }
        const actionDone = { signal: '已发送信号', cancel: '已取消', retry: '已触发重试' };
        function renderActions(task) {
            const target = $('dialogActions'); target.replaceChildren();
            const status = String(task.status || '');
            if (status === 'waiting') {
                const payloadInput = document.createElement('textarea');
                payloadInput.placeholder = '可选：信号载荷 JSON，例如 {"approved": true}';
                payloadInput.setAttribute('aria-label','信号载荷 JSON');
                target.appendChild(actionField('信号载荷（可选 JSON）', payloadInput));
                target.appendChild(actionButton('发送信号','primary', button => {
                    const body = {}; const raw = payloadInput.value.trim();
                    if (raw) {
                        let payload;
                        try { payload = JSON.parse(raw); }
                        catch (_) { showToast('信号载荷必须是有效 JSON', 'error'); return; }
                        body.payload = payload;
                    }
                    performAction(task, 'signal', body, button);
                }));
            }
            if (['pending','running','waiting'].includes(status)) {
                target.appendChild(actionButton('取消任务','danger', button => {
                    if (window.confirm(`确认取消任务 ${task.task_id}？取消后不可恢复。`))
                        performAction(task, 'cancel', {}, button);
                }));
            }
            if (['failed','cancelled'].includes(status)) {
                const delayInput = document.createElement('input'); delayInput.type = 'number';
                delayInput.min = '0'; delayInput.max = '86400'; delayInput.step = '1'; delayInput.value = '0';
                delayInput.setAttribute('aria-label','重试延迟秒数');
                target.appendChild(actionField('延迟重试（秒）', delayInput));
                target.appendChild(actionButton('重试任务','primary', button => {
                    const delay = Number(delayInput.value || 0);
                    if (!Number.isFinite(delay) || delay < 0 || delay > 86400) {
                        showToast('延迟必须在 0–86400 秒之间', 'error'); return;
                    }
                    performAction(task, 'retry', { delay }, button);
                }));
            }
            const hint = document.createElement('span'); hint.className = 'result-count';
            hint.textContent = target.childElementCount ? '写操作会记入审计日志' : '当前状态没有可用操作';
            target.appendChild(hint);
        }
        async function performAction(task, action, body, button) {
            button.disabled = true; button.setAttribute('aria-busy','true');
            try {
                await writeJson(`/api/tasks/${encodeURIComponent(task.task_id)}/${action}`, body);
                showToast(`任务 ${task.task_id} ${actionDone[action]}`, 'success');
                $('taskDialog').close(); loadData();
            } catch (err) {
                showToast(err.message || '操作失败，请稍后重试。', 'error');
                button.disabled = false; button.removeAttribute('aria-busy');
            }
        }
        async function openTask(task) {
            $('dialogTitle').textContent = task.task_id || '任务详情';
            $('dialogBody').innerHTML = `<div class="state"><div class="state-icon">${icon('refresh')}</div>
                <h3>正在读取任务详情</h3><p>操作按钮会在详情加载后出现</p></div>`;
            $('dialogActions').replaceChildren();
            if (typeof $('taskDialog').showModal === 'function') $('taskDialog').showModal();
            if (!task.task_id) { renderDetail(task); return; }
            try {
                const detail = await fetchJson(`/api/tasks/${encodeURIComponent(task.task_id)}`);
                $('dialogTitle').textContent = detail.task_id || task.task_id;
                renderDetail(detail);
            } catch (err) {
                $('dialogBody').innerHTML = `<div class="state"><div class="state-icon">${icon('alert')}</div>
                    <h3>无法读取任务详情</h3><p>${escapeHtml(err.message || '请稍后重试。')}</p></div>`;
            }
        }
        function exportCsv() {
            if (!state.tasks.length) return;
            const rows = [['任务ID','状态','优先级','进度','创建时间','耗时(ms)','错误']];
            for (const task of state.tasks) rows.push([task.task_id,labels[task.status]||task.status,task.priority,percent(task.progress),
                formatTime(task.created_at),task.duration_ms,task.error||task.failure_reason||'']);
            const safe = value => { let text = value == null ? '' : String(value); if (/^[=+\-@]/.test(text)) text = `'${text}`;
                return `"${text.replace(/"/g,'""')}"`; };
            const blob = new Blob(['\ufeff'+rows.map(row => row.map(safe).join(',')).join('\r\n')],{type:'text/csv;charset=utf-8'});
            const url = URL.createObjectURL(blob); const link = document.createElement('a');
            link.href = url; link.download = `neotask-tasks-${new Date().toISOString().slice(0,19).replace(/[:T]/g,'-')}.csv`;
            document.body.appendChild(link); link.click(); link.remove(); setTimeout(() => URL.revokeObjectURL(url),1000);
        }
        function resetPage() { state.offset = 0; loadData(); }
        $('themeSelect').addEventListener('change',event => applyTheme(event.target.value, true));
        $('pollToggle').addEventListener('click',() => { state.paused = !state.paused; updatePollUI(); if (state.paused) clearTimeout(state.timer); else loadData(); });
        $('interval').addEventListener('change',event => { state.interval = Number(event.target.value); schedulePoll(); });
        $('refreshButton').addEventListener('click',loadData); $('retryButton').addEventListener('click',loadData);
        $('statusChips').addEventListener('click',event => { const chip = event.target.closest('.chip'); if (!chip) return;
            state.status = chip.dataset.status; document.querySelectorAll('.chip').forEach(item => { const active = item === chip;
                item.classList.toggle('active',active); item.setAttribute('aria-pressed',String(active)); }); resetPage(); });
        let searchTimer;
        $('searchInput').addEventListener('input',event => { state.search = event.target.value.trim();
            $('searchClear').classList.toggle('visible',Boolean(event.target.value)); clearTimeout(searchTimer); searchTimer = setTimeout(resetPage,300); });
        $('searchClear').addEventListener('click',() => { $('searchInput').value = ''; state.search = '';
            $('searchClear').classList.remove('visible'); resetPage(); });
        $('pageSize').addEventListener('change',event => { state.limit = Number(event.target.value); resetPage(); });
        $('prevPage').addEventListener('click',() => { state.offset = Math.max(0,state.offset-state.limit); loadData(); });
        $('nextPage').addEventListener('click',() => { if (state.offset+state.limit < state.total) { state.offset += state.limit; loadData(); } });
        $('exportButton').addEventListener('click',exportCsv); $('dialogClose').addEventListener('click',() => $('taskDialog').close());
        if (webuiConfig && webuiConfig.token_required) {
            $('tokenControl').hidden = false; $('tokenInput').value = tokenStore.read();
        }
        $('tokenSave').addEventListener('click',() => {
            tokenStore.write($('tokenInput').value.trim());
            showToast('令牌已保存到当前标签页', 'success');
        });
        $('taskDialog').addEventListener('click',event => { if (event.target === $('taskDialog')) $('taskDialog').close(); });
        document.addEventListener('visibilitychange',() => { if (document.hidden) { clearTimeout(state.timer); if (state.controller) state.controller.abort(); }
            else if (!state.paused) loadData(); });
        loadData();
    </script>
</body>
</html>
""".replace("__THEME_CSS__", _build_theme_css())


class WebUIServer:
    """在独立线程运行只读仪表盘。"""

    def __init__(self, scheduler: Any, host: str = "127.0.0.1",
                 port: int = 8080, auto_open: bool = False,
                 token: Optional[str] = None):
        self.scheduler = scheduler
        self.host = host
        self.port = port
        self.auto_open = auto_open
        self.token = token
        self._thread: Optional[threading.Thread] = None
        self._server: Optional[uvicorn.Server] = None
        self._running = False
        self._startup_error: Optional[BaseException] = None
        self._state_lock = threading.Lock()
        self._lifecycle_lock = threading.RLock()
        self._state_changed = threading.Event()

    def start(self) -> None:
        """等待 uvicorn 完成监听后再报告启动成功。"""
        with self._lifecycle_lock:
            with self._state_lock:
                if self._running:
                    return
                self._startup_error = None
            self._state_changed.clear()
            try:
                app = self._create_app()
                thread = threading.Thread(target=self._run, args=(app,), daemon=True,
                                          name="neotask-web-ui")
                with self._state_lock:
                    self._thread = thread
                thread.start()
            except BaseException as exc:
                self._reset_state()
                raise RuntimeError(f"Web UI 启动失败: {exc}") from exc

            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                with self._state_lock:
                    server = self._server
                    startup_error = self._startup_error
                if startup_error is not None:
                    thread.join()
                    self._reset_state()
                    raise RuntimeError(f"Web UI 启动失败: {startup_error}") from startup_error
                if server is not None and server.started:
                    with self._state_lock:
                        self._running = True
                    info(f"Web UI started at http://{self._display_host()}:{self.port}")
                    if self.auto_open:
                        webbrowser.open(f"http://{self._display_host()}:{self.port}")
                    return
                if not thread.is_alive():
                    thread.join()
                    self._reset_state()
                    cause = startup_error or RuntimeError("uvicorn 未进入运行状态")
                    raise RuntimeError(f"Web UI 启动失败: {cause}") from cause
                self._state_changed.clear()
                self._state_changed.wait(0.05)

            with self._state_lock:
                server = self._server
            if server is not None:
                server.should_exit = True
                server.force_exit = True
            thread.join(timeout=2)
            self._reset_state()
            raise RuntimeError("Web UI 启动超时，uvicorn 未完成监听")

    def _display_host(self) -> str:
        if self.host in ("0.0.0.0", "::"):
            return "127.0.0.1"
        return f"[{self.host}]" if ":" in self.host else self.host

    def _run(self, app: FastAPI) -> None:
        """运行 uvicorn，并记录异步启动失败。"""
        try:
            config = uvicorn.Config(app, host=self.host, port=self.port, log_level="warning",
                                    access_log=False, timeout_keep_alive=2,
                                    timeout_graceful_shutdown=3)
            server = uvicorn.Server(config)
            with self._state_lock:
                self._server = server
            self._state_changed.set()
            server.run()
            if not server.started and not server.should_exit:
                raise RuntimeError("uvicorn 退出但未完成启动")
        except BaseException as exc:
            with self._state_lock:
                self._startup_error = exc
        finally:
            with self._state_lock:
                self._running = False
                self._server = None
                self._thread = None
            self._state_changed.set()

    def _reset_state(self) -> None:
        with self._state_lock:
            self._running = False
            self._startup_error = None
            self._thread = None
            self._server = None
        self._state_changed.set()

    def _stats_provider(self):
        provider = getattr(self.scheduler, "get_stats_async", None)
        if callable(provider):
            return provider
        pool = getattr(self.scheduler, "_pool", None)
        provider = getattr(pool, "get_stats_async", None)
        if callable(provider):
            return provider
        provider = getattr(self.scheduler, "get_stats", None)
        if callable(provider) and inspect.iscoroutinefunction(provider):
            return provider
        raise RuntimeError("调度器未提供异步统计接口")

    async def _collect_stats(self) -> Dict[str, Any]:
        stats = self._stats_provider()()
        if not inspect.isawaitable(stats):
            raise RuntimeError("统计接口未返回异步结果")
        stats = dict(await stats)
        metrics_provider = getattr(self.scheduler, "get_metrics_async", None)
        metrics = {}
        if callable(metrics_provider):
            snapshot = metrics_provider()
            if not inspect.isawaitable(snapshot):
                raise RuntimeError("监控接口未返回异步结果")
            metrics = dict(await snapshot)
        for key in ("active_workers", "worker_concurrency", "retry_queue_size",
                    "oldest_pending_age_seconds", "storage_backend", "storage_healthy",
                    "unenqueued_pending"):
            stats[key] = metrics.get(key)
        stats["runtime_metrics"] = metrics

        periodic = getattr(self.scheduler, "_periodic_manager", None)
        if periodic is not None and callable(getattr(periodic, "get_stats", None)):
            periodic_stats = periodic.get_stats()
            stats["periodic"] = await periodic_stats if inspect.isawaitable(periodic_stats) else periodic_stats
        elif hasattr(self.scheduler, "_periodic_tasks"):
            stats["periodic_tasks_count"] = len(self.scheduler._periodic_tasks)
        time_wheel = getattr(self.scheduler, "_time_wheel", None)
        if time_wheel is not None and callable(getattr(time_wheel, "get_stats", None)):
            stats["time_wheel"] = time_wheel.get_stats()

        for key in ("total", "pending", "running", "waiting", "completed", "failed", "cancelled"):
            stats[key] = max(0, int(stats.get(key, 0) or 0))
        if stats.get("success_rate") is None:
            finished = stats["completed"] + stats["failed"]
            stats["success_rate"] = stats["completed"] / finished if finished else 1.0
        stats["sampled_at"] = datetime.now().astimezone().isoformat()
        return stats

    @staticmethod
    def _parse_page_value(value: str, name: str, maximum: Optional[int] = None) -> int:
        if not re.fullmatch(r"[0-9]+", value):
            raise HTTPException(status_code=400, detail=f"{name} 必须为整数")
        try:
            parsed = int(value)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"{name} 必须为有效整数") from exc
        if maximum is not None and not 1 <= parsed <= maximum:
            raise HTTPException(status_code=400, detail=f"{name} 必须在 1..{maximum} 之间")
        return parsed

    @staticmethod
    def _normalize_task(task: Dict[str, Any]) -> Dict[str, Any]:
        normalized = dict(task)
        if isinstance(normalized.get("data"), str):
            try:
                normalized["data"] = json.loads(normalized["data"])
            except ValueError:
                normalized["data"] = {}
        return normalized

    @staticmethod
    def _matches_search(task: Dict[str, Any], search: str) -> bool:
        values = (task.get("task_id"), task.get("data"), task.get("error"),
                  task.get("failure_reason"), task.get("progress_message"))
        haystack = json.dumps(values, ensure_ascii=False, default=str).casefold()
        return search.casefold() in haystack

    async def _search_tasks(self, status: Optional[str], search: str,
                            limit: int, offset: int):
        matches: List[Dict[str, Any]] = []
        batch_offset = 0
        list_tasks = self._task_provider("list_tasks_async")
        while True:
            batch = await list_tasks(status, limit=200, offset=batch_offset)
            matches.extend(task for task in batch if self._matches_search(task, search))
            if len(batch) < 200:
                break
            batch_offset += len(batch)
        return [self._normalize_task(task) for task in matches[offset:offset + limit]], len(matches)

    def _task_provider(self, method: str):
        provider = getattr(self.scheduler, method, None)
        if callable(provider):
            return provider
        pool = getattr(self.scheduler, "_pool", None)
        provider = getattr(pool, method, None)
        if callable(provider):
            return provider
        raise RuntimeError(f"调度器未提供异步任务接口: {method}")

    async def _get_task(self, task_id: str) -> Dict[str, Any]:
        task = await self._task_provider("get_task_async")(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail="任务不存在")
        return self._normalize_task(task)

    @staticmethod
    def _audit(action: str, task_id: str, outcome: str, reason: str = "") -> None:
        record = {
            "at": datetime.now().astimezone().isoformat(),
            "action": action,
            "task_id": task_id,
            "outcome": outcome,
        }
        if reason:
            record["reason"] = reason
        message = f"Web UI audit: {json.dumps(record, ensure_ascii=False)}"
        (info if outcome == "success" else warning)(message)

    async def _validate_write_request(self, request: Request) -> Dict[str, Any]:
        content_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if content_type != "application/json":
            raise HTTPException(status_code=415, detail="写接口必须使用 application/json")
        fetch_site = request.headers.get("sec-fetch-site", "").lower()
        if fetch_site and fetch_site not in ("same-origin", "same-site", "none"):
            raise HTTPException(status_code=403, detail="已拒绝跨站写请求")
        origin = request.headers.get("origin")
        if origin:
            parsed = urlsplit(origin)
            if (
                parsed.scheme not in ("http", "https")
                or not parsed.netloc
                or parsed.netloc.casefold() != request.headers.get("host", "").casefold()
            ):
                raise HTTPException(status_code=403, detail="Origin 与当前站点不一致")
        if self.token:
            supplied = request.headers.get("x-neotask-token", "")
            if not secrets.compare_digest(supplied, self.token):
                raise HTTPException(status_code=401, detail="token 无效或缺失")

        chunks = []
        body_size = 0
        async for chunk in request.stream():
            body_size += len(chunk)
            if body_size > 65536:
                raise HTTPException(status_code=413, detail="请求体不能超过 64 KiB")
            chunks.append(chunk)
        body = b"".join(chunks)
        try:
            payload = json.loads(body)
        except (ValueError, UnicodeDecodeError) as exc:
            raise HTTPException(status_code=400, detail="请求体必须是有效 JSON") from exc
        if not isinstance(payload, dict):
            raise HTTPException(status_code=400, detail="请求体必须是 JSON 对象")
        return payload

    def _create_app(self) -> FastAPI:
        app = FastAPI(title="NeoTask Task Dashboard")
        operation_statuses = {
            "signal": {"waiting"},
            "cancel": {"pending", "running", "waiting"},
            "retry": {"failed", "cancelled"},
        }

        @app.get("/", response_class=HTMLResponse)
        async def root():
            config = json.dumps({"token_required": bool(self.token)})
            return HTMLResponse(_DASHBOARD_HTML.replace("__WEBUI_CONFIG__", config))

        @app.get("/api/stats")
        async def get_stats():
            try:
                return await self._collect_stats()
            except Exception as exc:
                error("Web UI 统计读取失败: %s", exc)
                raise HTTPException(status_code=503, detail="统计服务暂时不可用，请稍后重试") from exc

        @app.get("/api/tasks")
        async def list_tasks(status: Optional[str] = None, limit: str = "50", offset: str = "0",
                             search: Optional[str] = None):
            if status == "all":
                status = None
            if status is not None and status not in _STATUS_FIELDS:
                raise HTTPException(
                    status_code=400,
                    detail="无效的 status，仅支持 all/pending/running/waiting/success/failed/cancelled",
                )
            page_limit = self._parse_page_value(limit, "limit", 200)
            page_offset = self._parse_page_value(offset, "offset")
            query = (search or "").strip()
            if len(query) > 120:
                raise HTTPException(status_code=400, detail="search 不能超过 120 个字符")
            try:
                stats, page = await asyncio.gather(
                    self._collect_stats(),
                    self._search_tasks(status, query, page_limit, page_offset)
                    if query else self._task_provider("list_tasks_async")(
                        status, limit=page_limit, offset=page_offset
                    ),
                )
            except Exception as exc:
                error("Web UI 任务读取失败: %s", exc)
                raise HTTPException(status_code=503, detail="任务服务暂时不可用，请稍后重试") from exc
            if query:
                tasks, total = page
            else:
                tasks = [self._normalize_task(task) for task in page]
                total = stats["total"] if status is None else stats[_STATUS_FIELDS[status]]
            return {"tasks": tasks, "total": total, "limit": page_limit, "offset": page_offset,
                    "status": status, "search": query, "stats": stats}

        @app.get("/api/tasks/{task_id}")
        async def get_task(task_id: str):
            try:
                return await self._get_task(task_id)
            except HTTPException:
                raise
            except Exception as exc:
                error("Web UI 任务详情读取失败: %s", exc)
                raise HTTPException(status_code=503, detail="任务服务暂时不可用，请稍后重试") from exc

        async def operate(request: Request, task_id: str, action: str):
            try:
                payload = await self._validate_write_request(request)
                task = await self._get_task(task_id)
                status = str(task.get("status", ""))
                if status not in operation_statuses[action]:
                    reason = f"status={status} 不允许执行 {action}"
                    self._audit(action, task_id, "rejected", reason)
                    raise HTTPException(status_code=400, detail=reason)
                if action == "signal":
                    argument = payload.get("payload")
                elif action == "retry":
                    argument = payload.get("delay", 0)
                    if (
                        isinstance(argument, bool)
                        or not isinstance(argument, (int, float))
                        or not math.isfinite(argument)
                        or not 0 <= argument <= 86400
                    ):
                        self._audit(action, task_id, "rejected", "invalid delay")
                        raise HTTPException(status_code=400, detail="delay 必须在 0..86400 秒之间")
                else:
                    argument = None
                provider = self._task_provider(f"{action}_async")
                changed = provider(task_id, argument) if argument is not None else provider(task_id)
                changed = await changed
                if not changed:
                    reason = "任务状态已变化或操作未生效"
                    self._audit(action, task_id, "rejected", reason)
                    raise HTTPException(status_code=409, detail=reason)
                self._audit(action, task_id, "success")
                return {"ok": True, "action": action, "task_id": task_id}
            except HTTPException:
                raise
            except Exception as exc:
                self._audit(action, task_id, "failed", type(exc).__name__)
                error("Web UI 任务操作失败: action=%s, error=%s", action, exc)
                raise HTTPException(status_code=503, detail="任务操作暂时不可用，请稍后重试") from exc

        @app.post("/api/tasks/{task_id}/signal")
        async def signal_task(request: Request, task_id: str):
            return await operate(request, task_id, "signal")

        @app.post("/api/tasks/{task_id}/cancel")
        async def cancel_task(request: Request, task_id: str):
            return await operate(request, task_id, "cancel")

        @app.post("/api/tasks/{task_id}/retry")
        async def retry_task(request: Request, task_id: str):
            return await operate(request, task_id, "retry")

        return app

    def stop(self) -> None:
        """请求优雅停机并等待后台线程收敛。"""
        with self._lifecycle_lock:
            with self._state_lock:
                thread = self._thread
                server = self._server
            if server is not None:
                server.should_exit = True
            if thread is not None and thread.is_alive():
                thread.join(timeout=5)
                if thread.is_alive() and server is not None:
                    server.force_exit = True
                    thread.join(timeout=5)
                if thread.is_alive():
                    warning("Web UI 线程未能在超时时间内停止")
                    raise RuntimeError("Web UI 停止超时")
            self._reset_state()
            if server is not None:
                info(f"Web UI stopped at http://{self._display_host()}:{self.port}")
