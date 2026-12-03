"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: theme.py
@Description: 操作台主题调色板与 CSS 变量构建
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/3
"""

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


def build_theme_css() -> str:
    """由调色板生成主题变量，避免页面样式与对比度验证使用不同颜色。"""
    blocks = []
    for theme, _ in _THEME_OPTIONS:
        selector = ':root, [data-theme="light"]' if theme == "light" else f'[data-theme="{theme}"]'
        color_scheme = "dark" if theme in ("dark", "black") else "light"
        variables = "\n".join(f"            --{name}: {value};"
                              for name, value in _THEME_PALETTES[theme].items())
        blocks.append(f"        {selector} {{\n            color-scheme: {color_scheme};\n{variables}\n        }}")
    return "\n".join(blocks)
