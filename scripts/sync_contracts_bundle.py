#!/usr/bin/env python3
"""Synchronize the pinned HelpenX Shared Contracts bundle for builds."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType


def _load_bundle_module() -> ModuleType:
    """Load contracts/bundle.py without importing the full neotask package."""
    repo_root = Path(__file__).resolve().parents[1]
    module_path = repo_root / "src" / "neotask" / "contracts" / "bundle.py"
    spec = importlib.util.spec_from_file_location("neotask_contracts_bundle", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load contracts bundle module: {module_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _normalize_version(version: str) -> str:
    """Normalize a version string by stripping whitespace and a v prefix."""
    return str(version or "").strip().removeprefix("v")


def _matches_output(output: Path, version: str) -> bool:
    """Return True when output already holds the requested bundle version."""
    manifest_path = output / "publication-community.json"
    if not manifest_path.is_file() or not (output / "schemas").is_dir():
        return False
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return isinstance(manifest, dict) and _normalize_version(
        str(manifest.get("version") or "")
    ) == _normalize_version(version)


def build_parser(module: ModuleType) -> argparse.ArgumentParser:
    """Build the contracts sync CLI argument parser."""
    repo_root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--version",
        default=module.DEFAULT_VERSION,
        help="Shared Contracts version to fetch, e.g. 0.4.0",
    )
    parser.add_argument(
        "--base-url",
        default=module.DEFAULT_BASE_URL,
        help="Versioned contracts site base URL",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=repo_root / "src" / "neotask" / "contracts" / "bundle",
        help="Directory that receives the verified contracts bundle",
    )
    parser.add_argument(
        "--archive",
        type=Path,
        default=None,
        help="Optional local contracts archive zip; skips network fetch",
    )
    parser.add_argument(
        "--if-missing",
        action="store_true",
        help="Skip network fetch when output already has the requested version",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Fetch, verify and write the contracts bundle; return process exit code."""
    module = _load_bundle_module()
    args = build_parser(module).parse_args(argv)
    output = args.output.expanduser()
    if args.archive is None and args.if_missing:
        if _matches_output(output, args.version):
            print(
                f"Shared Contracts v{_normalize_version(args.version)} already present -> {output}"
            )
            return 0
    try:
        if args.archive is not None:
            archive = args.archive.expanduser().read_bytes()
            bundle = module.parse_bundle_archive(args.version, archive)
        else:
            bundle = module.fetch_contract_bundle(args.version, base_url=args.base_url)
        module.write_bundle(output, bundle, keep=("PLACEHOLDER.md",))
    except Exception as exc:  # CLI reports sync failures concisely
        print(f"[FAIL] {exc}", file=sys.stderr)
        return 1
    print(
        f"synced Shared Contracts v{bundle.version}: {len(bundle.files)} files "
        f"-> {output} (sha256 {bundle.archive_sha256})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
