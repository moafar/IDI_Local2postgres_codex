"""Resolve configured flow source files."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path, PureWindowsPath
import copy
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from up_to_postgresql.config.schema import FlowConfig


class SourcePathError(ValueError):
    """Raised when a flow source path is invalid."""


def validate_source_filename(value: Any) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or value in {".", ".."}
        or any(character in value for character in ("/", "\\", "\0"))
        or PureWindowsPath(value).drive
    ):
        raise SourcePathError("Expected a source filename without directories.")
    return value


def with_source_path(config: FlowConfig, source_path: str) -> FlowConfig:
    """Return a copy of config with the selected filename bound in memory."""
    data = copy.deepcopy(config.data)
    source = data.get("source")
    if not isinstance(source, dict):
        raise SourcePathError("Flow configuration requires a source mapping.")
    source["path"] = validate_source_filename(source_path)
    return replace(config, data=data)


def resolve_source_path(config: FlowConfig | dict[str, Any]) -> Path:
    """Resolve source.path under paths.input_base_dir and ensure it exists."""
    data = config if isinstance(config, dict) else config.data
    source = data.get("source")
    if not isinstance(source, dict):
        raise SourcePathError("Flow configuration requires a source mapping.")

    raw_path = source.get("path")
    if raw_path is None:
        raise SourcePathError("A source filename is required for execution; pass --source.")
    filename = validate_source_filename(raw_path)

    base_dir = _input_base_dir(data)
    resolved_base = base_dir.resolve()
    resolved_path = (resolved_base / filename).resolve()
    if resolved_base not in resolved_path.parents:
        raise SourcePathError("Flow source.path must stay inside paths.input_base_dir.")
    if not resolved_path.exists():
        raise FileNotFoundError(f"Source file not found: {resolved_path}")
    if not resolved_path.is_file():
        raise SourcePathError(f"Source path is not a file: {resolved_path}")
    return resolved_path


def _input_base_dir(data: dict[str, Any]) -> Path:
    paths = data.get("paths", {})
    if not isinstance(paths, dict):
        raise SourcePathError("Flow paths must be a mapping.")
    raw_base_dir = paths.get("input_base_dir", paths.get("input_dir", "."))
    if not isinstance(raw_base_dir, str) or not raw_base_dir:
        raise SourcePathError("Flow paths.input_base_dir must be a non-empty string.")
    return Path(raw_base_dir)
