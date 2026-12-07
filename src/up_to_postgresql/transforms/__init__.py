
"""Dispatch transformations declared by name in flow configuration."""

from __future__ import annotations

from importlib import import_module
from pathlib import Path
import re
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd


BUILTIN_TRANSFORMATIONS = {"trim_strings", "derive_year"}


class TransformationError(ValueError):
    """A contract error safe to show in execution reports."""


class FlowTransformation:
    """Optional checks around reading and a step in the transformation sequence."""

    report_steps: tuple[str, ...] = ()

    def __init__(
        self, config: dict[str, Any], settings: dict[str, Any], metrics: dict[str, Any]
    ) -> None:
        self.config = config
        self.settings = settings
        self.metrics = metrics

    @staticmethod
    def validate_config(config: dict[str, Any], settings: dict[str, Any]) -> None:
        pass

    def before_read(self, path: Path) -> None:
        pass

    def after_read(self, frame: pd.DataFrame) -> None:
        pass

    def validate_detail(self, frame: pd.DataFrame) -> None:
        pass

    def transform(self, frame: pd.DataFrame) -> pd.DataFrame | None:
        """Return the new frame, or None for a validation-only step."""
        return None


def compile_filename_pattern(settings: dict[str, Any]) -> re.Pattern[str]:
    expression = settings.get("filename_pattern")
    if not isinstance(expression, str):
        raise TransformationError("filename_pattern must be a regular expression string.")
    try:
        pattern = re.compile(expression)
    except re.error as error:
        raise TransformationError("filename_pattern must be a valid regular expression.") from error
    if not {"year", "month"} <= pattern.groupindex.keys():
        raise TransformationError("filename_pattern requires named year and month groups.")
    return pattern


def resolve_transformation(name: str) -> type[FlowTransformation] | None:
    if name in BUILTIN_TRANSFORMATIONS:
        return None
    if re.fullmatch(r"[a-z][a-z0-9_]*", name):
        module_path = f"{__name__}.{name}"
        try:
            module = import_module(module_path)
        except ModuleNotFoundError as error:
            if error.name != module_path:
                raise
        else:
            extension = getattr(module, "Transformation", None)
            if isinstance(extension, type) and issubclass(extension, FlowTransformation):
                return extension
    raise TransformationError(f"Unsupported transformation {name!r}.")
