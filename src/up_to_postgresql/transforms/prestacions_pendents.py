"""Source checks and business rules for the pending prestations snapshot."""

from __future__ import annotations

import csv
from calendar import monthrange
from collections.abc import Mapping
from datetime import date
from hashlib import file_digest
from pathlib import Path
import re
from typing import Any

import pandas as pd

from up_to_postgresql.transforms import (
    FlowTransformation,
    TransformationError,
    compile_filename_pattern,
)


FLOW_NAME = "prestacions_pendents"
YEAR = "Any prestació (YYYY)"
PERIOD = "Periode prestació (YYYY-MM)"
SERVICE_DATE = "Data prestació"
CENTRE = "Centre Codi"
KEY = (CENTRE, "Prestació número")
DESCRIPTION = "Prestació descripció"
LEVEL_9 = "Prestació nivell 9 desc"
COUNT = "Número de prestacions pendents de realitzar"
DERIVED_COLUMNS = (
    "Centre nom",
    "Període informe",
    "Data tall",
    "Mes prestació número",
    "Mes",
    "Acumulat",
)
PERIOD_PATTERN = r"(?!0000)[0-9]{4}-(?:0[1-9]|1[0-2])"
DATE_PATTERN = re.compile(r"[0-9]{2}/[0-9]{2}/[0-9]{2}")


class PendingSnapshotError(TransformationError):
    """A validation error safe to include in aggregate reports."""


class Transformation(FlowTransformation):
    report_steps = (
        "read_source",
        "validate_full_detail",
        "filter_and_derive_pending_prestations",
        "project_and_validate_output",
    )

    @staticmethod
    def validate_config(config: dict[str, Any], settings: dict[str, Any]) -> None:
        compile_filename_pattern(settings)
        if len(config["transformations"]) != 1:
            raise PendingSnapshotError("Expected a single snapshot transformation.")
        mapping = (config.get("load") or {}).get("column_mapping", [])
        sources = [item["source"] for item in mapping]
        if (
            len(sources) != 25 + len(DERIVED_COLUMNS)
            or len(sources) != len(set(sources))
            or tuple(sources[25:]) != DERIVED_COLUMNS
        ):
            raise PendingSnapshotError("Expected 25 source and six derived columns.")
        validation = config.get("validation") or {}
        required = validation.get("required_columns") or []
        if (
            validation.get("missing_columns_policy", "error") == "error"
            and any(column not in sources[:25] for column in required)
        ):
            raise PendingSnapshotError("Required columns must exist in the source detail.")
        for key in ("source_title", "intervencionistes"):
            if not isinstance(settings.get(key), str) or not settings[key].strip():
                raise PendingSnapshotError(f"{key} must be non-empty text.")
        for key in ("nivell_9_fragments", "nivell_9_exactes"):
            patterns = settings.get(key)
            if not isinstance(patterns, list) or not patterns or not all(
                isinstance(pattern, str) and pattern.strip() for pattern in patterns
            ):
                raise PendingSnapshotError(f"{key} must list non-empty patterns.")
        centres = settings.get("centres")
        if not isinstance(centres, Mapping) or not centres or not all(
            isinstance(code, str) and code.strip() and isinstance(label, str) and label.strip()
            for code, label in centres.items()
        ):
            raise PendingSnapshotError("centres must map codes to non-empty labels.")

    def before_read(self, path: Path) -> None:
        source = self.config["source"]
        match = compile_filename_pattern(self.settings).fullmatch(source["path"])
        message = f"Expected {FLOW_NAME}_YYYYMM.csv with a valid period."
        if match is None:
            raise PendingSnapshotError(message)
        try:
            year, month = int(match["year"]), int(match["month"])
            cutoff = date(year, month, monthrange(year, month)[1]).isoformat()
        except (TypeError, ValueError):
            raise PendingSnapshotError(message) from None
        self.metrics.update(periode_informe=cutoff[:7], data_tall=cutoff)

        with path.open("rb") as stream:
            self.metrics["source_hash"] = file_digest(stream, "sha256").hexdigest()
        self.expected_header = [
            item["source"]
            for item in self.config["load"]["column_mapping"]
            if item["source"] not in DERIVED_COLUMNS
        ]
        self.records = check_csv(
            path,
            self.expected_header,
            self.metrics,
            encoding=source["encoding"],
            delimiter=source["delimiter"],
            title=self.settings["source_title"],
        )

    def after_read(self, frame: pd.DataFrame) -> None:
        if (
            list(frame.columns) != self.expected_header
            or len(frame) != self.records
            or not isinstance(frame.index, pd.RangeIndex)
            or frame.isna().any().any()
        ):
            raise PendingSnapshotError("CSV reader did not preserve the expected detail.")

    def validate_detail(self, frame: pd.DataFrame) -> None:
        validation = self.config.get("validation") or {}
        key = tuple(validation.get("duplicate_key") or ())
        self.metrics["duplicate_key"] = key
        if key != KEY or any(column not in frame.columns for column in key):
            raise PendingSnapshotError("Expected the complete source key.")
        values = frame.loc[:, list(key)]
        duplicates = int(values.duplicated(keep=False).sum())
        incomplete = int(values.apply(lambda col: col.str.strip().eq("")).any(axis=1).sum())
        self.metrics.update(
            distinct_keys=len(values.drop_duplicates()),
            incomplete_key_rows=incomplete,
            duplicate_rows=duplicates,
        )
        if frame.empty:
            raise PendingSnapshotError("CSV contains no detail rows.")
        if incomplete or duplicates:
            raise PendingSnapshotError(
                f"Invalid source key: {incomplete} incomplete rows, {duplicates} duplicate rows."
            )

    def transform(self, frame: pd.DataFrame) -> pd.DataFrame:
        return transform(
            frame,
            self.settings,
            self.metrics,
            period=self.metrics["periode_informe"],
            cutoff=self.metrics["data_tall"],
        )


def check_csv(
    path: Path,
    expected_header: list[str],
    report: dict[str, Any],
    *,
    encoding: str,
    delimiter: str,
    title: str,
) -> int:
    # pandas can skip quoted empty records or infer an index from excess fields.
    # Check the record widths before passing the file to the configured reader.
    with path.open(encoding=encoding, newline="") as source:
        records = (row for row in csv.reader(source, delimiter=delimiter, strict=True) if row)
        if next(records, None) != [title]:
            raise PendingSnapshotError(f"Expected the CSV title {title}.")
        header = next(records, None)
        if header != expected_header:
            raise PendingSnapshotError("Unexpected CSV header.")
        rows_read = malformed_rows = 0
        try:
            for row in records:
                rows_read += 1
                malformed_rows += len(row) != len(expected_header) or any(
                    "\x00" in field for field in row
                )
        except csv.Error:
            malformed_rows += 1
            raise PendingSnapshotError("Invalid CSV quoting or record size.") from None
        finally:
            report.update(
                rows_read=rows_read,
                columns_read=len(expected_header),
                malformed_rows=malformed_rows,
            )
    if malformed_rows:
        raise PendingSnapshotError(f"Malformed CSV records: {malformed_rows}.")
    return rows_read


def _valid_service_date(value: str, period: str) -> bool:
    if value == "":
        return True
    if not DATE_PATTERN.fullmatch(value):
        return False
    day, month, year = value.split("/")
    if month != period[5:] or year != period[2:4]:
        return False
    try:
        date.fromisoformat(f"{period}-{day}")
    except ValueError:
        return False
    return True


def _counts(frame: pd.DataFrame, report: dict[str, Any]) -> pd.Series:
    periods = frame[PERIOD]
    invalid_period = ~periods.str.fullmatch(PERIOD_PATTERN) | periods.str[:4].ne(
        frame[YEAR]
    )

    dates = frame[SERVICE_DATE]
    date_pairs = list(zip(dates, periods))
    validity = {pair: _valid_service_date(*pair) for pair in set(date_pairs)}
    invalid_date_rows = sum(not validity[pair] for pair in date_pairs)

    count = frame[COUNT]
    significant = count.str.lstrip("0")
    length = significant.str.len()
    invalid_count = (
        ~count.str.fullmatch(r"[0-9]+")
        | (length > 10)
        | ((length == 10) & (significant > "2147483647"))
    )
    invalid_value_rows = {
        "invalid_period_rows": int(invalid_period.sum()),
        "invalid_date_rows": invalid_date_rows,
        "invalid_count_rows": int(invalid_count.sum()),
    }
    report.update(invalid_value_rows)
    if any(invalid_value_rows.values()):
        raise PendingSnapshotError(
            "Invalid service periods, dates or counts. See report."
        )
    return significant.replace("", "0").astype("int64")


def transform(
    frame: pd.DataFrame,
    settings: dict[str, Any],
    report: dict[str, Any],
    *,
    period: str,
    cutoff: str,
) -> pd.DataFrame:
    counts = _counts(frame, report)
    interventional = frame[DESCRIPTION].eq(settings["intervencionistes"])
    level_9 = frame[LEVEL_9].fillna("").str.casefold()
    exceptions = level_9.isin(
        [item.casefold() for item in settings["nivell_9_exactes"]]
    )
    for fragment in settings["nivell_9_fragments"]:
        exceptions |= level_9.str.contains(fragment.casefold(), regex=False)
    excluded = interventional & ~exceptions
    in_month = frame[PERIOD].eq(period)
    included = ~excluded
    report.update(
        interventional_rows=int(interventional.sum()),
        rows_excluded=int(excluded.sum()),
        rows_included=int(included.sum()),
        count_before_filter=int(counts.sum()),
        mes_before_filter=int(counts[in_month].sum()),
        excluded_mes=int(counts[excluded & in_month].sum()),
        acumulat=int(counts[included].sum()),
        mes=int(counts[included & in_month].sum()),
    )
    if not included.any():
        raise PendingSnapshotError("No rows remain after the inclusion filter.")

    result = frame.loc[included].copy()
    result["Centre nom"] = result[CENTRE].replace(settings["centres"])
    result["Període informe"] = period
    result["Data tall"] = cutoff
    result["Mes prestació número"] = result[PERIOD].str[-2:].astype("int64")
    result["Mes"] = counts.loc[included].where(in_month.loc[included], 0)
    result["Acumulat"] = counts.loc[included]
    return result
