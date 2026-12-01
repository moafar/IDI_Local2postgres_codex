"""Validate the cumulative BusinessObjects export before publishing it."""

import csv
from collections import Counter
from datetime import date
from pathlib import Path
import re

import pandas as pd


FLOW_NAME = "activitat_compl_metges"
FILENAME = re.compile(r"activitat_compl_metges_([0-9]{4})(0[1-9]|1[0-2])\.csv")
SERVICE_COLUMNS = ("Any prestació (YYYY)", "Mes prestació (MM)", "Data prestació")
MONTH = re.compile(r"0?[1-9]|1[0-2]")
SERVICE_DATE = re.compile(r"([0-9]{2})/([0-9]{2})/([0-9]{2})")


class MetgesContractError(ValueError):
    """The export does not meet the publication contract."""


def check_source(
    path: Path, *, encoding: str, delimiter: str, expected: list[str]
) -> tuple[str, int, int]:
    period = FILENAME.fullmatch(path.name)
    if period is None or period[1] == "0000":
        raise MetgesContractError(
            f"Expected {FLOW_NAME}_YYYYMM.csv with a valid period."
        )

    try:
        with path.open(encoding=encoding, newline="") as source:
            records = csv.reader(source, delimiter=delimiter, strict=True)
            header = next((row for row in records if not _blank_line(row)), [])
            duplicates = [name for name, count in Counter(header).items() if count > 1]
            if duplicates:
                raise MetgesContractError(f"Duplicate CSV headers: {duplicates}.")
            missing = sorted(set(expected) - set(header))
            unexpected = sorted(set(header) - set(expected))
            if missing or unexpected:
                raise MetgesContractError(
                    f"CSV header mismatch. Missing: {missing}. Unexpected: {unexpected}."
                )

            count = 0
            for row in records:
                if _blank_line(row):
                    continue
                if len(row) != len(header):
                    raise MetgesContractError(
                        f"Wrong field count at CSV line {records.line_num}."
                    )
                count += 1
    except (csv.Error, UnicodeError) as error:
        raise MetgesContractError("Malformed BusinessObjects CSV.") from error

    return period[1], int(period[2]), count


def _blank_line(row: list[str]) -> bool:
    return not row or (len(row) == 1 and not row[0].strip())


def check_period(frame: pd.DataFrame, year: str, cutoff_month: int) -> None:
    if frame.empty:
        raise MetgesContractError("CSV contains no valid detail rows.")

    dates: dict[str, date] = {}
    for row in frame.loc[:, list(SERVICE_COLUMNS)].itertuples(index=False, name=None):
        service_year, service_month, service_date = row
        if service_year != year:
            raise MetgesContractError("Service year must match the filename year.")
        if not MONTH.fullmatch(service_month) or int(service_month) > cutoff_month:
            raise MetgesContractError(
                "Service month must be valid and within the cutoff."
            )

        parsed_date = dates.get(service_date)
        if parsed_date is None:
            parts = SERVICE_DATE.fullmatch(service_date)
            if parts is None or parts[3] != year[-2:]:
                raise MetgesContractError(
                    "Service date must be DD/MM/YY in the filename year."
                )
            try:
                parsed_date = date(int(year), int(parts[2]), int(parts[1]))
            except ValueError:
                raise MetgesContractError(
                    "Service date must be a valid calendar date."
                ) from None
            dates[service_date] = parsed_date
        if parsed_date.month != int(service_month):
            raise MetgesContractError("Service date must match the service month.")
