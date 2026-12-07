import csv
import json
from pathlib import Path

import pytest

from up_to_postgresql.config.resolver import resolve_flow_config
from up_to_postgresql.config.schema import FlowConfig
from up_to_postgresql.flows import runner


FLOW_NAME = "activitat_compl_metges"
FILENAME = f"{FLOW_NAME}_202610.csv"
SERVICE_COLUMNS = ("Any prestació (YYYY)", "Mes prestació (MM)", "Data prestació")


@pytest.fixture
def config(tmp_path: Path) -> FlowConfig:
    config = resolve_flow_config(FLOW_NAME, "test")
    config.data["paths"].update(
        input_base_dir=str(tmp_path), output_base_dir=str(tmp_path / "output")
    )
    return config


def header_for(config: FlowConfig) -> list[str]:
    return list(config.data["validation"]["required_columns"])


def record(header: list[str], year: str, month: str, day: str) -> list[str]:
    fields = dict(zip(SERVICE_COLUMNS, (year, month, day), strict=True))
    fields.update(
        {"Agenda codi": " 0007 ", "Agenda desc": "NA", "Número de prestacions": "1,20"}
    )
    return [fields.get(column, "") for column in header]


def write_source(
    config: FlowConfig,
    header: list[str],
    records: list[list[str]],
    name: str = FILENAME,
) -> None:
    config.data["source"]["path"] = name
    path = Path(config.data["paths"]["input_base_dir"]) / name
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        handle.write("\n\n")
        writer = csv.writer(handle, delimiter=";")
        writer.writerow(header)
        for row in records:
            handle.write("\n")
            writer.writerow(row)


def test_mapping_and_environment_contract(config: FlowConfig) -> None:
    production = resolve_flow_config(FLOW_NAME, "prd")
    assert config.data["postgresql"]["schema"] == "test"
    assert production.data["postgresql"]["schema"] == "prd"
    load = config.data["load"]
    assert production.data["load"] == load
    assert load["target_table"] == FLOW_NAME
    assert load["load_mode"] == "replace_partition"
    assert load["partition_column"] == "any_prestacio"
    assert len(header_for(config)) == len(set(header_for(config))) == 64
    assert "Prestació número" not in header_for(config)
    assert [item["source"] for item in load["column_mapping"]] == header_for(config)
    assert (
        next(
            item["target"]
            for item in load["column_mapping"]
            if item["source"] == SERVICE_COLUMNS[0]
        )
        == "any_prestacio"
    )
    assert [item["name"] for item in config.data["transformations"]] == [FLOW_NAME]
    assert "duplicate_key" not in config.data["validation"]


def test_processing_preserves_text_empty_columns_and_duplicates(
    config: FlowConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(runner, "load_to_postgresql", unexpected_load)
    header = header_for(config)[::-1]
    first = record(header, "2026", "01", "13/01/26")
    duplicate = [value.strip() for value in first]
    last = record(header, "2026", "10", "31/10/26")
    write_source(config, header, [first, [" "] * len(header), duplicate, last])

    result = runner.run_flow(config)

    with result.processed_path.open(encoding="utf-8", newline="") as handle:
        output = csv.DictReader(handle)
        assert output.fieldnames == [
            item["target"] for item in config.data["load"]["column_mapping"]
        ]
        rows = list(output)
    assert len(rows) == 3
    assert rows[0] == rows[1]
    assert rows[0]["agenda_codi"] == "0007"
    assert rows[0]["agenda_descripcio"] == "NA"
    assert rows[0]["numero_prestacions"] == "1,20"
    assert rows[0]["pacient_nhc"] == ""
    assert rows[0]["mes_prestacio"] == "01"
    assert rows[0]["data_prestacio"] == "13/01/26"
    assert rows[2]["mes_prestacio"] == "10"
    report = json.loads(result.report_path.read_text(encoding="utf-8"))
    assert report["rows_read"] == 4
    assert report["rows_written"] == 3
    assert report["transformations"] == ["trim_strings"]
    assert report["columns_written"] == 64
    assert report["empty_rows_removed"] == 1
    assert report["empty_columns_removed"] == []
    assert report["duplicate_key"] == []
    assert report["duplicate_rows"] == 2
    assert report["warnings"] == ["Duplicate rows found: 2"]
    assert report["postgresql"] == {"status": "skipped"}


def unexpected_load(*args: object, **kwargs: object) -> None:
    pytest.fail("PostgreSQL preparation or loading was reached")


@pytest.fixture
def blocked_load(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "prepare_postgresql_load", unexpected_load)
    monkeypatch.setattr(runner, "load_to_postgresql", unexpected_load)


@pytest.mark.usefixtures("blocked_load")
@pytest.mark.parametrize(
    "problem", ["missing", "unexpected", "duplicate", "width", "empty"]
)
def test_structural_errors_block_publication(config: FlowConfig, problem: str) -> None:
    header = header_for(config)
    row = record(header, "2026", "10", "31/10/26")
    if problem == "missing":
        header.pop()
        message = "Missing:"
    elif problem == "unexpected":
        header.append("Other")
        row.append("")
        message = "Unexpected:"
    elif problem == "duplicate":
        header[-1] = header[0]
        message = "Duplicate CSV headers"
    elif problem == "width":
        row.append("extra")
        message = "Wrong field count"
    else:
        row = [""] * len(header)
        message = "no valid detail rows"
    write_source(config, header, [row])

    with pytest.raises(runner.FlowRunError, match=message):
        runner.run_flow(config, load=True)
    assert not Path(config.data["paths"]["output_base_dir"]).exists()


@pytest.mark.usefixtures("blocked_load")
@pytest.mark.parametrize(
    ("suffix", "year", "month", "day", "message"),
    [
        ("2026", "2026", "10", "31/10/26", "valid period"),
        ("202613", "2026", "10", "31/10/26", "valid period"),
        ("000010", "2026", "10", "31/10/26", "valid period"),
        ("202610", "2025", "10", "31/10/25", "filename year"),
        ("202610", "2026", "00", "31/10/26", "Service month"),
        ("202610", "2026", "11", "30/11/26", "cutoff"),
        ("202610", "2026", "10", "31/10/25", "Service date"),
        ("202610", "2026", "10", "30/09/26", "match the service month"),
        ("202610", "2026", "02", "29/02/26", "calendar date"),
        ("202610", "2026", "10", "", "Service date"),
    ],
)
def test_temporal_errors_block_publication(
    config: FlowConfig, suffix: str, year: str, month: str, day: str, message: str
) -> None:
    header = header_for(config)
    write_source(
        config, header, [record(header, year, month, day)], f"{FLOW_NAME}_{suffix}.csv"
    )

    with pytest.raises(runner.FlowRunError, match=message):
        runner.run_flow(config, load=True)
    assert not Path(config.data["paths"]["output_base_dir"]).exists()
