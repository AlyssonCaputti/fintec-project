"""Consolidação das execuções brutas em mediana e dispersão, com conferência entre engines."""

from typing import Any

from benchmarks.summary import render_markdown, summarize

BYTES_PER_MEGABYTE = 1024 * 1024


def record(
    engine: str,
    wall_seconds: float,
    competence_count: int = 1,
    exit_code: int = 0,
    deposits: str = "100.00",
    peak_megabytes: int = 500,
) -> dict[str, Any]:
    result = {"output_rows": 10, "input_rows": 200, "total_deposits": deposits}
    return {
        "engine": engine,
        "competence_count": competence_count,
        "exit_code": exit_code,
        "wall_seconds": wall_seconds,
        "peak_rss_bytes": peak_megabytes * BYTES_PER_MEGABYTE,
        "cpu_seconds": wall_seconds * 1.5,
        "result": result if exit_code == 0 else None,
    }


def group_for(summary: dict[str, Any], engine: str, competence_count: int = 1) -> dict[str, Any]:
    return next(
        group
        for group in summary["groups"]
        if group["engine"] == engine and group["competence_count"] == competence_count
    )


def test_median_min_and_max_of_wall_time_per_engine() -> None:
    records = [record("duckdb", seconds) for seconds in (3.0, 1.0, 2.0)]

    group = group_for(summarize(records), "duckdb")

    assert group["wall_seconds"] == {"median": 2.0, "min": 1.0, "max": 3.0}
    assert group["successful_runs"] == 3


def test_failed_runs_are_counted_and_left_out_of_the_statistics() -> None:
    records = [record("spark", 10.0), record("spark", 99.0, exit_code=137)]

    group = group_for(summarize(records), "spark")

    assert group["failed_runs"] == 1
    assert group["wall_seconds"]["max"] == 10.0


def test_a_group_with_only_failures_has_no_statistics() -> None:
    group = group_for(summarize([record("spark", 5.0, exit_code=1)]), "spark")

    assert group["successful_runs"] == 0
    assert group["wall_seconds"] is None


def test_groups_are_separated_by_competence_count() -> None:
    records = [record("duckdb", 1.0, 1), record("duckdb", 8.0, 12)]

    summary = summarize(records)

    assert group_for(summary, "duckdb", 1)["wall_seconds"]["median"] == 1.0
    assert group_for(summary, "duckdb", 12)["wall_seconds"]["median"] == 8.0


def test_engines_that_agree_on_the_output_pass_the_cross_check() -> None:
    summary = summarize([record("duckdb", 1.0), record("spark", 9.0)])

    assert summary["cross_checks"] == [{"competence_count": 1, "engines_agree": True}]


def test_engines_that_disagree_are_flagged() -> None:
    summary = summarize([record("duckdb", 1.0), record("spark", 9.0, deposits="101.00")])

    assert summary["cross_checks"] == [{"competence_count": 1, "engines_agree": False}]


def test_markdown_table_lists_one_row_per_group() -> None:
    summary = summarize([record("duckdb", 1.5), record("spark", 9.0)])

    markdown = render_markdown(summary)

    assert "| duckdb | 1 |" in markdown
    assert "| spark | 1 |" in markdown
    assert "1.50" in markdown
