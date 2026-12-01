"""Consolida as execuções brutas: mediana, mínimo e máximo por engine e volume."""

import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

BYTES_PER_MEGABYTE = 1024 * 1024
COMPARED_RESULT_FIELDS = ("output_rows", "input_rows", "total_deposits")


def load_records(raw_directory: Path) -> list[dict[str, Any]]:
    return [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted(raw_directory.glob("*.json"))
    ]


def summarize(records: list[dict[str, Any]]) -> dict[str, Any]:
    records_by_group: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for run_record in records:
        records_by_group[(run_record["engine"], run_record["competence_count"])].append(run_record)
    groups = [
        _summarize_group(engine, competence_count, group_records)
        for (engine, competence_count), group_records in sorted(records_by_group.items())
    ]
    return {"groups": groups, "cross_checks": _cross_checks(records)}


def _summarize_group(
    engine: str, competence_count: int, group_records: list[dict[str, Any]]
) -> dict[str, Any]:
    successes = [run_record for run_record in group_records if run_record["exit_code"] == 0]
    return {
        "engine": engine,
        "competence_count": competence_count,
        "runs": len(group_records),
        "successful_runs": len(successes),
        "failed_runs": len(group_records) - len(successes),
        "wall_seconds": _spread([run_record["wall_seconds"] for run_record in successes]),
        "cpu_seconds": _spread([run_record["cpu_seconds"] for run_record in successes]),
        "peak_rss_megabytes": _spread(
            [run_record["peak_rss_bytes"] / BYTES_PER_MEGABYTE for run_record in successes]
        ),
    }


def _spread(values: list[float]) -> dict[str, float] | None:
    if not values:
        return None
    return {"median": statistics.median(values), "min": min(values), "max": max(values)}


def _cross_checks(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    outputs_by_volume: dict[int, dict[str, tuple]] = defaultdict(dict)
    for run_record in records:
        if run_record["exit_code"] == 0:
            result = run_record["result"]
            outputs_by_volume[run_record["competence_count"]][run_record["engine"]] = tuple(
                result[field] for field in COMPARED_RESULT_FIELDS
            )
    return [
        {"competence_count": volume, "engines_agree": len(set(outputs.values())) == 1}
        for volume, outputs in sorted(outputs_by_volume.items())
        if len(outputs) > 1
    ]


def render_markdown(summary: dict[str, Any]) -> str:
    lines = [
        "| engine | competências | execuções ok | tempo mediano (s) | min–max (s) | "
        "pico de RAM mediano (MB) | CPU mediana (s) |",
        "|---|---|---|---|---|---|---|",
    ]
    for group in summary["groups"]:
        lines.append(_markdown_row(group))
    for check in summary["cross_checks"]:
        verdict = "iguais" if check["engines_agree"] else "DIVERGEM"
        lines.append(
            f"\nResultado das engines com {check['competence_count']} competência(s): {verdict}."
        )
    return "\n".join(lines) + "\n"


def _markdown_row(group: dict[str, Any]) -> str:
    successes = f"{group['successful_runs']}/{group['runs']}"
    prefix = f"| {group['engine']} | {group['competence_count']} | {successes} |"
    if group["wall_seconds"] is None:
        return f"{prefix} falhou | falhou | falhou | falhou |"
    wall, memory, cpu = group["wall_seconds"], group["peak_rss_megabytes"], group["cpu_seconds"]
    return (
        f"{prefix} {wall['median']:.2f} | {wall['min']:.2f}–{wall['max']:.2f} | "
        f"{memory['median']:.0f} | {cpu['median']:.2f} |"
    )
