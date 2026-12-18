"""Save numeric benchmark outputs and compare two completed runs."""

import argparse
import json
from collections.abc import Mapping
from pathlib import Path

import pandas as pd
import polars as pl


def _table_path(directory: Path, name: str) -> Path:
    if not all(
        part and all(character.isascii() and (character.isalnum() or character in "_-") for character in part)
        for part in name.split(".")
    ):
        raise ValueError(f"Invalid benchmark table name {name!r}. Use letters, digits, underscores, hyphens or dots.")
    return directory / "tables" / f"{name}.parquet"


def write_tables(output_dir: Path, results: Mapping) -> None:
    """Save output tables and any source metadata returned alongside them."""
    written = set()
    metadata = {}
    for name, result in _named_tables(results):
        path = _table_path(output_dir, name)
        if path in written:
            raise ValueError(f"The benchmark returned more than one table named {name!r}.")
        if isinstance(result, pl.LazyFrame):
            result = result.collect()
        if isinstance(result, pd.DataFrame):
            result = pl.from_pandas(result)
        if result is None or isinstance(result, (str, int, float, bool)):
            metadata[name] = result
            continue
        if not isinstance(result, pl.DataFrame):
            raise TypeError(f"Benchmark output {name!r} must be a table or scalar source metadata.")
        path.parent.mkdir(parents=True, exist_ok=True)
        result.write_parquet(path)
        written.add(path)
    if metadata:
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "table_metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")


def _named_tables(results, prefix=""):
    for name, result in results.items():
        name = f"{prefix}{name}"
        if isinstance(result, Mapping):
            yield from _named_tables(result, prefix=f"{name}.")
        else:
            yield name, result


def _values(table, keys, model_column, reference_column, run):
    model = pl.col(model_column).cast(pl.Float64)
    reference = pl.col(reference_column).cast(pl.Float64) if reference_column else pl.lit(None, dtype=pl.Float64)
    return table.select(
        *keys,
        pl.lit(True).alias(f"{run}_row_present"),
        pl.when(model.is_finite()).then(model).alias(f"{run}_model"),
        pl.when(reference.is_finite()).then(reference).alias(f"{run}_reference"),
    )


def _compare_table(baseline, candidate, name, metadata):
    left = pl.read_parquet(_table_path(baseline, name))
    right = pl.read_parquet(_table_path(candidate, name))
    scope_keys = metadata["keys"]
    keys = scope_keys
    if not keys:
        keys = ["_benchmark_scope"]
        left = left.with_columns(pl.lit(0).alias(keys[0]))
        right = right.with_columns(pl.lit(0).alias(keys[0]))
    # Pandas can return an untyped column when a scope has no result rows.
    for key in keys:
        if left.schema[key] == pl.Null:
            left = left.with_columns(pl.col(key).cast(right.schema[key]))
        elif right.schema[key] == pl.Null:
            right = right.with_columns(pl.col(key).cast(left.schema[key]))

    comparisons = []
    for model_column in metadata["model_columns"]:
        reference_column = metadata.get("reference_columns", {}).get(model_column)
        units = metadata["units"]
        unit = units[model_column] if isinstance(units, dict) else units
        is_share = model_column in metadata.get("share_columns", [])
        scale = 100.0 if is_share else 1.0

        # A category can occur in either run. Missing rows and unavailable values stay missing.
        rows = _values(left, keys, model_column, reference_column, "baseline").join(
            _values(right, keys, model_column, reference_column, "candidate"),
            on=keys, how="full", coalesce=True, nulls_equal=True, validate="1:1",
        ).sort(keys)
        comparisons.append(rows.with_columns(
            indicator=pl.lit(model_column),
            unit=pl.lit(unit),
            difference_unit=pl.lit("percentage points" if is_share else unit),
            source_role=pl.lit(metadata.get("source_role"), dtype=pl.String),
            baseline_row_present=pl.col("baseline_row_present").fill_null(False),
            candidate_row_present=pl.col("candidate_row_present").fill_null(False),
            model_change=scale * (pl.col("candidate_model") - pl.col("baseline_model")),
            baseline_gap=scale * (pl.col("baseline_model") - pl.col("baseline_reference")),
            candidate_gap=scale * (pl.col("candidate_model") - pl.col("candidate_reference")),
        ).select(
            *scope_keys, "indicator", "unit", "difference_unit", "source_role",
            "baseline_row_present", "candidate_row_present",
            "baseline_model", "candidate_model", "model_change",
            "baseline_reference", "candidate_reference", "baseline_gap", "candidate_gap",
        ))
    return pl.concat(comparisons)


def _changed_entries(before, after):
    for key in sorted(before.keys() | after.keys()):
        if key not in before or key not in after or before[key] != after[key]:
            yield key


def _manifest_value(value):
    value = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
    return value.replace("|", "&#124;").replace("\n", " ")


def _run_changes(before, after):
    settings_before, settings_after = before["settings"], after["settings"]
    sources_before, sources_after = before["sources"], after["sources"]
    setting_changes = list(_changed_entries(settings_before, settings_after))
    source_changes = list(_changed_entries(sources_before, sources_after))
    input_bytes_changed = any(
        sources_before.get(path, {}).get("sha256") != sources_after.get(path, {}).get("sha256")
        for path in source_changes
    )
    if before["commit"] == after["commit"]:
        revision_line = f"Both runs recorded code revision `{before['commit']}`."
    else:
        revision_line = f"Code revision changed from `{before['commit']}` to `{after['commit']}`."
    lines = ["", "## Changes between runs", "", revision_line]
    has_local_changes = before.get("worktree_changes") or after.get("worktree_changes")
    if has_local_changes:
        lines += ["", "One or both run manifests record local checkout changes."]
    if not setting_changes and not source_changes:
        return lines + ["", "Input snapshots and case settings match."]

    if setting_changes:
        lines += ["", "### Case settings", "", "| Setting | Baseline | Candidate |", "| --- | --- | --- |"]
        for key in setting_changes:
            baseline = _manifest_value(settings_before[key]) if key in settings_before else "Absent"
            candidate = _manifest_value(settings_after[key]) if key in settings_after else "Absent"
            lines.append(f"| {_manifest_value(key)} | {baseline} | {candidate} |")
    if source_changes:
        lines += [
            "", "### Input files", "",
            "| File | Baseline source | Candidate source | Baseline SHA-256 | Candidate SHA-256 |",
            "| --- | --- | --- | --- | --- |",
        ]
        for path in source_changes:
            baseline = sources_before.get(path, {})
            candidate = sources_after.get(path, {})
            cells = [
                path, baseline.get("source", "Absent"), candidate.get("source", "Absent"),
                baseline.get("sha256", "Absent"), candidate.get("sha256", "Absent"),
            ]
            lines.append("| " + " | ".join(_manifest_value(cell) for cell in cells) + " |")
    if source_changes and not input_bytes_changed:
        lines += ["", "The source records changed and the input file checksums match."]
    if (input_bytes_changed or setting_changes) and (before["commit"] != after["commit"] or has_local_changes):
        lines += [
            "", "The observed timing and model differences include changes to both code and study inputs or settings."
            " This pair measures their combined effect. Isolating either effect requires holding the other fixed.",
        ]
    return lines


def compare_runs(baseline: Path, candidate: Path, output: Path) -> None:
    """Write joined comparison tables and a short Markdown report."""
    if output.resolve() in {baseline.resolve(), candidate.resolve()}:
        raise ValueError("Choose a separate output directory for the comparison.")
    before = json.loads((baseline / "run.json").read_text(encoding="utf-8"))
    after = json.loads((candidate / "run.json").read_text(encoding="utf-8"))
    for field in ("case", "cache", "tables"):
        if before[field] != after[field]:
            raise ValueError(f"Cannot compare runs because their {field} differ. Check the two run manifests.")

    tables = {
        name: _compare_table(baseline, candidate, name, metadata)
        for name, metadata in before["tables"].items()
    }
    write_tables(output, tables)
    output.mkdir(parents=True, exist_ok=True)

    before_seconds = before["elapsed_seconds"]
    after_seconds = after["elapsed_seconds"]
    lines = [
        f"# Benchmark comparison for {before['case']}",
        "",
        f"Cache mode **{before['cache']}**",
    ]
    lines.extend(_run_changes(before, after))
    lines += [
        "", "## Runtime and storage", "",
        f"- Baseline took {before_seconds:.3f} s.",
        f"- Candidate took {after_seconds:.3f} s.",
    ]
    elapsed_difference = f"{after_seconds - before_seconds:+.3f} s"
    if before["environment"] == after["environment"] and before_seconds > 0:
        elapsed_change = (after_seconds / before_seconds - 1) * 100
        elapsed_difference += f" ({elapsed_change:+.1f}%)"
    lines += ["", f"Observed elapsed time difference was {elapsed_difference}."]
    if before["environment"] != after["environment"]:
        lines += ["", "The runtime environments differ. Treat the candidate as a new timing baseline."]

    memory_key = "trace_python_peak_rss_bytes"
    if memory_key in before or memory_key in after:
        lines += [
            "", f"Peak memory during traced stages (sampled Python process RSS) was "
            f"{_format_bytes(before.get(memory_key))} for the baseline and "
            f"{_format_bytes(after.get(memory_key))} for the candidate.",
        ]
    if "starting_cache_bytes" in before and "starting_cache_bytes" in after:
        lines += [
            "", "| File storage | Baseline start | Baseline end | Candidate start | Candidate end |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
        for folder in ("package", "project"):
            sizes = [
                _format_bytes(run[field].get(folder))
                for run in (before, after) for field in ("starting_cache_bytes", "ending_cache_bytes")
            ]
            lines.append("| " + " | ".join([folder.capitalize(), *sizes]) + " |")
    lines += [
        "", "## Largest model changes by indicator", "",
        "The gaps use model minus reference for the same row. The tables include every row.",
        "",
        "| Table | Indicator | Scope | Model change | Baseline gap | Candidate gap | Unit | Reference role |",
        "| --- | --- | --- | ---: | ---: | ---: | --- | --- |",
    ]
    for name, table in tables.items():
        for indicator_rows in table.partition_by("indicator", maintain_order=True):
            rows = indicator_rows.with_columns(pl.col("model_change").abs().alias("_size"))
            row = rows.sort("_size", descending=True, nulls_last=True).row(0, named=True)
            keys = before["tables"][name]["keys"]
            scope = ", ".join(f"{key}={row[key]}" for key in keys) if keys else "Full study"
            cells = [
                f"[{name}](tables/{name}.parquet)", row["indicator"], scope,
                _format_difference(row["model_change"]), _format_difference(row["baseline_gap"]),
                _format_difference(row["candidate_gap"]), row["difference_unit"], row["source_role"] or "",
            ]
            lines.append("| " + " | ".join(str(cell).replace("|", "&#124;") for cell in cells) + " |")
    (output / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _format_difference(value):
    return "Unavailable" if value is None else f"{value:+.3g}"


def _format_bytes(value):
    return "Unavailable" if value is None else f"{value / (1024 ** 2):.2f} MiB"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    compare_runs(args.baseline, args.candidate, args.output)


if __name__ == "__main__":
    main()
