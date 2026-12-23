"""Summarise repeated benchmark runs and their final-step fit."""

import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

import polars as pl

from benchmarks.effort import EFFORTS


def _number(value):
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def _cell(value):
    return str(value).replace('|', '&#124;').replace('\n', ' ')


def _format(value):
    return 'Unavailable' if value is None else f'{value:.4g}'


def _display(value, kind, indicator):
    if value is None:
        return 'Unavailable'
    if kind == 'resource' and indicator.endswith('_byte_seconds'):
        return f'{value / (1024 ** 3 * 60):.4g} GiB·minutes'
    if kind == 'resource' and indicator.endswith('_bytes') and indicator.startswith(('memory_', 'disk_')):
        return f'{value / 1024 ** 3:.4g} GiB'
    return _format(value)


def effort_key(effort):
    case, steps, profile = effort
    profile_order = EFFORTS.index(profile) if profile in EFFORTS else len(EFFORTS)
    try:
        return case, 0, int(steps), profile_order, profile
    except (TypeError, ValueError):
        return case, 1, str(steps), profile_order, profile


def run_effort(run):
    benchmark = run.get('benchmark') or {}
    return (str(benchmark.get('case', 'unknown')), str(benchmark.get('steps', 'unknown')),
            str(benchmark.get('effort') or 'unknown'))


def input_identity(run):
    study = run.get('study') or {}
    files = run.get('sources')
    population = study.get('population_groups_sha256')
    if not files or not population or any(not item.get('sha256') for item in files):
        return None
    return json.dumps({'files': sorted(files, key=lambda item: item.get('path', '')),
                       'population_groups_sha256': population}, sort_keys=True)


def collect(root: Path):
    """Read run manifests and return long-form observations and manifests."""
    rows, manifests = [], []
    for path in sorted(root.glob('*/run.json')):
        run = json.loads(path.read_text(encoding='utf-8'))
        if run.get('format_version') != 1:
            raise ValueError(f'Unsupported format_version in {path}')
        manifests.append(run)
        benchmark = run.get('benchmark', {})
        common = {'case': str(benchmark.get('case', 'unknown')), 'run': path.parent.name,
                  'repetition': str(benchmark.get('repetition', 'unknown')),
                  'steps': str(benchmark.get('steps', 'unknown')),
                  'effort': str(benchmark.get('effort') or 'unknown'),
                  'run_manifest': f'{path.parent.name}/run.json',
                  'total_seconds': _number((run.get('timings') or {}).get('total')),
                  'simulation_seconds': _number((run.get('timings') or {}).get('simulation')),
                  'cpu_seconds': _number(((run.get('resources') or {}).get('total') or {}).get('cpu_seconds')),
                  'simulation_cpu_seconds': _number(((run.get('resources') or {}).get('simulation') or {}).get('cpu_seconds'))}
        if not run.get('status', {}).get('success', False):
            continue
        for name, value in run.get('timings', {}).items():
            if value is None or _number(value) is not None:
                rows.append({**common, 'kind': 'timing', 'table': '', 'indicator': name,
                             'scope': '', 'unit': 'seconds', 'source_role': '', 'value': _number(value), 'reference': None, 'gap': None})
        for period in ('total', 'simulation'):
            for name, value in run.get('resources', {}).get(period, {}).items():
                if value is None or _number(value) is not None:
                    rows.append({**common, 'kind': 'resource', 'table': period, 'indicator': name,
                                 'scope': '', 'unit': '', 'source_role': '', 'value': _number(value), 'reference': None, 'gap': None})
        study = run.get('study') or {}
        for name, meta in (study.get('tables') or {}).items():
            table_path = path.parent / 'tables' / f'{name}.parquet'
            if not table_path.exists():
                for indicator in meta.get('model_columns', []):
                    units = meta.get('units', '')
                    rows.append({**common, 'kind': 'fit', 'table': name, 'indicator': indicator,
                                 'scope': '(table unavailable)', 'unit': units.get(indicator, '') if isinstance(units, dict) else units,
                                 'source_role': meta.get('source_role') or '', 'value': None, 'reference': None, 'gap': None})
                continue
            table = pl.read_parquet(table_path)
            if 'step' in table.columns and table.height:
                # Compare the final observed step, independently for each run.
                table = table.filter(pl.col('step') == table['step'].max())
            for record in table.to_dicts():
                scope = json.dumps({k: record.get(k) for k in meta.get('keys', []) if k != 'step'}, sort_keys=True, ensure_ascii=False, default=str)
                for indicator in meta.get('model_columns', []):
                    value = _number(record.get(indicator))
                    reference = _number(record.get(meta.get('reference_columns', {}).get(indicator)))
                    share = indicator in meta.get('share_columns', [])
                    units = meta.get('units', '')
                    rows.append({**common, 'kind': 'fit', 'table': name, 'indicator': indicator,
                                 'scope': scope, 'unit': units.get(indicator, '') if isinstance(units, dict) else units,
                                 'source_role': meta.get('source_role') or '', 'value': value, 'reference': reference,
                                 'gap': (value - reference) * (100 if share else 1) if value is not None and reference is not None else None})
            if name == 'survey_coverage':
                # Zone counts partition the study population; do not treat missing counts as zero.
                for indicator in meta.get('model_columns', []):
                    values = [_number(value) for value in table[indicator].to_list()]
                    units = meta.get('units', '')
                    rows.append({**common, 'kind': 'fit', 'table': name, 'indicator': indicator,
                                 'scope': 'All zones', 'unit': units.get(indicator, '') if isinstance(units, dict) else units,
                                 'source_role': meta.get('source_role') or '',
                                 'value': sum(values) if values and all(value is not None for value in values) else None,
                                 'reference': None, 'gap': None})
    return rows, manifests


def aggregate(rows):
    groups = defaultdict(list)
    for row in rows:
        key = tuple(row[k] for k in ('case', 'steps', 'kind', 'table', 'indicator', 'scope', 'unit', 'source_role', 'effort'))
        groups[key].append(row)
    result = {}
    for key, observations in sorted(groups.items(), key=lambda item: (effort_key((*item[0][:2], item[0][8])), item[0][2:8])):
        summaries = {}
        for field in ('value', 'reference', 'gap'):
            values = [r[field] for r in observations if r[field] is not None]
            summaries[field] = (median(values), min(values), max(values), len(values)) if values else (None, None, None, 0)
        result[key] = summaries
    return result


def write_scorecard(root: Path):
    """Write scorecard.md and long-form scorecard.parquet in root."""
    root = Path(root)
    rows, manifests = collect(root)
    root.mkdir(parents=True, exist_ok=True)
    schema = {'case': pl.String, 'run': pl.String, 'repetition': pl.String, 'steps': pl.String, 'kind': pl.String,
              'table': pl.String, 'indicator': pl.String, 'scope': pl.String, 'unit': pl.String,
              'source_role': pl.String, 'value': pl.Float64, 'reference': pl.Float64, 'gap': pl.Float64,
              'run_manifest': pl.String, 'total_seconds': pl.Float64, 'simulation_seconds': pl.Float64,
              'effort': pl.String, 'cpu_seconds': pl.Float64, 'simulation_cpu_seconds': pl.Float64}
    pl.DataFrame(rows, schema=schema).write_parquet(root / 'scorecard.parquet')
    successful = sum(bool(run.get('status', {}).get('success')) for run in manifests)
    lines = ['# Benchmark scorecard', '', f'Successful runs: {successful} / {len(manifests)}.', '',
             'Medians use successful runs. Ranges are unavailable for one observation. Gaps are model minus reference. Share gaps are in percentage points.',
             'EMP agreement is fit to a model input. Mobility uses the longest work stop in each plan to distribute the census total of employed residents. MOBPRO provides usual workplace flows and is related to the census job counts used by Mobility. MOBSCO describes enrolled residents. The model counts residents with a study stop and uses related study inputs.', '',
             '## First result and simulation', '',
             '| Case | Steps | Effort | Successful / total | First result (seconds) | Simulation (seconds) | CPU-seconds | Peak RAM | Integrated RAM | Peak disk growth | Integrated disk growth |',
             '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    groups = aggregate(rows)
    efforts = sorted({run_effort(r) for r in manifests}, key=effort_key)
    for case, steps, profile in efforts:
        matching = [r for r in manifests if run_effort(r) == (case, steps, profile)]
        cells = []
        for indicator in ('total', 'simulation'):
            entries = [v['value'] for k, v in groups.items() if k[0] == case and k[1] == steps and k[8] == profile and k[2] == 'timing' and k[4] == indicator]
            if entries:
                med, low, high, n = entries[0]
                spread = f'{_format(low)}–{_format(high)}' if n > 1 else 'spread unavailable'
                cells.append(f'{_format(med)} ({spread}; n={n})')
            else:
                cells.append('Unavailable')
        totals = {key[4]: summary["value"][0] for key, summary in groups.items()
                  if key[:4] == (case, steps, "resource", "total") and key[8] == profile}
        for indicator in ("cpu_seconds", "memory_peak_bytes", "memory_byte_seconds",
                          "disk_peak_bytes", "disk_byte_seconds"):
            cells.append(_display(totals.get(indicator), "resource", indicator))
        successes = sum(bool(run.get("status", {}).get("success")) for run in matching)
        lines.append(f"| {_cell(case)} | {_cell(steps)} | {_cell(profile)} | {successes} / {len(matching)} | " + " | ".join(cells) + " |")
    lines += ['', '## Failed runs', '', '| Case | Steps | Effort | Phase | Count |', '| --- | --- | --- | --- | ---: |']
    failures = defaultdict(int)
    for run in manifests:
        status = run.get('status') or {}
        if not status.get('success'):
            failures[(*run_effort(run), str(status.get('phase') or 'unknown'))] += 1
    for (case, steps, profile, phase), count in sorted(failures.items(), key=lambda item: (effort_key(item[0][:3]), item[0][3])):
        lines.append(f'| {_cell(case)} | {_cell(steps)} | {_cell(profile)} | {_cell(phase)} | {count} |')
    if not failures:
        lines.append('| None | | | | 0 |')
    lines += ['', '## Input identity across efforts', '']
    for case in sorted({case for case, _, _ in efforts}):
        identities = [input_identity(r) for r in manifests if str(r.get('benchmark', {}).get('case', 'unknown')) == case]
        state = 'unknown' if None in identities else ('differ' if len(set(identities)) > 1 else 'match')
        lines.append(f'- {_cell(case)}: {state}.')
    metadata = {json.dumps(run.get("study", {}).get("table_metadata"), sort_keys=True, ensure_ascii=False)
                for run in manifests if run.get("study", {}).get("table_metadata")}
    if metadata:
        lines += ["", "## Table metadata", ""]
        for entry in sorted(metadata):
            lines.append("- " + ", ".join(f"{_cell(k)} = {_cell(v)}" for k, v in json.loads(entry).items()))
    lines += ['', '## Main indicators and resources', '',
             'Detailed coverage and workplace rows are in [scorecard.parquet](scorecard.parquet). Each row links to its run manifest and includes total and simulation seconds.', '',
             '| Case | Steps | Effort | Kind | Table | Indicator | Scope | Unit | Role | Model median (range; n) | Reference median (range; n) | Gap median (range; n) |',
             '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    for key, summary in groups.items():
        if key[2] == 'fit' and key[5] != '(table unavailable)' and (
            (key[3] == 'survey_coverage' and key[5] != 'All zones') or key[3] in ('workplace.pairs', 'education.pairs')
        ):
            continue
        med, low, high, n = summary['value']
        display = lambda value: _display(value, key[2], key[4])
        spread = f'{display(low)}–{display(high)}' if n > 1 else 'spread unavailable'
        others = []
        for field in ('reference', 'gap'):
            midpoint, lower, upper, count = summary[field]
            if not count:
                others.append("Unavailable" if key[2] == "fit" else "")
                continue
            interval = f'{_format(lower)}–{_format(upper)}' if count > 1 else 'spread unavailable'
            others.append(f'{_format(midpoint)} ({interval}; {count})')
        cells = [*key[:2], key[8], *key[2:8], f'{display(med)} ({spread}; {n})', *others]
        lines.append('| ' + ' | '.join(_cell(v) for v in cells) + ' |')
    (root / 'scorecard.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
