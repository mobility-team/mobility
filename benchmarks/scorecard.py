"""Summarise repeated benchmark runs and their final-step fit."""

import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

import polars as pl


def _number(value):
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def _cell(value):
    return str(value).replace('|', '&#124;').replace('\n', ' ')


def _format(value):
    return 'Unavailable' if value is None else f'{value:.4g}'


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
                  'repetition': str(benchmark.get('repetition', 'unknown'))}
        if not run.get('status', {}).get('success', False):
            continue
        for name, value in run.get('timings', {}).items():
            if _number(value) is not None:
                rows.append({**common, 'kind': 'timing', 'table': '', 'indicator': name,
                             'scope': '', 'unit': 'seconds', 'source_role': '', 'value': _number(value), 'reference': None, 'gap': None})
        for period in ('total', 'simulation'):
            for name, value in run.get('resources', {}).get(period, {}).items():
                if _number(value) is not None:
                    rows.append({**common, 'kind': 'resource', 'table': period, 'indicator': name,
                                 'scope': '', 'unit': '', 'source_role': '', 'value': _number(value), 'reference': None, 'gap': None})
        study = run.get('study') or {}
        for name, meta in (study.get('tables') or {}).items():
            table_path = path.parent / 'tables' / f'{name}.parquet'
            if not table_path.exists():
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
    return rows, manifests


def aggregate(rows):
    groups = defaultdict(list)
    for row in rows:
        key = tuple(row[k] for k in ('case', 'kind', 'table', 'indicator', 'scope', 'unit', 'source_role'))
        groups[key].append(row)
    result = {}
    for key, observations in sorted(groups.items()):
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
    schema = {'case': pl.String, 'run': pl.String, 'repetition': pl.String, 'kind': pl.String,
              'table': pl.String, 'indicator': pl.String, 'scope': pl.String, 'unit': pl.String,
              'source_role': pl.String, 'value': pl.Float64, 'reference': pl.Float64, 'gap': pl.Float64}
    pl.DataFrame(rows, schema=schema).write_parquet(root / 'scorecard.parquet')
    successful = sum(bool(run.get('status', {}).get('success')) for run in manifests)
    lines = ['# Benchmark scorecard', '', f'Successful runs: {successful} / {len(manifests)}.', '',
             'Medians use successful runs. Ranges are unavailable for one observation. Gaps are model minus reference; share gaps are in percentage points.',
             'EMP is a model input, so its agreement measures fit to that input. MOBPRO workplace flows are a reference related to the census job counts used by the model.', '',
             '| Case | Kind | Table | Indicator | Scope | Unit | Role | Model median (range; n) | Reference median | Gap median |',
             '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    for key, summary in aggregate(rows).items():
        med, low, high, n = summary['value']
        spread = f'{_format(low)}–{_format(high)}' if n > 1 else 'spread unavailable'
        cells = [*key, f'{_format(med)} ({spread}; {n})', _format(summary['reference'][0]), _format(summary['gap'][0])]
        lines.append('| ' + ' | '.join(_cell(v) for v in cells) + ' |')
    (root / 'scorecard.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
