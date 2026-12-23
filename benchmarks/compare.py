"""Compare repeated benchmark runs from two revisions."""

import argparse
import json
from pathlib import Path

from benchmarks.scorecard import aggregate, collect, effort_key, input_identity, run_effort, _cell, _display, _format


def _environment(run):
    environment = run.get('environment') or {}
    return {key: value for key, value in environment.items() if key not in ('revision', 'checkout_revision', 'image_preexisting', 'thread_settings')}


def _state(left, right):
    if not left or not right or any(value is None or value == {} or value == [] for value in left + right):
        return 'unknown'
    before = {json.dumps(value, sort_keys=True) for value in left}
    after = {json.dumps(value, sort_keys=True) for value in right}
    return 'match' if before == after and len(before) == 1 else 'differ'


def compare(baseline: Path, candidate: Path, output: Path):
    """Write a comparison of medians and recorded run conditions."""
    baseline, candidate, output = Path(baseline), Path(candidate), Path(output)
    if output.resolve() in (baseline.resolve(), candidate.resolve()):
        raise ValueError('Choose a separate output directory.')
    before_rows, before_runs = collect(baseline)
    after_rows, after_runs = collect(candidate)
    before, after = aggregate(before_rows), aggregate(after_rows)
    lines = ['# Benchmark comparison', '',
             f"Successful runs: baseline {sum(bool(r.get('status', {}).get('success')) for r in before_runs)} / {len(before_runs)}; candidate {sum(bool(r.get('status', {}).get('success')) for r in after_runs)} / {len(after_runs)}.", '',
             'Values are medians of successful runs. Share gaps are signed model minus reference in percentage points. Agreement change is the change in absolute gap. Negative values indicate closer agreement.',
             'EMP agreement is fit to a model input. Mobility uses the longest work stop in each plan to distribute the census total of employed residents. MOBPRO provides usual workplace flows and is related to the census job counts used by Mobility. MOBSCO describes enrolled residents. The model counts residents with a study stop and uses related study inputs.', '', '## Run conditions', '']
    fields = {'revision': lambda r: r.get('benchmark', {}).get('revision'),
              'environment revision': lambda r: (r.get('environment') or {}).get('revision'),
              'settings': lambda r: (r.get('study') or {}).get('settings'),
              'inputs': input_identity,
              'definitions': lambda r: (r.get('study') or {}).get('tables'),
              'reference roles': lambda r: (r.get('study') or {}).get('sources'),
              'threads': lambda r: (r.get('study') or {}).get('thread_settings'),
              'model parameters': lambda r: (r.get('study') or {}).get('resolved_model_parameters'),
              'environment': _environment}
    # Changes between effort levels can confound a scaling comparison too.
    for label, runs in (('baseline', before_runs), ('candidate', after_runs)):
        for case in sorted({str(r.get('benchmark', {}).get('case', 'unknown')) for r in runs}):
            selected = [r for r in runs if str(r.get('benchmark', {}).get('case', 'unknown')) == case]
            identities = [fields['inputs'](r) for r in selected]
            state = 'unknown' if None in identities else ('differ' if len(set(identities)) > 1 else 'match')
            lines.append(f'- {_cell(label)} inputs across effort levels for {_cell(case)}: {state}.')
    efforts = sorted({run_effort(r) for r in before_runs + after_runs}, key=effort_key)
    for case, steps, profile in efforts:
        lines += ['', f'### {_cell(case)}, {_cell(steps)} steps, {_cell(profile)} effort', '']
        for label, getter in fields.items():
            left = [getter(r) for r in before_runs if run_effort(r) == (case, steps, profile)]
            right = [getter(r) for r in after_runs if run_effort(r) == (case, steps, profile)]
            status = _state(left, right)
            details = ''
            if label in ('revision', 'environment revision'):
                details = f"; baseline {_cell(', '.join(sorted({str(v) for v in left if v is not None})) or 'unknown')}; candidate {_cell(', '.join(sorted({str(v) for v in right if v is not None})) or 'unknown')}"
            elif status == 'differ' and all(isinstance(v, dict) for v in left + right):
                keys = set().union(*(v.keys() for v in left + right))
                changed = [key for key in sorted(keys) if _state([v.get(key) for v in left], [v.get(key) for v in right]) != 'match']
                details = f" ({_cell(', '.join(changed))})"
            lines.append(f'- {label}: {status}{details}.')
    lines += ['', '## Time to first result and simulation', '',
              '| Case | Steps | Effort | Baseline first result (seconds) | Candidate first result (seconds) | Baseline simulation (seconds) | Candidate simulation (seconds) |',
              '| --- | --- | --- | --- | --- | --- | --- |']
    for case, steps, profile in efforts:
        cells = []
        for indicator in ('total', 'simulation'):
            for groups in (before, after):
                values = [v['value'] for k, v in groups.items() if k[0] == case and k[1] == steps and k[8] == profile and k[2] == 'timing' and k[4] == indicator]
                if values:
                    med, low, high, n = values[0]
                    spread = f'{_format(low)}–{_format(high)}' if n > 1 else 'spread unavailable'
                    cells.append(f'{_format(med)} ({spread}; n={n})')
                else:
                    cells.append('Unavailable')
        lines.append('| ' + ' | '.join(_cell(v) for v in (case, steps, profile, *cells)) + ' |')
    lines += ['', '## Results and resources', '',
              'Detailed coverage and workplace rows are retained in each run directory and scorecard parquet file.', '',
              '| Case | Steps | Effort | Kind | Table | Indicator | Scope | Unit | Role | Baseline median (range; n) | Candidate median (range; n) | Change | Relative change | Baseline gap | Candidate gap | Agreement change |', '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |']
    for key in sorted(before.keys() | after.keys(), key=lambda key: (effort_key((*key[:2], key[8])), key[2:8])):
        if key[2] == 'fit' and key[5] != '(table unavailable)' and (
            (key[3] == 'survey_coverage' and key[5] != 'All zones') or key[3] in ('workplace.pairs', 'education.pairs')
        ):
            continue
        a, b = before.get(key), after.get(key)
        av = a['value'][0] if a else None
        bv = b['value'][0] if b else None
        ag = a['gap'][0] if a else None
        bg = b['gap'][0] if b else None
        change = bv - av if av is not None and bv is not None else None
        relative = change / abs(av) * 100 if change is not None and av != 0 else None
        agreement = abs(bg) - abs(ag) if ag is not None and bg is not None else None
        formatted = []
        for summary in (a, b):
            if summary is None:
                formatted.append('Unavailable')
                continue
            med, low, high, n = summary['value']
            spread = f'{_display(low, key[2], key[4])}–{_display(high, key[2], key[4])}' if n > 1 else 'spread unavailable'
            formatted.append(f'{_display(med, key[2], key[4])} ({spread}; n={n})')
        cells = [*key[:2], key[8], *key[2:8], *formatted, _display(change, key[2], key[4]), _format(relative) + ('%' if relative is not None else ''), _format(ag), _format(bg), _format(agreement)]
        lines.append('| ' + ' | '.join(_cell(v) for v in cells) + ' |')
    output.mkdir(parents=True, exist_ok=True)
    (output / 'comparison.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('baseline', 'candidate', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    args = parser.parse_args()
    compare(args.baseline, args.candidate, args.output)


if __name__ == '__main__':
    main()
