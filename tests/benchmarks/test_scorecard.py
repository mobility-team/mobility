import json

import polars as pl

from benchmarks.compare import compare
from benchmarks.scorecard import write_scorecard


def test_scorecard_and_comparison(tmp_path):
    roots = [tmp_path / 'before', tmp_path / 'after']
    for root, value in zip(roots, [0.4, 0.6]):
        run = root / 'one'
        (run / 'tables').mkdir(parents=True)
        manifest = {'format_version': 1, 'benchmark': {'case': 'test', 'revision': root.name},
                    'status': {'success': True}, 'timings': {'simulation': 2},
                    'resources': {'total': {'cpu_seconds': 3}}, 'environment': {'os': 'test'},
                    'sources': [{'path': 'input', 'sha256': 'abc'}],
                    'study': {'settings': {'seed': 1}, 'tables': {'mode': {
                        'keys': ['step', 'mode'], 'model_columns': ['share'],
                        'reference_columns': {'share': 'reference'}, 'share_columns': ['share'],
                        'units': {'share': 'share'}, 'source_role': 'input'}}}}
        (run / 'run.json').write_text(json.dumps(manifest), encoding='utf-8')
        pl.DataFrame({'step': [1, 2], 'mode': ['car', 'car'], 'share': [0.1, value],
                      'reference': [0.5, 0.5]}).write_parquet(run / 'tables' / 'mode.parquet')
        write_scorecard(root)
    rows = pl.read_parquet(roots[0] / 'scorecard.parquet').filter(pl.col('kind') == 'fit')
    assert rows.height == 1
    assert abs(rows['gap'][0] + 10) < 1e-8
    assert 'spread unavailable' in (roots[0] / 'scorecard.md').read_text(encoding='utf-8')
    compare(*roots, tmp_path / 'comparison')
    text = (tmp_path / 'comparison' / 'comparison.md').read_text(encoding='utf-8')
    assert 'revision: differ' in text
    assert '50%' in text


def test_failed_partial_runs_efforts_and_cli(tmp_path):
    import subprocess
    import sys

    before, after = tmp_path / 'before', tmp_path / 'after'
    for root in (before, after):
        for number, steps, success in [(1, 1, True), (2, 1, True), (3, 1, False), (4, 2, True)]:
            run = root / str(number)
            run.mkdir(parents=True)
            manifest = {
                'format_version': 1,
                'benchmark': {'case': 'case', 'steps': steps, 'revision': root.name, 'repetition': number},
                'status': {'success': success},
                'timings': {'total': number * 10, 'simulation': number},
                'resources': {'total': {'memory_peak_bytes': 2 * 1024**3,
                                        'memory_byte_seconds': 60 * 1024**3}},
                'environment': {'os': 'test'},
                'sources': [{'path': 'survey', 'sha256': 'changed' if steps == 2 else 'same'}],
                'study': {'settings': {'seed': 1}, 'population_groups_sha256': 'group',
                          'table_metadata': {'coverage': 'partial'},
                          'tables': {'coverage': {'keys': ['zone'], 'model_columns': ['count'],
                                                   'units': 'people', 'source_role': 'input'}}},
            }
            (run / 'run.json').write_text(json.dumps(manifest), encoding='utf-8')
            if number == 1:
                (run / 'tables').mkdir()
                pl.DataFrame({'zone': ['a', 'b'], 'count': [10, None]}).write_parquet(run / 'tables' / 'coverage.parquet')
        write_scorecard(root)
    text = (before / 'scorecard.md').read_text(encoding='utf-8')
    assert '| case | 1 | 2 / 3 | 15 (10–20; n=2) | 1.5 (1–2; n=2) |' in text
    assert '2 GiB' in text and '1 GiB·minutes' in text
    assert 'partial' in text and '(table unavailable)' in text
    fit = pl.read_parquet(before / 'scorecard.parquet').filter(pl.col('kind') == 'fit')
    assert fit.filter(pl.col('value').is_null()).height == 3
    assert fit.filter(pl.col('value') == 10).height == 1
    output = tmp_path / 'compared'
    subprocess.run([sys.executable, '-m', 'benchmarks.compare', '--baseline', str(before),
                    '--candidate', str(after), '--output', str(output)], check=True)
    comparison = (output / 'comparison.md').read_text(encoding='utf-8')
    assert 'inputs across effort levels for case: differ' in comparison
    assert 'spread unavailable' in comparison
    assert '15 (10–20; n=2)' in comparison
