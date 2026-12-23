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
