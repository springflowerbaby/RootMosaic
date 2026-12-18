"""Recompute per-run metrics from results/per-run.jsonl and print the result tables.

Metrics (per run, then averaged with equal weight; unranked runs score zero):
  R = number of labeled root entities; pred = ranking with duplicates removed.
  Hit@1, Hit@3: any root in the top 1 / top 3.
  Recall@R = |top-R ∩ roots| / R;  FullHit@R = 1 if top-R equals the root set.
  NDCG@R  = sum over top-R positions i of [pred_i in roots] / log2(i+2), divided by sum_{i<R} 1/log2(i+2).
Usage: python scripts/tables.py
"""
import json, math
from pathlib import Path
ROWS = [json.loads(x) for x in open(Path(__file__).resolve().parents[1] / 'results' / 'per-run.jsonl', encoding='utf-8')]
KEYS = ('Hit1', 'Hit3', 'Recall', 'FullHit', 'NDCG')

def metric(ranking, roots):
    roots = set(roots); r = len(roots); pred = list(dict.fromkeys(ranking)); top = set(pred[:r])
    w = [1 / math.log2(i + 2) for i in range(r)]
    return dict(Hit1=int(bool(roots & set(pred[:1]))), Hit3=int(bool(roots & set(pred[:3]))), Recall=len(top & roots) / r,
                FullHit=int(top == roots), NDCG=sum(v for i, v in enumerate(w) if i < len(pred) and pred[i] in roots) / sum(w))

def scores(row, arm):
    a = row.get(arm) or row['B_thinking_4096']          # the 8192 rerun only replaces the 13 runs it covers
    m = metric(a['ranking'], row['roots'])
    assert all(abs(m[k] - a[k]) < 1e-12 for k in KEYS), (row['sample_id'], arm)   # stored metrics must agree
    return m

def table(arm, title, keep=lambda r: True):
    print('\n' + title + '\n')
    print('| Dataset |    R |  Hit@1 |  Hit@3 | Recall@R | FullHit@R | NDCG@R |')
    print('| ------- | ---: | -----: | -----: | -------: | --------: | -----: |')
    groups = [(s, R, [r for r in ROWS if keep(r) and r['system'] == s and r['R'] == R]) for s in ('RM-TT', 'RM-RS') for R in (1, 2, 3)]
    groups.append(('Overall', 'All', [r for r in ROWS if keep(r)]))
    for s, R, sub in groups:
        if not sub: continue
        ms = [scores(r, arm) for r in sub]
        print('| %-7s | %4s | ' % (s, R) + ' | '.join('%6.4f' % (sum(m[k] for m in ms) / len(ms)) for k in KEYS) + ' |   (N=%d)' % len(sub))

table('A_nonthinking_512', 'A selection, DeepSeek-V4-Flash non-thinking (max_tokens 512)')
table('B_thinking_4096', 'B selection, thinking mode (max_tokens 4096) - main result')
table('B_thinking_8192_rerun', 'B selection, thinking mode, 13 failed runs re-run with max_tokens 8192 (supplementary)')
table('B_thinking_4096', 'B selection, thinking 4096, excluding the 25 selection-pilot runs', keep=lambda r: not r['selection_pilot'])
