# RootMosaic · LLM-based baseline: RCLAgent-V2

This folder contains the LLM-method baseline experiment for the RootMosaic multi-root-cause benchmark: the multi-agent **RCLAgent-V2** (TDSC 2026) run with **DeepSeek-V4-Flash** on all 595 runs (RM-TT 250, RM-RS 345). It is a single run per configuration with no training or cross-validation.

## Contents

| Path | What it is |
|---|---|
| `README.md` | This file |
| `config.json` | Model, decoding parameters, trace selection, fusion and scoring settings |
| `adapter/agent.py`, `adapter/LICENSE` | RCLAgent-V2 recursive multi-agent reasoning adapted to RootMosaic inputs (MIT, upstream LLM4AIOps/RCLAgent-V2) |
| `inputs/B_thinking/<sample_id>.json` | The exact model input for each run under trace selection B: candidate entities and the 5 selected traces with their span metrics and log counts. No ground truth or fault identifiers |
| `results/per-run.jsonl` | One line per run: sample id, system, scenario, repeat, root set, fused ranking, per-trace rankings, status and the five metrics, for each configuration |
| `scripts/tables.py` | Recomputes every metric from the rankings, checks it against the stored values and prints the tables below |

The datasets themselves are distributed separately with RootMosaic.

## Configurations

- **A_nonthinking_512**: earlier adapter, non-thinking mode, `max_tokens` 512.
- **B_thinking_4096** (main result): trace selection following RCLAgent-V2's TrainTicket (Nezha) preprocessing. Per run, up to five traces with the longest root-span duration within the fault observation window, with health-check probes excluded. Thinking mode, `max_tokens` 4096.
- **B_thinking_8192_rerun** (supplementary): the 13 runs that failed under B_thinking_4096 (12 truncated, 1 empty response), re-run once with `max_tokens` 8192. Every other run keeps its 4096 result.

Per-trace rankings are fused by reciprocal rank. RCLAgent-V2's best-of-N selection is not used because it needs ground truth. Unranked runs score zero and stay in the denominator of 595 runs. This keeps every configuration on the same runs, and a missing ranking counts as a localization failure. Under B_thinking_4096 there are 33 such runs. The status field in per-run.jsonl marks 20 RM-RS runs as empty, because they have no trace in the fault window under any configuration. It marks the 13 failed runs above as failed.

## Main result (B_thinking_4096)

| Dataset |    R |  Hit@1 |  Hit@3 | Recall@R | FullHit@R | NDCG@R |
| ------- | ---: | -----: | -----: | -------: | --------: | -----: |
| RM-TT   |    1 | 0.1667 | 0.3333 |   0.1667 |    0.1667 | 0.1667 |
| RM-TT   |    2 | 0.6083 | 0.7167 |   0.4583 |    0.2083 | 0.4923 |
| RM-TT   |    3 | 0.6000 | 0.7000 |   0.3667 |    0.0250 | 0.4173 |
| RM-RS   |    1 | 0.3867 | 0.4667 |   0.3867 |    0.3867 | 0.3867 |
| RM-RS   |    2 | 0.7059 | 0.7765 |   0.4206 |    0.0647 | 0.4851 |
| RM-RS   |    3 | 0.4800 | 0.4800 |   0.2667 |    0.0400 | 0.3175 |
| Overall |  All | 0.5076 | 0.6017 |   0.3711 |    0.1866 | 0.4020 |

Excluding the 25 runs used to pilot trace selection (`selection_pilot` in `per-run.jsonl`) gives overall FullHit@R 0.1860. Run `python scripts/tables.py` to reproduce all tables, including A and the 8192 rerun.

## Notes

- RM-RS with R = 3 has 5 scenarios × 5 repeats. Hit@1 there is effectively scenario-level, and 8 of its 25 runs were truncated at 4,096 tokens. The 8192 rerun raises its Hit@1 to 0.8000.
- On RM-TT, duration-based selection concentrates on the inherently slow `ts-travel2-service`: it accounts for 353 of the 1,250 selected traces, and in 97 of 250 runs all five traces come from one service.
- `adapter/agent.py` exchanges model requests and tool results with a parent process over standard input and output. The internal orchestration runner (process isolation, rate limiting and accounting) is not part of this release.
