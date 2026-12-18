# RootMosaic-Evaluation

[12 baseline entry points](baselines/README.md) · [Raw-data setup](BASELINES.md) · [Evaluation protocol](PROTOCOL.md) · [RootMosaic collection code](../README.md)

This repository contains the evaluation code and saved rankings for 12 RCA methods on RM-TT and RM-RS. The fastest way to inspect a result is to rebuild it from the frozen predictions. This takes a few seconds on a CPU and requires no downloads.

## Quick start

From this directory, use Python 3.10 or newer. The scoring path uses the standard library only.

```sh
python -B reproduce.py
python -B audit_pairs.py
python -B inspect_pair.py --dataset RM-TT --method eadro --pair-id rmtt-001c0441f2e8
python -B -m unittest -v test_replay test_baselines
```

The first command writes CSVs under [results](results/). To keep the included reference outputs unchanged, use `python -B reproduce.py --out check`. The second command checks pair selection in both systems and reports [annotation coverage](annotations/README.md). The third command shows the two test folds, checkpoint hashes, training membership and ranks for one paired target. The tests also regenerate the scores in a temporary directory and rerank all 250 RM-TT BARO cases from stored metric scores. For optional Figure 5 rendering, install Matplotlib and run `python plot_figure5.py` after the default replay. It reads `results/figure5.csv` and writes PDF, SVG and PNG files.

| Dataset | Scenarios | Fault runs | Predictions | Paired comparisons per method |
|---|---:|---:|---:|---:|
| [RM-TT](data/RM-TT/) | 50 | 250 | 3,000 | 285 |
| [RM-RS](data/RM-RS/) | 69 | 345 | 4,140 | 390 |

## Run one method

Each [method directory](baselines/) has a runner, a configuration file, links to upstream code and separate adaptation notes for each dataset. For example, to replay MicroRank on RM-TT and inspect its native command on RM-RS, run

```sh
python -B baselines/microrank/run.py --dataset RM-TT
python -B baselines/microrank/run.py --action plan --dataset RM-RS --fold 0
```

Omit the dataset to replay both systems. Look under `runs/microrank/RM-TT/` for case scores, fold scores, the Table 4 row and Figure 5 transitions. The tests compare these summaries for all 24 method–dataset combinations against the unified results. Native execution is opt-in and requires [separate inputs](BASELINES.md). The RM-TT implementations of DiagFusion, DyCause and Nezha are simplified adapters. In particular, the [historical Nezha adapter](baselines/nezha/) uses a RecShop edge list that does not cover TrainTicket entities.

## Where to look

| Question | Files |
|---|---|
| What implementation and configuration produced the rankings? | [Method guide](BASELINES.md), [adapter sources](adapters/), [run settings and CLI defaults](config/) |
| Which runs belong to each fold? | [RM-TT](data/RM-TT/folds.json), [RM-RS](data/RM-RS/folds.json). Both list train/test IDs and scenario IDs. Actual supervised training subsets are in the method configs. |
| Which rankings were scored? | [RM-TT](data/RM-TT/predictions/) and [RM-RS](data/RM-RS/predictions/), one CSV per method. Entity IDs are normalized, in descending rank order, separated by pipes. Empty lists are retained. |
| Which entities are eligible or missing? | Each dataset has an entity registry. [Observed output coverage](results/candidate_coverage.csv) lists entities ever emitted and roots never emitted. Output coverage alone does not establish a method's full candidate space. |
| Which samples are paired? | [RM-TT](data/RM-TT/pairs.jsonl) and [RM-RS](data/RM-RS/pairs.jsonl), with target, mechanism, replicate, matching evidence and both folds. [Protocol](PROTOCOL.md) explains the model choice. |
| How are tables generated? | [Replay script](reproduce.py), [scoring](adapters/rootmosaic_eval/metrics.py), [per-case scores](results/per_case.csv), [fold and method breakdown](results/by_method_fold.csv) |
| Which figures and tables can I inspect? | [Table 4](results/table4.csv), [Table 5](results/table5.csv), [Table 6](results/table6.csv), [Table 7](results/table7.csv), [Figure 5](results/figure5.csv), [pair outcomes](results/paired_observations.csv) |

## Relationship to the submitted tables

The default replay consistently uses all 12 methods, the patched Eadro network for RM-TT and the final RM-RS prediction set. It computes results before reading manuscript values. The [cell comparison](results/manuscript_comparison.csv) covers 321 reported scalars. Of these, 268 match at four decimal places, 50 differ and 3 have no supported group in the current membership file.

* Table 4 has three differences on RM-RS. They affect the BARO FullHit@R SD, DiagFusion NDCG@R SD and Nezha Recall@R mean.
* Table 5 used earlier RM-TT rankings for the Eadro column. All 12 RM-TT values differ. RM-RS agrees.
* Table 6 used different method subsets and an earlier RM-TT aggregation. Of 36 comparable values, 35 differ. The three values for disjoint_paths are unavailable under the current grouping. Missing results are printed as N/A.
* Table 7 agrees on all 18 values. Figure 5 count and rate checks cover both datasets and all 12 methods.

[Historical aggregates](results/historical_aggregates.csv) reproduce the submitted RM-TT Table 5 and 6 values from archived method means, including their actual method lists. These values have a separate provenance from the unified replay. See [protocol details](PROTOCOL.md).

## Scope

The [SHA-256 manifest](SHA256SUMS) covers the distributed files before local reruns. The saved-ranking evaluation is self-contained. Training or inferring from raw telemetry additionally requires the datasets, upstream software, model-specific dependencies and, in some cases, legacy input files. [Baseline setup](BASELINES.md) describes what is bundled and what must be supplied externally. No model weights, raw telemetry or third-party repository histories are bundled. Only the 12 methods used in the main evaluation are scored.
