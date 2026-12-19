# RootMosaic Evaluation

[Benchmark overview](../README.md) · [12 RCA methods](baselines/README.md) · [Evaluation protocol](PROTOCOL.md) · [Adapter setup](BASELINES.md)

RootMosaic evaluates how well root cause analysis (RCA) methods locate individual faults and recover the complete set of root entities when faults occur together. This directory contains the evaluation code, experiment records and saved rankings for TrainTicket (RM-TT) and RecShop (RM-RS).

## Recompute scores

Run these commands from `RootMosaic-Evaluation/` using Python 3.10 or later. Scoring and tests use the standard library.

```sh
python -B reproduce.py --out check
python -B -m unittest -v test_replay test_baselines
```

The first command scores the saved rankings and writes CSVs to `check/`. The tests compare the individual method summaries with the [archived results](results/) for both systems.

| Dataset | Fault scenarios | Fault runs | Prediction records | Matched pairs per method |
|---|---:|---:|---:|---:|
| [RM-TT](data/RM-TT/) | 50 | 250 | 3,000 | 285 |
| [RM-RS](data/RM-RS/) | 69 | 345 | 4,140 | 390 |

Each method contributes one record per fault run. The [scoring protocol](PROTOCOL.md#entity-and-ranking-evaluation) describes entity matching, empty rankings and aggregation across folds.

## Explore a method

```sh
python -B baselines/microrank/run.py --dataset RM-TT
python -B baselines/microrank/run.py --action plan --dataset RM-RS --fold 0
```

The first command scores MicroRank’s archived RM-TT predictions and writes results to `runs/microrank/RM-TT/`. The second displays the RM-RS fold 0 command for processing raw data.

The [method directory](baselines/README.md) links each method to its reference code, configuration and dataset-specific implementation. The [adapter guide](BASELINES.md) lists the inputs, dependencies and commands for running the methods on raw telemetry.

## Inspect paired comparisons

Figure 5 tracks whether the same target appears in the top three under isolated and combined fault conditions. Each run uses its own test-fold prediction. For trained methods, cross-fold pairs can use different fitted models.

```sh
python -B audit_pairs.py
python -B inspect_pair.py --dataset RM-TT --method eadro --pair-id rmtt-001c0441f2e8
```

The audit checks pair selection and summarizes [interaction and role annotations](annotations/README.md). The Eadro example reports each run’s test fold, checkpoint hash, training membership and target rank.

| Evaluation inputs | TrainTicket | RecShop |
|---|---|---|
| Entity IDs and aliases | [RM-TT entities](data/RM-TT/entities.json) | [RM-RS entities](data/RM-RS/entities.json) |
| Scenario and sample assignments | [RM-TT folds](data/RM-TT/folds.json) | [RM-RS folds](data/RM-RS/folds.json) |
| Ranked entities by method | [RM-TT predictions](data/RM-TT/predictions/) | [RM-RS predictions](data/RM-RS/predictions/) |
| Paired runs and target entities | [RM-TT pairs](data/RM-TT/pairs.jsonl) | [RM-RS pairs](data/RM-RS/pairs.jsonl) |

## Results and supporting data

| Output | Analysis |
|---|---|
| [Table 4](results/table4.csv) | Performance by method, with [per-run scores](results/per_case.csv) and [fold summaries](results/by_method_fold.csv) |
| [Table 5](results/table5.csv) | Performance by number of distinct labeled roots |
| [Table 6](results/table6.csv) and [Table 7](results/table7.csv) | Performance by [RM-TT](data/RM-TT/groups.csv) and [RM-RS](data/RM-RS/groups.csv) scenario groups |
| [Figure 5](results/figure5.csv) | Top-three detection transitions and [individual paired observations](results/paired_observations.csv) |
| [Prediction coverage](results/candidate_coverage.csv) | Distinct entity counts, labeled roots absent from all saved rankings, empty rankings and recorded errors by method and dataset |

To render Figure 5, install Matplotlib and run `python -B plot_figure5.py`. It reads `results/figure5.csv` and writes PDF, SVG and PNG files to `results/`.

The [cell-by-cell comparison](results/manuscript_comparison.csv) identifies matches and differences between the recomputed scores and the submitted tables. The [protocol](PROTOCOL.md#source-versions) explains the differences and links to the historical calculations.

[File checksums](SHA256SUMS)
