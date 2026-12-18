# Nezha

[Reference code · Nezha](https://github.com/IntelligentDDS/Nezha) | [Adapter base · Nezha](https://github.com/IntelligentDDS/Nezha/tree/d8140101fdb4e7dfb60d3ef9f64706f382b68470) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

[Source patch](../../patches/Nezha.patch) against the linked revision. Apply only for paths using this external checkout.

Run from the evaluation repository root. Replay reads saved rankings. Plan prints commands without running them.

```sh
python baselines/nezha/run.py
python baselines/nezha/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/nezha/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

The historical simplified adapter uses anomaly scores and a graph proximity term. Its [edge list](../../adapters/tools/mrcbench_common.py) is REC_SHOP_EDGES. None of the 21 distinct RM-TT entities in the archived rankings occur in that graph. In the [adapter](../../adapters/tools/run_mrcbench_adapter_baselines.py), the entry itself has distance zero. Other unconnected candidates receive the default proximity of 0.25. This result does not measure the benefit of a TrainTicket service graph. A topology-corrected rerun would be a different experiment.

* [Rankings](../../data/RM-TT/predictions/nezha.csv) | Settings [F0](../../config/RM-TT/F0/nezha.json) · [F1](../../config/RM-TT/F1/nezha.json) · [F2](../../config/RM-TT/F2/nezha.json) · [F3](../../config/RM-TT/F3/nezha.json)
* Adapters [run_mrcbench_adapter_baselines.py](../../adapters/tools/run_mrcbench_adapter_baselines.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/nezha/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Use the Nezha integration with event timestamps, span matching and event-level DAG handling.

* [Rankings](../../data/RM-RS/predictions/nezha.csv) | Settings [RM-RS](../../config/RM-RS/nezha.json)
* Adapters [run_rmrs_nezha_repair.py](../../adapters/tools/run_rmrs_nezha_repair.py)
* Native execution — all folds in one invocation. Steps in order — score.

```sh
python baselines/nezha/run.py --action native --workspace ../rm-work --dataset RM-RS --step score
```
