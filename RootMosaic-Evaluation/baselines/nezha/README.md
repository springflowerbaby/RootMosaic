# Nezha

[Reference code · Nezha](https://github.com/IntelligentDDS/Nezha) | [Adapter base · Nezha](https://github.com/IntelligentDDS/Nezha/tree/d8140101fdb4e7dfb60d3ef9f64706f382b68470) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

[Source patch](../../patches/Nezha.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/nezha/run.py
python baselines/nezha/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/nezha/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

The RM-TT [adapter](../../adapters/tools/run_mrcbench_adapter_baselines.py) ranks candidates using anomaly magnitude, persistence and graph proximity. It selects the highest-scoring service as the reference. The [configured RecShop edge list](../../adapters/tools/mrcbench_common.py) has no nodes in common with the 21 TrainTicket entities in the archived rankings. The reference therefore receives proximity 1 and all other ranked entities receive the default 0.25. This scoring rule runs in the local adapter independently of the upstream package.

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
