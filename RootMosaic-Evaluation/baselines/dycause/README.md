# DyCause

[Reference code · DyCause](https://github.com/PanYicheng/dycause_rca) | [Adapter base · DyCause](https://github.com/PanYicheng/dycause_rca/tree/b3f0f688432bdfac07369f37297b631486abedc0) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

[Source patch](../../patches/DyCause.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/dycause/run.py
python baselines/dycause/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/dycause/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

The RM-TT adapter selects the service with the highest anomaly score as the reference. It computes a Granger score from each other service to that reference and ranks services by `anomaly × (1 + Granger score)`. The reference receives a Granger score of zero. This calculation runs in the local adapter independently of the upstream package.

* [Rankings](../../data/RM-TT/predictions/dycause.csv) | Settings [F0](../../config/RM-TT/F0/dycause.json) · [F1](../../config/RM-TT/F1/dycause.json) · [F2](../../config/RM-TT/F2/dycause.json) · [F3](../../config/RM-TT/F3/dycause.json)
* Adapters [run_mrcbench_adapter_baselines.py](../../adapters/tools/run_mrcbench_adapter_baselines.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/dycause/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Use the DyCause integration with the RM-RS metric preprocessing and fold settings.

* [Rankings](../../data/RM-RS/predictions/dycause.csv) | Settings [RM-RS](../../config/RM-RS/dycause.json)
* Adapters [run_rmrs_dycause_repair.py](../../adapters/tools/run_rmrs_dycause_repair.py) · [run_dycause_mrcbench.py](../../adapters/tools/run_dycause_mrcbench.py)
* Native execution — all folds in one invocation. Steps in order — score.

```sh
python baselines/dycause/run.py --action native --workspace ../rm-work --dataset RM-RS --step score
```
