# CIRCA

[Reference code · CIRCA](https://github.com/NetManAIOps/CIRCA) | [Adapter base · RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/circa.py) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

The native adapter calls the RCAEval implementation. The reference repository is provided for attribution.

[Source patch](../../patches/RCAEval.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/circa/run.py
python baselines/circa/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/circa/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

Use the shared RCAEval metric adapter.

* [Rankings](../../data/RM-TT/predictions/circa.csv) | Settings [F0](../../config/RM-TT/F0/circa.json) · [F1](../../config/RM-TT/F1/circa.json) · [F2](../../config/RM-TT/F2/circa.json) · [F3](../../config/RM-TT/F3/circa.json)
* Adapters [run_rcaeval_metric_mrcbench.py](../../adapters/tools/run_rcaeval_metric_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/circa/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Use the core profile and remove constant and linearly dependent columns before fitting CIRCA.

* [Rankings](../../data/RM-RS/predictions/circa.csv) | Settings [RM-RS](../../config/RM-RS/circa.json)
* Adapters [run_rmrs_circa_repair.py](../../adapters/tools/run_rmrs_circa_repair.py)
* Native execution — all folds in one invocation. Steps in order — score.

```sh
python baselines/circa/run.py --action native --workspace ../rm-work --dataset RM-RS --step score
```
