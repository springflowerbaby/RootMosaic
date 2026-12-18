# DiagFusion

[Reference code · DiagFusion](https://github.com/AIOps-Lab-NKU/DiagFusion) | [Adapter base · DiagFusion](https://github.com/AIOps-Lab-NKU/DiagFusion/tree/9ec3f73ad3de15cb7bbd51d02fde90af0af26514) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

Run from the evaluation repository root. Replay reads saved rankings. Plan prints commands without running them.

```sh
python baselines/diagfusion/run.py
python baselines/diagfusion/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/diagfusion/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

The simplified adapter computes per-service mean anomaly scores for root and non-root examples and a smoothed prior from the training fold. A multi-root example can contribute to several services. It ranks candidates by the adjusted anomaly score plus the prior. No classification loss is fitted on this path. This path does not execute the upstream package.

* [Rankings](../../data/RM-TT/predictions/diagfusion.csv) | Settings [F0](../../config/RM-TT/F0/diagfusion.json) · [F1](../../config/RM-TT/F1/diagfusion.json) · [F2](../../config/RM-TT/F2/diagfusion.json) · [F3](../../config/RM-TT/F3/diagfusion.json)
* Adapters [run_mrcbench_adapter_baselines.py](../../adapters/tools/run_mrcbench_adapter_baselines.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/diagfusion/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Prepare events once, then fit the dual-task TAGClassifier per fold with single-root localization labels. Training IDs are recorded per fold.

* [Rankings](../../data/RM-RS/predictions/diagfusion.csv) | Settings [F0](../../config/RM-RS/F0/diagfusion.json) · [F1](../../config/RM-RS/F1/diagfusion.json) · [F2](../../config/RM-RS/F2/diagfusion.json) · [F3](../../config/RM-RS/F3/diagfusion.json)
* Adapters [prepare_rmrs_diagfusion_events.py](../../adapters/tools/prepare_rmrs_diagfusion_events.py) · [run_rmrs_diagfusion.py](../../adapters/tools/run_rmrs_diagfusion.py)
* Native execution — prepare once, score each fold separately (0 to 3). Steps in order — prepare → score.

```sh
python baselines/diagfusion/run.py --action native --workspace ../rm-work --dataset RM-RS --step prepare
python baselines/diagfusion/run.py --action native --workspace ../rm-work --dataset RM-RS --fold 0 --step score
```
