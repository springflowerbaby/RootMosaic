# DiagFusion

[Reference code · DiagFusion](https://github.com/AIOps-Lab-NKU/DiagFusion) | [Adapter base · DiagFusion](https://github.com/AIOps-Lab-NKU/DiagFusion/tree/9ec3f73ad3de15cb7bbd51d02fde90af0af26514) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/diagfusion/run.py
python baselines/diagfusion/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/diagfusion/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

The RM-TT adapter builds service prototypes from training-fold observations. For each service, it estimates the mean anomaly score in root and non-root examples and a smoothed root prior. A multi-root run can contribute to several services. The adapter ranks services by the adjusted anomaly score plus the prior. This local scoring rule uses fold statistics in place of the upstream classifier.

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
