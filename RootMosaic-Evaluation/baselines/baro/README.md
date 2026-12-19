# BARO

[Reference code · BARO](https://github.com/phamquiluan/baro) | [Adapter base · baro](https://github.com/phamquiluan/baro/tree/e35f4ec1095e5cac891d52de9ad18a5b32a37ec8) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/baro/run.py
python baselines/baro/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/baro/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

Rank each service or database by its maximum metric anomaly score. The historical random forest branch is unused.

* [Rankings](../../data/RM-TT/predictions/baro.csv) | Settings [F0](../../config/RM-TT/F0/baro.json) · [F1](../../config/RM-TT/F1/baro.json) · [F2](../../config/RM-TT/F2/baro.json) · [F3](../../config/RM-TT/F3/baro.json) · [RM-TT](../../config/RM-TT/baro.json)
* Adapters [tt_baro.py](../../adapters/tt_baro.py) · [run_tt_baro_eadro_fold4.py](../../adapters/multirca_bench/scripts/run_tt_baro_eadro_fold4.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/baro/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Use the external BARO robust scorer on RecShop metrics.

* [Rankings](../../data/RM-RS/predictions/baro.csv) | Settings [F0](../../config/RM-RS/F0/baro.json) · [F1](../../config/RM-RS/F1/baro.json) · [F2](../../config/RM-RS/F2/baro.json) · [F3](../../config/RM-RS/F3/baro.json)
* Adapters [run_baro_mrcbench.py](../../adapters/tools/run_baro_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/baro/run.py --action native --workspace ../rm-work --dataset RM-RS --fold 0 --step score
```
