# Eadro

[Reference code · Eadro](https://github.com/BEbillionaireUSD/Eadro) | [Adapter base · Eadro](https://github.com/BEbillionaireUSD/Eadro/tree/82ff9c9a7a58a9cd2b713aa78754a73c543a15db) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/eadro/run.py
python baselines/eadro/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/eadro/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

Use the patched Eadro model with the topology and 25 normal controls. Single-root cases supply localization labels.

* [Rankings](../../data/RM-TT/predictions/eadro.csv) | Settings [RM-TT](../../config/RM-TT/eadro.json)
* Adapters [prepare_rmtt.py](../../adapters/multirca_bench/baselines/eadro/prepare_rmtt.py) · [runner.py](../../adapters/multirca_bench/baselines/eadro/runner.py)
* Native execution — all folds in one invocation. Steps in order — prepare → score.

```sh
python baselines/eadro/run.py --action native --workspace ../rm-work --dataset RM-TT --step prepare
python baselines/eadro/run.py --action native --workspace ../rm-work --dataset RM-TT --step score
```

## RM-RS

Use the RecShop feature converter and the same single-label localization policy. The recorded fitting IDs and checkpoint hashes are in the settings.

* [Rankings](../../data/RM-RS/predictions/eadro.csv) | Settings [RM-RS](../../config/RM-RS/eadro.json)
* Adapters [prepare_rmrs.py](../../adapters/multirca_bench/baselines/eadro/prepare_rmrs.py) · [runner.py](../../adapters/multirca_bench/baselines/eadro/runner.py)
* Native execution — all folds in one invocation. Steps in order — prepare → score.

```sh
python baselines/eadro/run.py --action native --workspace ../rm-work --dataset RM-RS --step prepare
python baselines/eadro/run.py --action native --workspace ../rm-work --dataset RM-RS --step score
```
