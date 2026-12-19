# LagRCA

[Reference code · LagRCA](https://github.com/kjhjk566/LagRCA) | [Adapter base · LagRCA](https://github.com/kjhjk566/LagRCA/tree/27ba909210b722813e5febc4135585cef3f5911c) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

[Source patch](../../patches/LagRCA.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/lagrca/run.py
python baselines/lagrca/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/lagrca/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

The RM-TT run uses 120 normal steps, stride 16 and at most 64 training rows. For native scoring, supply precomputed fold chunks in the staged workspace under `reruns/RM-TT/chunks/MRCBENCH_MR1_LAGRCA_F0` through `MRCBENCH_MR1_LAGRCA_F3`. The archived preparation script exits before processing data. Saved-ranking replay runs directly from the CSV files.

* [Rankings](../../data/RM-TT/predictions/lagrca.csv) | Settings [F0](../../config/RM-TT/F0/lagrca.json) · [F1](../../config/RM-TT/F1/lagrca.json) · [F2](../../config/RM-TT/F2/lagrca.json) · [F3](../../config/RM-TT/F3/lagrca.json)
* Adapters [prepare_eadro_cv_mrcbench.py](../../adapters/tools/prepare_eadro_cv_mrcbench.py) · [run_lagrca_mrcbench.py](../../adapters/tools/run_lagrca_mrcbench.py)
* Native execution — score each fold separately (0 to 3) using the corresponding input chunks.

```sh
python baselines/lagrca/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Prepare all fold chunks once. Use 40 normal steps, stride 4 and at most 600 training rows.

* [Rankings](../../data/RM-RS/predictions/lagrca.csv) | Settings [F0](../../config/RM-RS/F0/lagrca.json) · [F1](../../config/RM-RS/F1/lagrca.json) · [F2](../../config/RM-RS/F2/lagrca.json) · [F3](../../config/RM-RS/F3/lagrca.json)
* Adapters [prepare_lagrca_rmrs.py](../../adapters/tools/prepare_lagrca_rmrs.py) · [run_lagrca_mrcbench.py](../../adapters/tools/run_lagrca_mrcbench.py)
* Native execution — prepare once, score each fold separately (0 to 3). Steps in order — prepare → score.

```sh
python baselines/lagrca/run.py --action native --workspace ../rm-work --dataset RM-RS --step prepare
python baselines/lagrca/run.py --action native --workspace ../rm-work --dataset RM-RS --fold 0 --step score
```
