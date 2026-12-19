# CauseLens

[Reference code · CauseLens](https://github.com/IntelligentDDS/CauseLens) | [Adapter base · CauseLens](https://github.com/IntelligentDDS/CauseLens/tree/f4664a2cdd3f14a5c82826d9c2cc6cf14985d9da) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

[Source patch](../../patches/CauseLens.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/causelens/run.py
python baselines/causelens/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/causelens/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

Prepare TrainTicket graphs and score the external RCA JSON against held-out IDs.

* [Rankings](../../data/RM-TT/predictions/causelens.csv) | Settings [F0](../../config/RM-TT/F0/causelens.json) · [F1](../../config/RM-TT/F1/causelens.json) · [F2](../../config/RM-TT/F2/causelens.json) · [F3](../../config/RM-TT/F3/causelens.json)
* Adapters [prepare_causelens_mrcbench.py](../../adapters/tools/prepare_causelens_mrcbench.py) · [run_causelens_compat.py](../../adapters/tools/run_causelens_compat.py) · [evaluate_causelens_mrcbench.py](../../adapters/tools/evaluate_causelens_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — prepare → upstream → score.

The example prepares the graph inputs. For a new run, supply the external training options after `--upstream-args` at the end of the launch command. Pass the resulting file to the scoring step with `--rca-json`. The archived configuration specifies the evaluation settings. The full training command must be supplied separately.

```sh
python baselines/causelens/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step prepare
```

## RM-RS

Build RecShop graphs using the fold manifest and score the external RCA JSON.

* [Rankings](../../data/RM-RS/predictions/causelens.csv) | Settings [F0](../../config/RM-RS/F0/causelens.json) · [F1](../../config/RM-RS/F1/causelens.json) · [F2](../../config/RM-RS/F2/causelens.json) · [F3](../../config/RM-RS/F3/causelens.json)
* Adapters [prepare_causelens_rmrs.py](../../adapters/tools/prepare_causelens_rmrs.py) · [run_causelens_compat.py](../../adapters/tools/run_causelens_compat.py) · [evaluate_causelens_mrcbench.py](../../adapters/tools/evaluate_causelens_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — prepare → upstream → score.

The example prepares the graph inputs. For a new run, supply the external training options after `--upstream-args` at the end of the launch command. Pass the resulting file to the scoring step with `--rca-json`. The archived configuration specifies the evaluation settings. The full training command must be supplied separately.

```sh
python baselines/causelens/run.py --action native --workspace ../rm-work --dataset RM-RS --fold 0 --step prepare
```
