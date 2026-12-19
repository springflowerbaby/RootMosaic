# MicroRank

[Reference code · MicroRank](https://github.com/IntelligentDDS/MicroRank) | [Adapter base · RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/microrank.py) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

The native adapter calls the RCAEval implementation. The reference repository is provided for attribution.

[Source patch](../../patches/RCAEval.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/microrank/run.py
python baselines/microrank/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/microrank/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

RCAEval MicroRank derives candidate entities from the captured TrainTicket traces.

* [Rankings](../../data/RM-TT/predictions/microrank.csv) | Settings [F0](../../config/RM-TT/F0/microrank.json) · [F1](../../config/RM-TT/F1/microrank.json) · [F2](../../config/RM-TT/F2/microrank.json) · [F3](../../config/RM-TT/F3/microrank.json)
* Adapters [run_rcaeval_trace_mrcbench.py](../../adapters/tools/run_rcaeval_trace_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/microrank/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Use the same adapter with RecShop spans and the final RM-RS trace predictions.

* [Rankings](../../data/RM-RS/predictions/microrank.csv) | Settings [F0](../../config/RM-RS/F0/microrank.json) · [F1](../../config/RM-RS/F1/microrank.json) · [F2](../../config/RM-RS/F2/microrank.json) · [F3](../../config/RM-RS/F3/microrank.json)
* Adapters [run_rcaeval_trace_mrcbench.py](../../adapters/tools/run_rcaeval_trace_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/microrank/run.py --action native --workspace ../rm-work --dataset RM-RS --fold 0 --step score
```
