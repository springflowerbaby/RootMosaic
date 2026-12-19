# E-Diagnosis

[Reference code · PyRCA](https://github.com/salesforce/PyRCA) | [Adapter base · RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/__init__.py) | [Configuration](config.json) | [Runner](run.py) | [Setup](../../BASELINES.md)

The RCAEval wrapper loads EpsilonDiagnosis from PyRCA. Install PyRCA for native execution.

[Source patch](../../patches/RCAEval.patch) against the linked revision. Apply only for paths using this external checkout.

Run these commands from `RootMosaic-Evaluation/`. The default action scores saved rankings. The plan action prints the adapter commands.

```sh
python baselines/e_diagnosis/run.py
python baselines/e_diagnosis/run.py --action plan --dataset RM-TT --fold 0
```

Outputs under `runs/e_diagnosis/<dataset>/` contain case scores, fold summaries, the Table 4 row and Figure 5 comparisons.

## RM-TT

Pass the per-case metric series to RCAEval E-Diagnosis and map metric rankings to entities.

* [Rankings](../../data/RM-TT/predictions/e_diagnosis.csv) | Settings [F0](../../config/RM-TT/F0/e_diagnosis.json) · [F1](../../config/RM-TT/F1/e_diagnosis.json) · [F2](../../config/RM-TT/F2/e_diagnosis.json) · [F3](../../config/RM-TT/F3/e_diagnosis.json)
* Adapters [run_rcaeval_metric_mrcbench.py](../../adapters/tools/run_rcaeval_metric_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/e_diagnosis/run.py --action native --workspace ../rm-work --dataset RM-TT --fold 0 --step score
```

## RM-RS

Apply the same metric adapter to RecShop with the RM-RS test IDs.

* [Rankings](../../data/RM-RS/predictions/e_diagnosis.csv) | Settings [F0](../../config/RM-RS/F0/e_diagnosis.json) · [F1](../../config/RM-RS/F1/e_diagnosis.json) · [F2](../../config/RM-RS/F2/e_diagnosis.json) · [F3](../../config/RM-RS/F3/e_diagnosis.json)
* Adapters [run_rcaeval_metric_mrcbench.py](../../adapters/tools/run_rcaeval_metric_mrcbench.py)
* Native execution — score each fold separately (0 to 3). Steps in order — score.

```sh
python baselines/e_diagnosis/run.py --action native --workspace ../rm-work --dataset RM-RS --fold 0 --step score
```
