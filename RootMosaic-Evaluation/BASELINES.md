# Baseline implementations

The reproducible entry point for the tables is `python reproduce.py`. The files below document the code paths used to prepare inputs and obtain predictions. They include project adapters and evaluators. Upstream packages and raw telemetry are separate inputs.

See the [12 method directories](baselines/README.md) for each runner, its pinned code link, adaptation and configuration.

## Method map

Scripts below are relative to [tools](adapters/tools/) unless a link points elsewhere. TT means RM-TT and RS means RM-RS.

| ID | TT implementation | RS implementation |
|---|---|---|
| e_diagnosis | RCAEval E-Diagnosis via [metric runner](adapters/tools/run_rcaeval_metric_mrcbench.py) | Same runner |
| rcd | RCAEval metric runner, 64 point cap | Same runner, 120 point cap |
| circa | RCAEval metric runner | [CIRCA adaptation](adapters/tools/run_rmrs_circa_repair.py) with the core metric profile, constant and linearly dependent columns removed |
| baro | [Service metric adapter](adapters/multirca_bench/scripts/run_tt_baro_eadro_fold4.py), baro_predict ranks maximum metric scores | [BARO robust scorer](adapters/tools/run_baro_mrcbench.py) |
| dycause | [Statistical adapter](adapters/tools/run_mrcbench_adapter_baselines.py), Granger scores plus anomaly scores | [DyCause runner](adapters/tools/run_rmrs_dycause_repair.py) and run_dycause_mrcbench.py |
| microrank | RCAEval via [trace runner](adapters/tools/run_rcaeval_trace_mrcbench.py) | Same adapter family, final trace rerun |
| tracerca | RCAEval trace runner | Same adapter family, final trace rerun |
| causelens | prepare_causelens_mrcbench.py, [compatibility launcher](adapters/tools/run_causelens_compat.py), evaluate_causelens_mrcbench.py | prepare_causelens_rmrs.py, same launcher and evaluator |
| eadro | [Patched upstream network](adapters/multirca_bench/baselines/eadro/), prepare_rmtt.py, runner.py | prepare_rmrs.py and runner.py |
| diagfusion | Statistical adapter above, fold-specific service prototypes | [Single-label network adapter](adapters/tools/run_rmrs_diagfusion.py) after prepare_rmrs_diagfusion_events.py |
| nezha | Statistical adapter above, pattern-inspired alarm scoring with graph proximity | [Nezha integration](adapters/tools/run_rmrs_nezha_repair.py), event timestamps, span matching and event-level DAG handling |
| lagrca | prepare_eadro_cv_mrcbench.py for fold chunks and [LagRCA runner](adapters/tools/run_lagrca_mrcbench.py) | prepare_lagrca_rmrs.py and the same runner |

The three TT statistical adapters are simplified implementations. Their results apply to these adapters. The TT BARO script also contains a historical random forest path. That path is excluded from the current Eadro evaluation. The shared [entity mapper](adapters/rootmosaic_eval/entities.py) and [common utilities](adapters/tools/mrcbench_common.py) document the normalization steps.

## Inputs for rerunning individual methods

[Recorded configurations](config/) include per-fold settings from the run summaries, actual Eadro fitting IDs and checkpoint hashes, RS DiagFusion training records and the RS CIRCA, Nezha and DyCause protocols. Some saved summaries record only the cutoffs and scoring rule, especially for CauseLens. [CLI defaults](config/adapter_cli_defaults.json) describe the source snapshot. A default alone does not establish a historical command-line override. No complete lockfile for every original environment was available.

## Sources and patches

[Source registry](config/sources.json) lists eight upstream repositories, reference revisions and SHA-256 hashes of changed Python files after LF normalization. Five methods use RCAEval. For those methods, the links identify the implementation evaluated here. [Snapshot hashes](config/upstream_files.csv) document the local source inventory. Source links refer to external repositories under their respective terms.

For CauseLens, LagRCA and DiagFusion the original checkout metadata was unavailable. Their linked revisions were selected by comparing the local Python sources against public repositories. They provide a reference for reconstruction. The original training commits remain unconfirmed. The other revisions come from local checkout metadata.

Use the [source registry](config/sources.json) to check out the recorded revision in a clean external directory. The [patches](patches/) cover changes to RCAEval, Nezha, DyCause, LagRCA and CauseLens. For example, from the evaluation directory on a POSIX shell, after creating the workspace described below, use

```sh
src=../rm-work/workspace/trainticket/datasets/k8s-v3.1-main/baselines_src/RCAEval
git -c core.autocrlf=false clone https://github.com/phamquiluan/RCAEval "$src"
git -C "$src" -c core.autocrlf=false checkout --detach 5e96b700445bfb5c599e505ecf37d53bf847bbeb
git -C "$src" -c core.autocrlf=false apply --check "$PWD/patches/RCAEval.patch"
git -C "$src" -c core.autocrlf=false apply --whitespace=nowarn "$PWD/patches/RCAEval.patch"
python verify_sources.py RCAEval "$src"
```

The [checker](verify_sources.py) compares each recorded Python file after LF normalization and lists any missing or changed files. It ignores other files. Use the source key and checkout root, for example `python verify_sources.py DiagFusion /path/to/DiagFusion/DiagFusion-master`. The original CauseLens inventory uses the name CauseLens_RCA. The staged CLI and checker use CauseLens. For Eadro verify the external checkout before staging.

Use the corresponding name and revision for the other patches. Eadro uses a separate model-file transformation during staging. No source patch is required for BARO or DiagFusion.

## Workspace

For a new adapter workspace run the following from the repository root. Use an empty destination path that does not yet exist. Omit the last argument if you do not need Eadro.

```sh
python stage_adapters.py ../rm-work --eadro-original /path/to/Eadro/codes/model.py
```

The staging tool works offline. It exports the original fold IDs into the per-fold formats expected by the adapters. For Eadro it checks the upstream hash, applies the documented [runtime fixes](adapters/multirca_bench/baselines/eadro/SOURCE.json) and verifies the resulting model hash. Use `workspace/trainticket/datasets/k8s-v3.1-main` as the dataset base inside the new workspace.

* Place TT runs under `RM-TT/{single-root,double-root,triple-root}/<scenario>/<replicate>/<sample_id>` relative to that base. Eadro additionally needs the 25 normal inputs under `RM-TT/baselines` as listed in index.jsonl. If those controls are unavailable, use the frozen rankings for scoring.
* Place the RS data under `RM-RS/RecShop_M1_v1.0_345_20261001/traditional`. Preserve the original raw and eval files. The 345-run snapshot uses different folds from earlier RS exports.
* Place external code in `baselines_src` under the dataset base using the keys in sources.json. DiagFusion expects the nested DiagFusion/DiagFusion-master folder. Keep separate upstream environments when needed. Use each repository's own requirements. Typical adapter dependencies include NumPy, pandas, SciPy, statsmodels, scikit-learn, psutil, NetworkX and causal-learn. The neural models additionally use PyTorch and model-specific dependencies.
* Eadro training records specify PyTorch 2.2.0+cpu and DGL 0.9.1. Feature extraction uses Drain3 and a separate Hawkes worker with tick 0.7.0.1. RS DiagFusion additionally requires FastText and Drain3. These original combinations may require separate operating-system and Python environments.

## Native execution

Run commands from the evaluation repository. Print a plan before using the native action. Each native invocation runs one step with the current Python interpreter in the staged workspace. For example, after supplying the RM-TT dataset and patched RCAEval checkout, run

```sh
python baselines/rcd/run.py --dataset RM-TT --action plan --fold 0
python baselines/rcd/run.py --dataset RM-TT --action native --workspace ../rm-work --fold 0 --step score
```

Follow the step order in the [individual guides](baselines/). For Eadro supply the worker via `--hawkes-python` and its dependencies via `--hawkes-deps` at preparation. For CauseLens the launcher expects `--legacy-site` and user-supplied `--upstream-args` as its last option, with graph and output paths matching the plan. Specify the actual result file with `--rca-json` at scoring. Historical command overrides are incomplete.

The native runners retain their original output formats under the staged workspace, including method-specific subdirectories of `outputs/` or `reruns/`. They do not replace the archived predictions. To evaluate new outputs, use a separate copy, normalize entity IDs, and supply one row per test sample in the same four-column format as the [prediction files](data/RM-TT/predictions/). Preserve empty rankings. Run `python reproduce.py --out check` in that copy. The bundled regression tests target the frozen results.

The offline tests exercise the archived rankings and validate command construction. They do not certify a fresh training run in every historical environment.
