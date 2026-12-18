# Evaluation protocol

## Units, folds and model selection

Each dataset is split independently into four folds by scenario. Five repetitions of one scenario stay together. The RM-TT test counts are 65, 65, 60 and 60. RM-RS has 90, 85, 85 and 85. The training IDs in folds.json are the available complement. A method may use a subset. Each prediction record is indexed by dataset, method and sample ID. Fold identifiers 0 and F0 designate the same fold.

* Eadro uses a fold-specific network with single-root localization labels and normal training inputs. The normal inputs are 25 separate normal runs on RM-TT and pre-fault windows of training cases on RM-RS. No multi-root localization labels enter this fit. See train_single, train_normal, test, graph edges and checkpoint hashes in [RM-TT](config/RM-TT/eadro.json) and [RM-RS](config/RM-RS/eadro.json). The hashes identify the historical artifacts, including the original local input manifests. Relocated files have different hashes.
* RM-RS DiagFusion uses the single-root training protocol. Its [F0 record](config/RM-RS/F0/diagfusion.json) and the corresponding F1–F3 files give the actual training and test IDs. The RM-TT prototype implementation differs. Unsupervised methods need no classifier checkpoint.

### Localization loss and scoring

* [Eadro](adapters/multirca_bench/baselines/eadro/runner.py) combines detection and single-label localization cross-entropy. Normal examples support detection. The localization loss ignores the normal label. The localizer ranks entities by descending softmax probability.
* [RM-RS DiagFusion](adapters/tools/run_rmrs_diagfusion.py) averages service and anomaly-type cross-entropy with equal weights. The saved single-root protocol ranks service softmax probabilities. The optional multilabel mode in the script is outside these results.
* [RM-TT DiagFusion](baselines/diagfusion/) learns service statistics from root membership, including multi-root training cases. Its score combines anomaly evidence with a service prior.

## Entity and ranking evaluation

Use cases.csv for targets and predictions/*.csv for rankings. The scorer keeps the first occurrence of each canonical entity. It assigns no credit for returning a related service instead of the annotated database. A missing candidate or span does not create a substitute prediction. The data files preserve empty rankings, including recorded execution errors. For example, the RM-TT MicroRank and TraceRCA files each contain 32 explicit error records. A zero score on these cases includes the effect of incomplete inputs or inference failures.

Hit@K asks whether at least one true entity is present. R is the number of distinct ground-truth entities. Recall@R measures the covered fraction. FullHit@R requires set equality within the first R positions. NDCG@R uses binary relevance. The cutoff supplies the root count to the evaluator. These scores leave the decision of how many roots to report untested.

For Table 4, average cases within each fold and report the mean and sample SD across folds. For Tables 5–7, average within each method and fold, average methods equally, then average nonempty folds equally. The group CSVs preserve the original dimensions. Groups on different dimensions may overlap. A single contributing fold has no estimable fold SD. Fold SD describes variation across folds and is not a confidence interval. Only the manuscript columns are compared in the audit.

Table 6's interaction_pattern groups are RM-TT injection templates. Table 7 uses RM-RS fault categories, operation windows and request paths from its analysis input. The evaluation snapshot and later design annotations have different roles. A scenario template does not establish an empirical mechanism.

## Paired analysis and Figure 5

The two endpoints are evaluated through their respective out-of-fold rankings. There is no extra pair-specific training step. The prediction for one single-fault run may be reused across several compositions. For trained methods, cross-fold pairs may therefore use different models. A single-fault endpoint can belong to the training set used to evaluate the composed endpoint, even though its own prediction is held out. The split does not jointly exclude both endpoints. To audit any example, look up its single_fold and multi_fold in pairs.jsonl, then join both sample IDs to their prediction files and training lists.

Pairs match on target entity, fault type, injection mechanism and replicate ID. RM-TT also screens workload profiles and fault settings. RM-RS uses exact parameters to resolve ambiguous candidates (20 of 390 pairs). The other 370 use the unique four-key match. Equal observation duration does not imply identical request sequences. A pair counts once for its target. Pairs sharing an endpoint are dependent.

For nXY, X indicates a top-three hit in isolation and Y a hit after composition. MaskingRate@3 = n10 / (n10 + n11). EnhancementRate@3 = n01 / (n00 + n01). A zero denominator is undefined. For RM-TT Eadro, 15/15 hits became misses and 78/270 misses became hits. These are counts of paired targets. The transitions alone do not establish physical masking or amplification.

### Inspect a paired prediction

From the evaluation root, run

```sh
python inspect_pair.py --dataset RM-TT --method eadro --pair-id rmtt-001c0441f2e8
```

The single-fault sample was held out in F1 and the composed sample in F3. The dashboard ranked fifth and eighth, respectively. Both miss the top three, so this comparison contributes to n00. The F3 localization training list contains the single-fault sample. Its own reported prediction comes from F1. The two checkpoint hashes identify the model used for each prediction.

Use any ID from [paired observations](results/paired_observations.csv). An absent target has a null rank. Training membership is reported only for Eadro and RM-RS DiagFusion, where the localization fitting IDs are recorded. This field describes localization supervision, excluding normal windows.

## Source versions

The reference/historical directory preserves the earlier RM-TT ensemble rankings (a random forest proxy) and per-method means used in Tables 5 and 6. These are excluded from the main ranking evaluation. The earlier Table 6 aggregation used 11 methods except for disjoint_paths, which used nine. The historical group means can be averaged again, but the disjoint_paths membership cannot be reconstructed from the current grouping. The current comparison leaves that row unavailable. The reference manuscript CSV records only the reported scalar values. No scores are copied into the regenerated tables.
