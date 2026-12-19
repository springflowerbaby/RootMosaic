# Evaluation protocol

## Units, folds and model selection

Each dataset is split independently into four folds by scenario. Five repetitions of one scenario stay together. The RM-TT test counts are 65, 65, 60 and 60. RM-RS has 90, 85, 85 and 85. The training IDs in folds.json are the available complement. A method may use a subset. Each prediction record is indexed by dataset, method and sample ID. Fold identifiers 0 and F0 designate the same fold.

* Eadro fits a network for each fold. Single-root cases supply localization labels. Detection also uses 25 normal runs on RM-TT and pre-fault windows from training runs on RM-RS. The [RM-TT](config/RM-TT/eadro.json) and [RM-RS](config/RM-RS/eadro.json) records contain training and test IDs, graph edges and checkpoint hashes. The input manifest hashes refer to the original file locations.
* RM-RS DiagFusion uses single-root examples for localization. The [F0 record](config/RM-RS/F0/diagfusion.json) and the corresponding F1–F3 files list the training and test IDs. The [RM-TT adapter](baselines/diagfusion/README.md) fits service statistics on its training fold.

### Localization loss and scoring

* [Eadro](adapters/multirca_bench/baselines/eadro/runner.py) combines detection and single-label localization cross-entropy. Normal examples support detection. The localization loss ignores the normal label. The localizer ranks entities by descending softmax probability.
* [RM-RS DiagFusion](adapters/tools/run_rmrs_diagfusion.py) averages service and anomaly-type cross-entropy with equal weights. The saved single-root protocol ranks service softmax probabilities. The optional multilabel mode in the script is outside these results.
* [RM-TT DiagFusion](baselines/diagfusion/) learns service statistics from root membership, including multi-root training cases. Its score combines anomaly evidence with a service prior.

## Entity and ranking evaluation

The [scorer](adapters/rootmosaic_eval/metrics.py) compares the ranked IDs in each prediction file with the distinct root entities in the corresponding case record. It keeps the first occurrence of each ID. A service and its database have separate IDs. A match requires the labeled entity itself.

[Prediction coverage](results/candidate_coverage.csv) describes observed rankings for each method on each dataset. Candidate generation depends on the method and the available telemetry. Empty rankings remain in the denominator and receive zero credit. The archive includes 83 empty rankings on RM-TT and 355 on RM-RS. Of these, 64 RM-TT records carry an explicit error status. The error and empty counts overlap.

Hit@K records whether at least one true root occurs in the first K positions. R denotes the number of distinct labeled roots. Recall@R measures the fraction recovered, FullHit@R checks exact set equality and NDCG@R uses binary relevance. The evaluator supplies R as the ranking cutoff. These metrics assess localization at a known root count.

Table 4 averages runs within each fold, then reports the mean and sample standard deviation across folds. Tables 5–7 average runs for each method within a fold, weight methods equally, and then weight nonempty folds equally. A scenario can belong to groups along different dimensions. Fold standard deviation measures variation across folds and requires at least two contributing folds.

The RM-TT interaction_pattern rows in Table 6 identify injection templates. Table 7 groups RM-RS runs by fault category, operation window and request path. [Interaction and role annotations](annotations/README.md) provide a separate scenario-level description.

## Paired analysis and Figure 5

For each target, join the two sample IDs in the pair manifest to their saved predictions. Each prediction uses its own test fold. A pair can span two folds, in which case trained methods can use different models. The split holds out each run for its own prediction. The other run may be in that model’s training partition.

Matching uses the target entity, fault type, injection mechanism and replicate ID. RM-TT also checks workload and injection settings. On RM-RS, 370 pairs have a unique four-key match and 20 use parameter equality to resolve multiple candidates. A single-fault run can appear in several pairs, so comparisons sharing a run are dependent.

For nXY, X and Y encode top-three detection of the same target in the isolated and combined runs, respectively. MaskingRate@3 = n10 / (n10 + n11). EnhancementRate@3 = n01 / (n00 + n01). A zero denominator yields an undefined rate. These conditional rates describe changes in localization. The scenario annotations describe interaction mechanisms.

### Inspect a paired prediction

From the evaluation root, run

```sh
python inspect_pair.py --dataset RM-TT --method eadro --pair-id rmtt-001c0441f2e8
```

The single-fault sample was held out in F1 and the composed sample in F3. The dashboard ranked fifth and eighth, respectively. Both miss the top three, so this comparison contributes to n00. The F3 localization training list contains the single-fault sample. Its own reported prediction comes from F1. The two checkpoint hashes identify the model used for each prediction.

Use any ID from [paired observations](results/paired_observations.csv). An absent target has a null rank. Training membership is reported only for Eadro and RM-RS DiagFusion, where the localization fitting IDs are recorded. This field describes localization supervision, excluding normal windows.

## Source versions

[Current results](results/) use the archived per-run rankings for all 12 methods. The [comparison](results/manuscript_comparison.csv) checks the recomputed scores against [321 submitted values](reference/manuscript.csv) at four decimal places. It records 268 matches, 50 differences and 3 values with no corresponding runs under the current grouping.

| Table | Comparison with the submitted values |
|---|---|
| 4 | The three RM-RS differences concern BARO FullHit@R SD, DiagFusion NDCG@R SD and Nezha Recall@R mean. |
| 5 | Twelve RM-TT values differ. The earlier aggregation used [random-forest rankings](reference/historical/earlier_tt_ensemble.csv) in the Eadro slot. The current calculation uses the Eadro network predictions. |
| 6 | The historical RM-TT calculation used 11 methods for most groups and nine for disjoint_paths. Of the 36 comparable values, 35 differ. The current grouping has zero disjoint_paths runs, so its three values are N/A. |
| 7 | All 18 values match. |

[Historical aggregates](results/historical_aggregates.csv) use the archived method means for [Table 5](reference/historical/table5_method_means.csv) and [Table 6](reference/historical/table6_method_means.csv). Each row lists the contributing methods. The replay computes the current scores before reading the submitted values.
