# Model comparison (k = 10)

Protocol: milestone_02.md (pre-registered). Code version: cf626a0.
Metrics and bootstrap intervals are read from the committed results files; the same-owner breakdown is computed from gold and the stored recommendations.

| Model | Recall@10 | NDCG@10 | HitRate@10 | Catalogue coverage | Mean popularity rank | Actors with recommendations | vs most-popular (all training) | vs most-popular (last 7 training days) |
|---|---|---|---|---|---|---|---|---|
| most-popular (all training) | 0.0081 | 0.0035 | 0.0093 | 0.0001 | 5.51 | 25,270 |  |  |
| most-popular (last 7 training days) | 0.0091 | 0.0048 | 0.0107 | 0.0001 | 52.68 | 25,270 |  |  |
| knn | 0.0447 | 0.0337 | 0.0525 | 0.1421 | 65094.43 | 14,718 | +0.0367 [+0.0342, +0.0395] yes | +0.0356 [+0.0329, +0.0383] yes |
| knn-fill | 0.0477 | 0.0348 | 0.0558 | 0.1421 | 27891.03 | 25,270 | +0.0396 [+0.0372, +0.0424] yes | +0.0386 [+0.0359, +0.0413] yes |
| als | 0.0173 | 0.0108 | 0.0203 | 0.0114 | 1902.67 | 25,270 | +0.0093 [+0.0076, +0.0109] yes | +0.0082 [+0.0065, +0.0100] yes |

Bootstrap cells: mean per-actor Recall difference, model minus baseline, [95% interval], and whether the interval lies above 0.

Same-owner breakdown (an owner, in practice an organisation, already in the actor's training history):

| Model | Recommendations | Same-owner share of recommendations | Hits | Same-owner share of hits | Recall@10, all hits | Recall@10, other-owner hits only |
|---|---|---|---|---|---|---|
| most-popular (all training) | 252,700 | 0.0003 | 237 | 0.0000 | 0.0081 | 0.0081 |
| most-popular (last 7 training days) | 252,700 | 0.0007 | 272 | 0.0037 | 0.0091 | 0.0091 |
| knn | 108,263 | 0.1362 | 1,440 | 0.8826 | 0.0447 | 0.0059 |
| knn-fill | 252,700 | 0.0584 | 1,523 | 0.8345 | 0.0477 | 0.0089 |
| als | 252,700 | 0.0098 | 525 | 0.5810 | 0.0173 | 0.0074 |

- reachability ceiling (mean per actor): 0.4790; random floor (expected Recall@10): 2.309e-05
- the two baselines, all training minus last 7 training days: -0.0011 [-0.0023, +0.0002]; an interval containing 0 means they are not distinguishable
- knn-fill: 0.5716 of its slots are filled from most-popular
- caveats: GH Archive holds about 2% of PR activity, so targets are a sample; 135 of 552 training hours masked as unstable; the test week runs at about 2.3x the Sep 22-28 capture rate.
- settings were declared before any score and not tuned; each model scored the test week once; no model-versus-model test was pre-registered, so differences between models are descriptive.
