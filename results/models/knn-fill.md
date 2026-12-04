# knn-fill (k = 10)

Protocol: milestone_02.md (pre-registered). Code version: 4e990bb.
Recommendations: s3://ghpulse/models/knn-fill/recs/data.parquet; 25,270 evaluable actors, 25,270 with at least one recommendation.

| Model | Recall@10 | NDCG@10 | HitRate@10 | Catalogue coverage | Mean popularity rank of recommended |
|---|---|---|---|---|---|
| knn-fill | 0.0477 | 0.0348 | 0.0558 | 0.1421 | 27891.03 |

Paired bootstrap of per-actor Recall@10, model minus baseline (1,000 resamples, seed 0, 95% percentile interval):

| Baseline | Mean difference | 95% interval | Beats it (interval above 0) |
|---|---|---|---|
| most-popular (all training) | +0.0396 | [+0.0372, +0.0424] | yes |
| most-popular (last 7 training days) | +0.0386 | [+0.0359, +0.0413] | yes |
