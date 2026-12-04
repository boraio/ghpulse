# knn (k = 10)

Protocol: milestone_02.md (pre-registered). Code version: 4e990bb.
Recommendations: s3://ghpulse/models/knn/recs/data.parquet; 25,270 evaluable actors, 14,718 with at least one recommendation.

| Model | Recall@10 | NDCG@10 | HitRate@10 | Catalogue coverage | Mean popularity rank of recommended |
|---|---|---|---|---|---|
| knn | 0.0447 | 0.0337 | 0.0525 | 0.1421 | 65094.43 |

Paired bootstrap of per-actor Recall@10, model minus baseline (1,000 resamples, seed 0, 95% percentile interval):

| Baseline | Mean difference | 95% interval | Beats it (interval above 0) |
|---|---|---|---|
| most-popular (all training) | +0.0367 | [+0.0342, +0.0395] | yes |
| most-popular (last 7 training days) | +0.0356 | [+0.0329, +0.0383] | yes |
