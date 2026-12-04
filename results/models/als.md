# als (k = 10)

Protocol: milestone_02.md (pre-registered). Code version: 8c061e2.
Recommendations: s3://ghpulse/models/als/recs/*.parquet; 25,270 evaluable actors, 25,270 with at least one recommendation.

| Model | Recall@10 | NDCG@10 | HitRate@10 | Catalogue coverage | Mean popularity rank of recommended |
|---|---|---|---|---|---|
| als | 0.0173 | 0.0108 | 0.0203 | 0.0114 | 1902.67 |

Paired bootstrap of per-actor Recall@10, model minus baseline (1,000 resamples, seed 0, 95% percentile interval):

| Baseline | Mean difference | 95% interval | Beats it (interval above 0) |
|---|---|---|---|
| most-popular (all training) | +0.0093 | [+0.0076, +0.0109] | yes |
| most-popular (last 7 training days) | +0.0082 | [+0.0065, +0.0100] | yes |
