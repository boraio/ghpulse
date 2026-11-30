# Most-popular baseline (k = 10)

Protocol: milestone_01_step7.md (pre-registered 2026-11-30). Code version: 00e7d4f.
Data: s3://ghpulse/gold; 424,020 training pairs over 207,490 repos; 36,516 test targets from 25,270 evaluable actors.

| Baseline | Recall@10 | NDCG@10 | HitRate@10 | Catalogue coverage | Mean popularity rank of recommended |
|---|---|---|---|---|---|
| most-popular (all training) | 0.0081 | 0.0035 | 0.0093 | 0.0001 | 5.51 |
| most-popular (last 7 training days) | 0.0091 | 0.0048 | 0.0107 | 0.0001 | 52.68 |

- reachability ceiling (mean per actor): 0.4790
- random floor (expected Recall@10, mean per actor): 2.309e-05
- caveats: 135 of 552 training hours masked as unstable; GH Archive holds about 2% of PR activity, so targets are a sample; the test week runs at about 2.3x the Sep 22-28 capture rate.
