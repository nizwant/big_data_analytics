# Heavy clients: preliminary results (2026-12-27)

Prod logs, 7–26 December. Heavy session: at least 10 requests in at least 3 different 5-minute windows of its first hour
(our own label). The models predict it from the first minutes.

**Load:** 5.2 M requests, 2.3 TB. Heavy sessions are 0.14% of all sessions but 37% of the requests and 34% of the data.
One /24 network, most likely one crawler, made 29% of the evaluated heavy sessions.

**Models** (mean PR-AUC, 5 seeds, 14 training and 5 validation days):

| Split | Rule (mean request gap) | Logistic regression | Gradient boosting | Beats the rule |
|---|---|---|---|---|
| time | 0.257 | 0.261 | 0.261 | 0/5 |
| /24 networks | 0.368 | 0.345 | 0.412 | 2/5 |

Top features: mean gap between requests, number of requests, share of time windows with traffic.

**Tests:**

| ID | Objective | Steps | Expected | Actual | Result |
|---|---|---|---|---|---|
| ML-01 | Model vs. rule | `SPLIT=time` | A clear verdict | Model does not win, 5/5 | PASS |
| ML-02 | No memorised clients | `SPLIT=source_session` | Same verdict as ML-01 | Model wins 2/5 | FAIL |
| ML-03 | Negative control | `POC_CONTROL=shuffle` | Model fails | Fails 10/10 | PASS |
| ML-04 | Positive control | `POC_CONTROL=planted` | Model passes | Passes 10/10 | PASS |
| ML-05 | Stability | `SEEDS=1,2,3,4,5` | Same verdict for every seed | Time split yes, networks no | FAIL |
| ML-06 | Load forecast | – | Beats the baseline | Not run, out of scope | – |

**Conclusions:** the label rule is enough to find heavy clients after the fact; the models add no reliable advantage.
Rate limits should count per network, not per address.
