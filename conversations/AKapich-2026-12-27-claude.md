# 2026-12-27 — ML module: heavy-client evaluation on prod's logs

Conversation with Claude, except that local paths are replaced with `<repo>` and `<data-dir>`; replies are condensed. Context-compaction commands are left out.

---

**User:** current task: a follow up to the ml model detecting heavy clients on real data.
Priority: architecture; model quality and tuning are secondary objectives
Numbers solely from data or files.

**Assistant:** Prepared `heavy_clients_poc.py` for real logs: monitored IPs and chosen days can be left out, the client split is drawn per seed, and feature importance and sessions per day go to MLflow. Started the evaluation locally on a copy of prod's clean log, 14 training and 5 validation days.

---

**User:** Is certainly everything logged to MLflow correctly? If not, it gotta be fixed. Validating the models in the holiday period also seems unreasonable, use some alternative split, possibly shorter, for comparison

**Assistant:** Model parameters were missing in MLflow; added them to the job and to the finished runs. Added a run validated on 17–22 December. The time split fails 5/5 in every variant. The client split passes 5/5, but one /24 network, most likely one crawler, is on both sides of it. Proposed splitting by network.

---

**User:** end goal is to propose a model that works on the data and finds the heavy clients. is there any alternative to be suggested as replacement for the 'ground-truth' labels used currently? or possibly better rule-based method?

**Assistant:** There is no external ground truth, so our own label rule stays the practical choice; possible alternatives are a manual review of sample sessions or published IP ranges of clouds and crawlers, and no single-feature rule ranked sessions better than the mean gap between requests.

- **Heavy session:** at least 10 requests in at least 3 different 5-minute windows of its first hour. A short package install does not count.
- **Task of the models:** see only the start of a session (at least 3 requests and 5 minutes) and predict whether it will be heavy.
- **Baseline to beat:** the best single-feature rule on the same early data, here the mean gap between requests.

A model is only useful for early detection.

---

**User:** make sure the split does not divide the sessions, assert it's feasible with the data without significant volume loss

**Assistant:** Feasible: all 256 addresses of the crawler are in one /24, and every seed keeps at least 504 heavy sessions in validation. After the change, mean PR-AUC of 5 seeds:

| Split | Rule | Logistic regression | Gradient boosting | Beats the rule |
|---|---|---|---|---|
| time | 0.257 | 0.261 | 0.261 | 0/5 |
| /24 networks | 0.368 | 0.345 | 0.412 | 2/5 |

The controls behave as expected: shuffled labels always fail, the planted feature always passes.

---

**User:** Prepare a summary: which features matter and what the load is

**Assistant:**

- **Load:** heavy sessions are 0.14% of all sessions, but 37% of the requests and 34% of the data.
- **Features:** mean gap between requests, number of requests, share of time windows with traffic.
- **Conclusions:** the label rule is enough to find heavy clients after the fact; rate limits should count per network.

