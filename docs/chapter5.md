# CHAPTER 5. EXPERIMENTS AND RESULTS

## 5.1. Setup

BotRGCN (Section 4.2) is trained on the full TwiBot-22 graph (1,000,000 users, 3,743,634 follow edges)
with the official split (700k train / 200k validation / 100k test). Hyperparameters: hidden size 64,
dropout 0.3, AdamW (lr 1e-2, weight decay 5e-2), 800 epochs, full-batch, unweighted cross-entropy, on an
NVIDIA [TODO: GPU model]. The checkpoint with the best validation accuracy is evaluated once on the test
split. We repeat this with 5 seeds (42–46) and report the mean ± std. A user is classified as a bot
if P(bot) ≥ 0.5.

## 5.2. Results

**Table 5.1: BotRGCN on the TwiBot-22 test split, mean ± std over 5 seeds**

| Accuracy | Macro F1 | Bot precision | Bot recall | Bot F1 | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|
| 0.779 ± 0.003 | 0.714 ± 0.004 | 0.662 ± 0.015 | 0.512 ± 0.021 | 0.577 ± 0.009 | 0.796 ± 0.004 | 0.660 ± 0.006 |

**Figure 5.1:** ROC curves, 5 seeds. **Figure 5.2:** Precision–recall curves, 5 seeds.

## 5.3. Analysis

- **Better than trivial baselines.** Predicting "human" for every user gives 0.706 accuracy but a bot
  F1 of 0. A random ranking gives a PR-AUC of 0.294 (the test bot rate). BotRGCN reaches a PR-AUC of
  0.660, more than twice that.
- **Consistent with the benchmark.** The TwiBot-22 paper reports BotRGCN at [TODO: verify, about 79.7%
  accuracy / 57.5% F1]. Our 77.9% accuracy and 57.7% F1 are in the same range, which suggests that the
  Spark-based preprocessing reproduces the reference setting.
- **Stable.** The standard deviation is ≤ 0.02 for every metric, so the result does not depend on the
  seed.
- **Precision is higher than recall.** At the 0.5 threshold the model misses about half of the bots. The
  training split contains 7.8% bots against 29.4% in the test split, and the loss is unweighted, which
  pushes predictions toward "human". Tuning the threshold on the validation split, or a class-weighted
  loss, would raise recall (Section 6.3).
