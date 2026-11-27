"""Evaluate saved BotRGCN checkpoints on the TwiBot-22 test split: macro/bot P, R, F1, ROC-AUC, PR-AUC
and one PR curve per seed. Uses the local tensors that train.py downloaded (processed_data/).

    python evaluate.py /mnt/d/bigdata                                  # every botrgcn_best_*.pt
    python evaluate.py /mnt/d/bigdata 'phase6_4branch_botrgcn_best_*.pt'  # another checkpoint set
    PT_DIR=./processed_data python evaluate.py /mnt/d/bigdata
"""
import glob
import os
import re
import sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import torch
from sklearn.metrics import (accuracy_score, average_precision_score, f1_score, precision_recall_curve,
                             precision_score, recall_score, roc_auc_score, roc_curve)

from model import BotRGCN

PT_DIR = os.environ.get('PT_DIR', './processed_data')
device = 'cuda:0' if torch.cuda.is_available() else 'cpu'


def load(name):
    return torch.load(f'{PT_DIR}/{name}', map_location=device)


def main():
    ckpt_dir = sys.argv[1] if len(sys.argv) > 1 else '.'
    pattern = sys.argv[2] if len(sys.argv) > 2 else 'botrgcn_best_*.pt'
    ckpts = sorted(glob.glob(os.path.join(ckpt_dir, pattern)))
    if not ckpts:
        sys.exit(f'no {pattern} in {ckpt_dir}')

    x = [load(n) for n in ['des_tensor.pt', 'tweets_tensor.pt', 'num_properties_tensor.pt',
                           'cat_properties_tensor.pt', 'edge_index.pt', 'edge_type.pt']]
    test_idx = load('test_idx.pt')
    y = load('label.pt')[test_idx].cpu().numpy()

    rows = []
    fig_pr, ax_pr = plt.subplots(figsize=(6, 5))
    fig_roc, ax_roc = plt.subplots(figsize=(6, 5))
    for path in ckpts:
        seed = re.search(r'_(\d+)\.pt$', path).group(1)
        state = torch.load(path, map_location=device)
        dim = state['rgcn.root'].shape[0]  # checkpoints differ in embedding size (8, 64, ...)
        model = BotRGCN(cat_prop_size=3, embedding_dimension=dim).to(device)
        model.load_state_dict(state)
        model.eval()
        with torch.no_grad():
            logits, _ = model(x[0], x[1], x[2].float(), x[3].float(), x[4].long(), x[5].long())
        prob = torch.softmax(logits[test_idx], dim=1)[:, 1].cpu().numpy()
        pred = (prob >= 0.5).astype(int)

        rows.append({
            'seed': seed,
            'accuracy': accuracy_score(y, pred),
            'macro_precision': precision_score(y, pred, average='macro', zero_division=0),
            'macro_recall': recall_score(y, pred, average='macro', zero_division=0),
            'macro_f1': f1_score(y, pred, average='macro', zero_division=0),
            'bot_precision': precision_score(y, pred, zero_division=0),
            'bot_recall': recall_score(y, pred, zero_division=0),
            'bot_f1': f1_score(y, pred, zero_division=0),
            'roc_auc': roc_auc_score(y, prob),
            'pr_auc': average_precision_score(y, prob),
        })
        p, r, _ = precision_recall_curve(y, prob)
        ax_pr.plot(r, p, label=f'seed {seed} (AP={rows[-1]["pr_auc"]:.3f})')
        fpr, tpr, _ = roc_curve(y, prob)
        ax_roc.plot(fpr, tpr, label=f'seed {seed} (AUC={rows[-1]["roc_auc"]:.3f})')
        print(f'seed {seed} done (embedding_dimension={dim})')

    df = pd.DataFrame(rows).set_index('seed')
    summary = pd.DataFrame({'mean': df.mean(), 'std': df.std()})
    pd.set_option('display.float_format', '{:.4f}'.format)
    print('\nPer seed:\n', df.to_string())
    print('\nMean ± std over seeds:\n', summary.to_string())
    tag = pattern.split('botrgcn')[0] or ''
    df.to_csv(f'{tag}eval_per_seed.csv')
    summary.to_csv(f'{tag}eval_summary.csv')

    ax_pr.axhline(y.mean(), ls='--', c='gray', label=f'random (bot rate {y.mean():.3f})')
    ax_pr.set(xlabel='Recall (bot)', ylabel='Precision (bot)',
              title='BotRGCN precision-recall curve, TwiBot-22 test split')
    ax_pr.legend()
    fig_pr.tight_layout()
    fig_pr.savefig(f'{tag}pr_curve.png', dpi=200)

    ax_roc.plot([0, 1], [0, 1], ls='--', c='gray', label='random (AUC=0.5)')
    ax_roc.set(xlabel='False positive rate', ylabel='True positive rate',
               title='BotRGCN ROC curve, TwiBot-22 test split')
    ax_roc.legend()
    fig_roc.tight_layout()
    fig_roc.savefig(f'{tag}roc_curve.png', dpi=200)
    print(f'\nwrote {tag}eval_per_seed.csv, {tag}eval_summary.csv, {tag}pr_curve.png, {tag}roc_curve.png')


if __name__ == '__main__':
    main()
