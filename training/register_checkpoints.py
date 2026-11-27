"""Import already-trained BotRGCN checkpoints into MLflow (artifacts land in MinIO via the MLflow server).

One MLflow run per checkpoint, with the training hyperparameters, test-split metrics and the model
registered as 'botrgcn'. Nothing is retrained. The best checkpoint (by test macro F1) is registered last,
so it becomes the latest version that predict.py loads, and it also gets the alias 'champion'.

Needs MLflow on :5000 (scripts/demo/0_forward.sh) and the local tensors in processed_data/.
    python register_checkpoints.py /mnt/d/bigdata                       # botrgcn_best_*.pt
    python register_checkpoints.py /mnt/d/bigdata 'botrgcn_best_4*.pt'
"""
import glob
import os
import re
import sys

import mlflow
import mlflow.pytorch
import torch
from mlflow.tracking import MlflowClient
from sklearn.metrics import (accuracy_score, average_precision_score, f1_score, precision_score,
                             recall_score, roc_auc_score)

from model import BotRGCN
from train import EPOCHS, EXPERIMENT, MLFLOW_TRACKING_URI, REGISTERED_MODEL, lr, weight_decay

PT_DIR = os.environ.get('PT_DIR', './processed_data')
device = 'cuda:0' if torch.cuda.is_available() else 'cpu'


def load(name):
    return torch.load(f'{PT_DIR}/{name}', map_location=device)


def evaluate(model, x, test_idx, y):
    with torch.no_grad():
        logits, _ = model(*x)
    prob = torch.softmax(logits[test_idx], dim=1)[:, 1].cpu().numpy()
    pred = (prob >= 0.5).astype(int)
    return {
        'test_accuracy': accuracy_score(y, pred),
        'macro_precision': precision_score(y, pred, average='macro', zero_division=0),
        'macro_recall': recall_score(y, pred, average='macro', zero_division=0),
        'macro_f1': f1_score(y, pred, average='macro', zero_division=0),
        'precision': precision_score(y, pred, zero_division=0),
        'recall': recall_score(y, pred, zero_division=0),
        'f1_score': f1_score(y, pred, zero_division=0),
        'roc_auc': roc_auc_score(y, prob),
        'pr_auc': average_precision_score(y, prob),
    }


def main():
    ckpt_dir = sys.argv[1] if len(sys.argv) > 1 else '.'
    pattern = sys.argv[2] if len(sys.argv) > 2 else 'botrgcn_best_*.pt'
    ckpts = sorted(glob.glob(os.path.join(ckpt_dir, pattern)))
    if not ckpts:
        sys.exit(f'no {pattern} in {ckpt_dir}')

    d, t, n, c, ei, et = (load(f) for f in ['des_tensor.pt', 'tweets_tensor.pt', 'num_properties_tensor.pt',
                                            'cat_properties_tensor.pt', 'edge_index.pt', 'edge_type.pt'])
    x = (d, t, n.float(), c.float(), ei.long(), et.long())
    test_idx = load('test_idx.pt')
    y = load('label.pt')[test_idx].cpu().numpy()

    # Score everything first, so the best one can be registered last (= latest version).
    scored = []
    for path in ckpts:
        state = torch.load(path, map_location=device)
        dim = state['rgcn.root'].shape[0]
        model = BotRGCN(cat_prop_size=3, embedding_dimension=dim).to(device)
        model.load_state_dict(state)
        model.eval()
        metrics = evaluate(model, x, test_idx, y)
        seed = re.search(r'_(\d+)\.pt$', path).group(1)
        scored.append((metrics['macro_f1'], seed, path, dim, model, metrics))
        print(f'seed {seed}: macro_f1={metrics["macro_f1"]:.4f} roc_auc={metrics["roc_auc"]:.4f}')
    scored.sort(key=lambda s: s[0])

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT)
    client = MlflowClient()
    model_py = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'model.py')
    version = None
    for _, seed, path, dim, model, metrics in scored:
        with mlflow.start_run(run_name=f'seed-{seed}') as run:
            mlflow.set_tag('source', f'imported checkpoint {os.path.basename(path)} (trained earlier, not retrained)')
            mlflow.log_params({'seed': seed, 'epochs': EPOCHS, 'embedding_size': dim, 'lr': lr,
                               'weight_decay': weight_decay, 'dropout': model.dropout,
                               'selection': 'best validation accuracy'})
            mlflow.log_metrics(metrics)
            mlflow.log_artifact(path, artifact_path='checkpoint')
            mlflow.pytorch.log_model(model.to('cpu'), artifact_path='model',
                                     registered_model_name=REGISTERED_MODEL, code_paths=[model_py])
        version = client.search_model_versions(
            f"name='{REGISTERED_MODEL}' and run_id='{run.info.run_id}'")[0].version
        print(f'seed {seed} -> {REGISTERED_MODEL} v{version}')
    client.set_registered_model_alias(REGISTERED_MODEL, 'champion', version)
    print(f'\nbest = seed {scored[-1][1]} (macro F1 {scored[-1][0]:.4f}) = {REGISTERED_MODEL} v{version} '
          f'(latest, alias "champion"). predict.py uses it by default.')


if __name__ == '__main__':
    main()
