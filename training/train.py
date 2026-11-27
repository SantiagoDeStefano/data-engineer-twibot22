"""BotRGCN training (original train.py) on gold/pt/ tensors, tracked and registered in MLflow."""
import json
import os
import random
import sys

import boto3
import mlflow
import mlflow.pytorch
import numpy as np
import torch
from botocore.config import Config
from sklearn.metrics import auc, f1_score, precision_score, recall_score, roc_curve
from torch import nn

from model import BotRGCN

MINIO_ENDPOINT = os.environ.get('MINIO_ENDPOINT', 'http://localhost:9000')
MINIO_ACCESS_KEY = os.environ.get('MINIO_ACCESS_KEY', 'admin')
MINIO_SECRET_KEY = os.environ.get('MINIO_SECRET_KEY', 'admin123')
PT_BUCKET, PT_PREFIX = 'gold', 'pt'
MLFLOW_TRACKING_URI = os.environ.get('MLFLOW_TRACKING_URI', 'http://localhost:5000')
EXPERIMENT = 'botrgcn'
REGISTERED_MODEL = 'botrgcn'
ROOT = './processed_data'

TENSORS = [
    'label.pt', 'des_tensor.pt', 'tweets_tensor.pt', 'num_properties_tensor.pt',
    'cat_properties_tensor.pt', 'edge_index.pt', 'edge_type.pt',
    'train_idx.pt', 'val_idx.pt', 'test_idx.pt',
]

EPOCHS = 800
embedding_size, lr, weight_decay = 64, 1e-2, 5e-2
device = 'cuda:0'


def s3_client():
    return boto3.client(
        's3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version='s3v4'),
        region_name='us-east-1',
    )


def download_tensors(s3):
    """Sync gold/pt/ into ROOT, re-downloading any file whose ETag changed; returns name -> ETag.
    OFFLINE=1 skips MinIO and uses the local copies (demo / no network)."""
    os.makedirs(ROOT, exist_ok=True)
    etag_file = f'{ROOT}/.etags.json'
    local_etags = json.load(open(etag_file)) if os.path.exists(etag_file) else {}
    if os.environ.get('OFFLINE') == '1':
        missing = [n for n in TENSORS if not os.path.exists(f'{ROOT}/{n}')]
        if missing:
            raise FileNotFoundError(f'OFFLINE=1 but missing in {ROOT}: {missing}')
        print(f'OFFLINE: using local tensors in {ROOT}')
        return {n: local_etags.get(n, 'local') for n in TENSORS}
    etags = {}
    for name in TENSORS:
        key = f'{PT_PREFIX}/{name}'
        etag = s3.head_object(Bucket=PT_BUCKET, Key=key)['ETag'].strip('"')
        local = f'{ROOT}/{name}'
        if os.path.exists(local) and local_etags.get(name) == etag:
            print(f'up to date {local}')
        else:
            print(f'downloading s3://{PT_BUCKET}/{key}')
            s3.download_file(PT_BUCKET, key, local)
        etags[name] = local_etags[name] = etag
        with open(etag_file, 'w') as f:
            json.dump(local_etags, f)
    return etags


def set_seed(seed=42):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    torch.cuda.manual_seed_all(seed)
    torch.backends.cudnn.deterministic = True
    torch.backends.cudnn.benchmark = False


def accuracy(output, labels):
    preds = output.max(1)[1].type_as(labels)
    correct = preds.eq(labels).double()
    correct = correct.sum()
    return correct / len(labels)


def init_weights(m):
    if type(m) == nn.Linear:
        nn.init.kaiming_uniform_(m.weight)


def load(name):
    return torch.load(f'{ROOT}/{name}')


def main():
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 42
    set_seed(seed)

    s3 = s3_client()
    etags = download_tensors(s3)

    labels = load('label.pt').to(device)
    des_tensor = load('des_tensor.pt').to(device)
    tweets_tensor = load('tweets_tensor.pt').to(device)
    num_prop = load('num_properties_tensor.pt').to(device)
    category_prop = load('cat_properties_tensor.pt').to(device)
    edge_index = load('edge_index.pt').to(device)
    edge_type = load('edge_type.pt').to(device)
    train_idx, val_idx, test_idx = load('train_idx.pt'), load('val_idx.pt'), load('test_idx.pt')

    model = BotRGCN(cat_prop_size=3, embedding_dimension=embedding_size).to(device)
    loss = nn.CrossEntropyLoss()
    optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)

    def train(epoch):
        model.train()
        output, _ = model(des_tensor, tweets_tensor, num_prop, category_prop, edge_index, edge_type)
        loss_train = loss(output[train_idx], labels[train_idx])
        acc_train = accuracy(output[train_idx], labels[train_idx])
        acc_val = accuracy(output[val_idx], labels[val_idx])
        optimizer.zero_grad()
        loss_train.backward()
        optimizer.step()
        print('Epoch: {:04d}'.format(epoch + 1),
              'loss_train: {:.4f}'.format(loss_train.item()),
              'acc_train: {:.4f}'.format(acc_train.item()),
              'acc_val: {:.4f}'.format(acc_val.item()))
        return acc_train, acc_val, loss_train

    def test():
        model.eval()
        output, _ = model(des_tensor, tweets_tensor, num_prop, category_prop, edge_index, edge_type)
        loss_test = loss(output[test_idx], labels[test_idx])
        acc_test = accuracy(output[test_idx], labels[test_idx])
        output = output.max(1)[1].to('cpu').detach().numpy()
        label = labels.to('cpu').detach().numpy()
        f1 = f1_score(label[test_idx], output[test_idx])
        precision = precision_score(label[test_idx], output[test_idx])
        recall = recall_score(label[test_idx], output[test_idx])
        fpr, tpr, thresholds = roc_curve(label[test_idx], output[test_idx], pos_label=1)
        Auc = auc(fpr, tpr)
        metrics = {
            'test_loss': loss_test.item(), 'test_accuracy': acc_test.item(),
            'precision': precision, 'recall': recall, 'f1_score': f1, 'auc': Auc,
        }
        print('Test set results:',
              'test_loss= {:.4f}'.format(loss_test.item()),
              'test_accuracy= {:.4f}'.format(acc_test.item()),
              'precision= {:.4f}'.format(precision),
              'recall= {:.4f}'.format(recall),
              'f1_score= {:.4f}'.format(f1),
              'auc= {:.4f}'.format(Auc))
        return metrics

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=f'seed-{seed}'):
        mlflow.log_params({
            'seed': seed, 'epochs': EPOCHS, 'embedding_size': embedding_size,
            'lr': lr, 'weight_decay': weight_decay, 'dropout': model.dropout,
        })
        mlflow.set_tags({f'data.{name}': etag for name, etag in etags.items()})

        model.apply(init_weights)
        best_val_acc = -1.0
        best_model_path = f'{ROOT}/botrgcn_best_{seed}.pt'

        for epoch in range(EPOCHS):
            acc_train, acc_val, loss_train = train(epoch)
            mlflow.log_metrics({
                'loss_train': loss_train.item(), 'acc_train': acc_train.item(), 'acc_val': acc_val.item(),
            }, step=epoch + 1)
            current_val = acc_val.item()
            if current_val > best_val_acc:
                best_val_acc = current_val
                torch.save(model.state_dict(), best_model_path)
                print('Saved best model at epoch {:04d} with acc_val: {:.4f}'.format(epoch + 1, best_val_acc))

        print('Best validation accuracy: {:.4f}'.format(best_val_acc))
        print('Best model saved to: {}'.format(best_model_path))

        model.load_state_dict(torch.load(best_model_path))
        mlflow.log_metric('best_val_accuracy', best_val_acc)
        mlflow.log_metrics(test())

        mlflow.pytorch.log_model(
            model.to('cpu'),
            artifact_path='model',
            registered_model_name=REGISTERED_MODEL,
            code_paths=[os.path.join(os.path.dirname(os.path.abspath(__file__)), 'model.py')],
        )
        print(f'registered model {REGISTERED_MODEL!r} in MLflow ({MLFLOW_TRACKING_URI})')

if __name__ == '__main__':
    main()
