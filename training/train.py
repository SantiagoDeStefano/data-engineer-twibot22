"""BotRGCN training (original train.py) on the tensors in gold/pt/; best model goes to MinIO."""
import os
import random
import sys

import boto3
import numpy as np
import torch
from botocore.config import Config
from botocore.exceptions import ClientError
from sklearn.metrics import auc, f1_score, precision_score, recall_score, roc_curve
from torch import nn

from model import BotRGCN

MINIO_ENDPOINT = os.environ.get('MINIO_ENDPOINT', 'http://localhost:9000')
MINIO_ACCESS_KEY = os.environ.get('MINIO_ACCESS_KEY', 'admin')
MINIO_SECRET_KEY = os.environ.get('MINIO_SECRET_KEY', 'admin123')
PT_BUCKET, PT_PREFIX = 'gold', 'pt'
MODEL_BUCKET, MODEL_PREFIX = 'models', 'botrgcn'
ROOT = './processed_data'

TENSORS = [
    'label.pt', 'des_tensor.pt', 'tweets_tensor.pt', 'num_properties_tensor.pt',
    'cat_properties_tensor.pt', 'edge_index.pt', 'edge_type.pt',
    'train_idx.pt', 'val_idx.pt', 'test_idx.pt',
]

EPOCHS = 200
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
    os.makedirs(ROOT, exist_ok=True)
    for name in TENSORS:
        local = f'{ROOT}/{name}'
        if os.path.exists(local):
            print(f'have {local}')
            continue
        print(f'downloading s3://{PT_BUCKET}/{PT_PREFIX}/{name}')
        s3.download_file(PT_BUCKET, f'{PT_PREFIX}/{name}', local)


def upload_model(s3, local, seed):
    try:
        s3.head_bucket(Bucket=MODEL_BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=MODEL_BUCKET)
    key = f'{MODEL_PREFIX}/botrgcn_best_{seed}.pt'
    s3.upload_file(local, MODEL_BUCKET, key)
    print(f'uploaded s3://{MODEL_BUCKET}/{key}')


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
    download_tensors(s3)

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
        print('Test set results:',
              'test_loss= {:.4f}'.format(loss_test.item()),
              'test_accuracy= {:.4f}'.format(acc_test.item()),
              'precision= {:.4f}'.format(precision),
              'recall= {:.4f}'.format(recall),
              'f1_score= {:.4f}'.format(f1),
              'auc= {:.4f}'.format(Auc))

    model.apply(init_weights)
    best_val_acc = -1.0
    best_model_path = f'{ROOT}/botrgcn_best_{seed}.pt'

    for epoch in range(EPOCHS):
        _, acc_val, _ = train(epoch)
        current_val = acc_val.item()
        if current_val > best_val_acc:
            best_val_acc = current_val
            torch.save(model.state_dict(), best_model_path)
            print('Saved best model at epoch {:04d} with acc_val: {:.4f}'.format(epoch + 1, best_val_acc))

    print('Best validation accuracy: {:.4f}'.format(best_val_acc))
    print('Best model saved to: {}'.format(best_model_path))

    model.load_state_dict(torch.load(best_model_path))
    test()
    upload_model(s3, best_model_path, seed)


if __name__ == '__main__':
    main()
