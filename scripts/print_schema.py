# print_schema.py
import ijson, json, pandas as pd

PATH = '/mnt/d/TwiBot-22/'

def walk(obj, prefix=''):
    if isinstance(obj, dict):
        for k, v in obj.items():
            walk(v, f'{prefix}.{k}' if prefix else k)
    elif isinstance(obj, list) and obj and isinstance(obj[0], dict):
        walk(obj[0], prefix + '[]')
    else:
        ex = repr(obj)
        print(f'  {prefix}: {type(obj).__name__} = {ex}')

for f in ['user.json', 'tweet_0.json']:
    print(f'\n== {f}')
    with open(PATH + f, 'rb') as fp:
        first = next(ijson.items(fp, 'item'))
    walk(first)

for f in ['edge.csv', 'label.csv', 'split.csv']:
    print(f'\n== {f}')
    df = pd.read_csv(PATH + f, nrows=1000)
    print(df.dtypes.to_string())
    if f == 'edge.csv':
        print(df['relation'].value_counts().to_string())