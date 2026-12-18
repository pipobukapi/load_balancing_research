import argparse
import hashlib
import json
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats

from validate_runs import validate

METRICS = ['mean_ms', 'median_ms', 'p90_ms', 'p95_ms', 'p99_ms', 'queue_ms', 'service_ms', 'offered_rps', 'sent_rps', 'successful_rps', 'error_rate']


def interval(values):
    a = np.asarray(values, dtype=float)
    a = a[np.isfinite(a)]
    n = len(a)
    mean = float(a.mean()) if n else np.nan
    sd = float(a.std(ddof=1)) if n > 1 else np.nan
    margin = stats.t.ppf(.975, n-1)*sd/np.sqrt(n) if n > 1 else np.nan
    return dict(n=n, mean=mean, sd=sd, ci_low=mean-margin, ci_high=mean+margin)


def scenario_key(config):
    cfg = {k:v for k,v in config.items() if k not in ('seed','repetitions','algorithms')}
    return hashlib.sha256(json.dumps(cfg, sort_keys=True).encode()).hexdigest()


def analyze_run(path, root):
    if not validate(path):
        raise ValueError(f'Invalid run: {path}')
    m = json.loads((path/'metadata.json').read_text(encoding='utf-8-sig'))
    d = pd.read_csv(path/'requests.csv', keep_default_na=False)
    d = d[d.phase == 'measurement'].copy()
    success = d.success.astype(str).str.lower().eq('true')
    good = d[success]
    duration = float(m['config']['load']['duration_sec'])
    if duration <= 0 or d.empty:
        raise ValueError(f'Invalid measurement duration or empty run: {path}')
    key = dict(series=str(path.parent.relative_to(root)) if path.parent != root else '.', experiment_id=m['experiment_id'], scenario=scenario_key(m['config']), run_id=m['run_id'], algorithm=m['algorithm'], repetition=m['repetition'], seed=m['seed'])
    latency = pd.to_numeric(good.latency_ms)
    result = dict(key, requests=len(d), successful=len(good), errors=int((~success).sum()), timeouts=int((~success & d.error_type.eq('timeout')).sum()), generator_dropped=int(d.error_type.eq('generator_dropped').sum()), mean_ms=latency.mean(), median_ms=latency.median(), queue_ms=pd.to_numeric(good.queue_time_ms).mean(), service_ms=pd.to_numeric(good.service_time_ms).mean(), offered_rps=len(d)/duration, sent_rps=int(d.started_at.ne('').sum())/duration, successful_rps=len(good)/duration, error_rate=float((~success).mean()))
    for p in (90,95,99): result[f'p{p}_ms']=latency.quantile(p/100)
    servers=[]
    for b in m['config']['backends']:
        subset=good[good.backend_id.eq(b['id'])]
        servers.append(dict(key, backend_id=b['id'], successful=len(subset), successful_share=len(subset)/len(good) if len(good) else np.nan, mean_ms=pd.to_numeric(subset.latency_ms).mean()))
    errors=[dict(key,error_type=str(e),count=int(n)) for e,n in d.loc[~success,'error_type'].value_counts().items()]
    return result, servers, errors


def aggregate(runs):
    summaries=[]; pairs=[]
    group=['series','experiment_id','scenario']
    for keys, block in runs.groupby(group):
        base=dict(zip(group,keys))
        if block.duplicated(['algorithm','repetition','seed']).any():
            raise ValueError(f'Duplicate paired run keys: {base}')
        for alg, sub in block.groupby('algorithm'):
            for metric in METRICS:
                summaries.append(dict(base,algorithm=alg,metric=metric,**interval(sub[metric])))
        for a,b in combinations(sorted(block.algorithm.unique()),2):
            left=block[block.algorithm.eq(a)]
            right=block[block.algorithm.eq(b)]
            merged=left.merge(right,on=['repetition','seed'],suffixes=('_a','_b'),validate='one_to_one')
            for metric in METRICS:
                diff=merged[metric+'_a']-merged[metric+'_b']
                pairs.append(dict(base,algorithm_a=a,algorithm_b=b,metric=metric,**interval(diff)))
    return pd.DataFrame(summaries),pd.DataFrame(pairs,columns=group+['algorithm_a','algorithm_b','metric','n','mean','sd','ci_low','ci_high'])


def main():
    p=argparse.ArgumentParser(); p.add_argument('directory',type=Path); p.add_argument('--output',type=Path,default=Path('results/processed/statistics')); a=p.parse_args()
    paths=sorted(x.parent for x in a.directory.rglob('metadata.json'))
    if not paths: p.error('no metadata.json found')
    runs=[]; servers=[]; errors=[]
    for path in paths:
        r,s,e=analyze_run(path,a.directory); runs.append(r); servers.extend(s); errors.extend(e)
    runs=pd.DataFrame(runs); summary,pairs=aggregate(runs)
    a.output.mkdir(parents=True,exist_ok=True)
    for name,frame in [('runs',runs),('summary',summary),('paired',pairs),('servers',pd.DataFrame(servers)),('errors',pd.DataFrame(errors,columns=['series','experiment_id','scenario','run_id','algorithm','repetition','seed','error_type','count']))]:
        frame.to_csv(a.output/(name+'.csv'),index=False,encoding='utf-8')
    print(f'{len(runs)} runs analyzed: {a.output}')


if __name__=='__main__': main()
