import argparse
import hashlib
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from statistics_runs import analyze_run

KEY = ['series', 'experiment_id', 'scenario']
LABELS = {'round_robin': 'RR', 'least_connections': 'LC', 'power_of_two_choices': 'P2C'}


def save(fig, path):
    fig.tight_layout()
    for ext in ('png', 'svg'):
        fig.savefig(path.with_suffix('.'+ext), dpi=300)
    plt.close(fig)


def metric_plot(data, metric, ylabel, path):
    d = data[data.metric.eq(metric)].sort_values('algorithm')
    fig, ax = plt.subplots(figsize=(7, 4))
    x = np.arange(len(d))
    ax.bar(x, d['mean'])
    valid = d[['mean','ci_low','ci_high']].notna().all(axis=1).to_numpy()
    if valid.any():
        s = d.iloc[np.flatnonzero(valid)]
        ax.errorbar(x[valid], s['mean'], yerr=[s['mean']-s.ci_low,s.ci_high-s['mean']], fmt='none', capsize=4, color='black')
    ax.set_xticks(x, [f'{LABELS.get(a,a)} (n={n})' for a,n in zip(d.algorithm,d.n)])
    ax.set_ylabel(ylabel)
    save(fig,path)


def ecdf(values):
    x = np.sort(np.asarray(values, dtype=float))
    x = x[np.isfinite(x)]
    return x, np.arange(1,len(x)+1)/len(x) if len(x) else x


def run_plots(path, out):
    out.mkdir(parents=True, exist_ok=True)
    d = pd.read_csv(path/'requests.csv')
    d = d[d.phase.eq('measurement')].copy()
    t = pd.to_datetime(d.scheduled_at, utc=True, format='mixed') if int(pd.__version__.split('.')[0]) >= 2 else pd.to_datetime(d.scheduled_at, utc=True)
    origin = t.min()
    d['second'] = np.floor((t-origin).dt.total_seconds()).astype(int)
    good = d[d.success.astype(str).str.lower().eq('true')]
    fig, ax = plt.subplots(figsize=(8,4))
    ax.plot(d.groupby('second').size(), label='Offered')
    ax.plot(good.groupby('second').size().reindex(sorted(d.second.unique()),fill_value=0), label='Successful cohort')
    ax.set(xlabel='Seconds from first measurement arrival',ylabel='Requests per 1 s bin'); ax.legend(); save(fig,out/'arrival_rate')
    for file, fields in [('server_metrics.csv',['queue_length','busy_workers','service_time_ms']),('balancer_metrics.csv',['in_flight'])]:
        s = pd.read_csv(path/file)
        ts = pd.to_datetime(s.timestamp,utc=True,format='mixed') if int(pd.__version__.split('.')[0]) >= 2 else pd.to_datetime(s.timestamp,utc=True)
        s['seconds'] = (ts-origin).dt.total_seconds()
        for field in fields:
            fig, ax = plt.subplots(figsize=(8,4))
            for b, sub in s.groupby('backend_id'):
                sub=sub.sort_values('seconds'); ax.plot(sub.seconds,sub[field],label=b)
            ax.axvline(0,linestyle='--',color='gray'); ax.set(xlabel='Seconds from first measurement arrival',ylabel=field); ax.legend(); save(fig,out/field)
    return good.latency_ms.to_numpy()


def main():
    p=argparse.ArgumentParser(); p.add_argument('raw',type=Path); p.add_argument('--statistics',type=Path,default=Path('results/processed/statistics')); p.add_argument('--output',type=Path,default=Path('results/figures')); a=p.parse_args()
    summary=pd.read_csv(a.statistics/'summary.csv'); servers=pd.read_csv(a.statistics/'servers.csv'); pairs=pd.read_csv(a.statistics/'paired.csv'); runs=pd.read_csv(a.statistics/'runs.csv')
    paths={}
    for f in sorted(a.raw.rglob('metadata.json')):
        r,_,_=analyze_run(f.parent,a.raw); k=tuple(r[x] for x in KEY+['run_id']); paths[k]=f.parent
    expected=set(map(tuple,runs[KEY+['run_id']].itertuples(index=False,name=None)))
    if expected != set(paths): p.error('Raw and statistics run keys differ; regenerate statistics using the same raw root')
    for key, block in summary.groupby(KEY):
        folder=a.output/(str(key[1])+'-'+hashlib.sha256(repr(key).encode()).hexdigest()[:12]); folder.mkdir(parents=True,exist_ok=True)
        for metric,y in [('mean_ms','Mean latency (ms)'),('p95_ms','P95 latency (ms)'),('p99_ms','P99 latency (ms)'),('successful_rps','Successful requests/s'),('offered_rps','Offered requests/s'),('error_rate','Error fraction')]: metric_plot(block,metric,y,folder/metric)
        fig,ax=plt.subplots(figsize=(8,4))
        for k,path in paths.items():
            if k[:3]!=key: continue
            values=run_plots(path,folder/k[3]); x,y=ecdf(values)
            if len(x): ax.step(x,y,where='post',label=k[3],alpha=.65)
        ax.set(xlabel='Successful latency (ms)',ylabel='ECDF'); ax.legend(fontsize=6); save(fig,folder/'ecdf')
        mask=lambda df: np.logical_and.reduce([df[c].eq(v) for c,v in zip(KEY,key)])
        s=servers[mask(servers)].groupby(['algorithm','backend_id']).successful_share.mean().unstack().fillna(0)
        fig,ax=plt.subplots(figsize=(7,4)); s.plot.bar(stacked=True,ax=ax); ax.set(ylabel='Mean successful request share',xlabel=''); save(fig,folder/'server_share')
        q=pairs[mask(pairs)&pairs.metric.eq('p95_ms')].reset_index(drop=True)
        if not q.empty:
            fig,ax=plt.subplots(figsize=(8,4)); ax.axvline(0,color='gray',linestyle='--')
            for i,r in q.iterrows():
                if np.isfinite(r['mean']): ax.plot(r['mean'],i,'o')
                if np.isfinite(r.ci_low) and np.isfinite(r.ci_high): ax.hlines(i,r.ci_low,r.ci_high)
            ax.set_yticks(range(len(q)),[f'{LABELS.get(r.algorithm_a,r.algorithm_a)} - {LABELS.get(r.algorithm_b,r.algorithm_b)} (n={r.n})' for r in q.itertuples()]); ax.set_xlabel('Paired P95 difference (ms)'); save(fig,folder/'paired_p95')
        (folder/'scenario.txt').write_text('\n'.join(map(str,key)),encoding='utf-8')
    print(f'Figures saved: {a.output}')

if __name__=='__main__': main()
