import argparse
import copy
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def matrix(base):
    def make(name, times, rate, ratio=0, duration=60, changes=None, slow=None):
        c = copy.deepcopy(base)
        c.update(experiment_id=name, repetitions=10, seed=42)
        for b, t in zip(c['backends'], times):
            b.update(service_time_ms=t, workers=2, queue_capacity=100)
            b.pop('slowdowns', None)
        c['load'].update(rate_rps=rate, warmup_sec=15, duration_sec=duration,
                         long_request_ratio=ratio, long_request_multiplier=5,
                         arrival_distribution='poisson', service_distribution='exponential')
        c['load'].pop('rate_changes', None)
        if changes:
            c['load']['rate_changes'] = [dict(at_sec=t, rate_rps=r) for t,r in changes]
        if slow:
            c['backends'][2]['slowdowns'] = [dict(at_sec=t, factor=f) for t,f in slow]
        return c
    for label, times in [('homogeneous',[20,20,20]),('heterogeneous',[10,20,40]),('strong',[10,30,90])]:
        cap = sum(2000/t for t in times)
        for pct in (30,60,85,95,110):
            yield make(f'{label}_{pct}', times, round(cap*pct/100,2))
    for ratio in (0,.1,.2,.5,.8):
        for pct in (60,85):
            if ratio == 0: continue # identical to heterogeneous steady scenario
            yield make(f'mixed_{int(ratio*100)}_{pct}',[10,20,40],round(350/(1+4*ratio)*pct/100,2),ratio)
    yield make('ramp',[10,20,40],50,duration=210,changes=list(zip(range(30,210,30),[100,150,200,250,300,400])))
    yield make('burst',[10,20,40],100,duration=120,changes=[(30,450),(45,100),(75,450),(90,100)])
    yield make('slowdown',[20,20,20],180,duration=120,slow=[(30,5),(90,1)])


def main():
    p=argparse.ArgumentParser(); p.add_argument('--run',action='store_true'); p.add_argument('--only',nargs='+'); p.add_argument('--tag',default='main-01'); p.add_argument('--repetitions',type=int,default=10); a=p.parse_args()
    if a.repetitions<1 or not a.tag.replace('-','').replace('_','').isalnum(): p.error('invalid repetitions or tag')
    base=json.loads((ROOT/'configs/baseline.json').read_text(encoding='utf-8-sig'))
    configs=list(matrix(base)); names={c['experiment_id'] for c in configs}
    if a.only and not set(a.only)<=names: p.error('unknown scenario')
    configs=[c for c in configs if not a.only or c['experiment_id'] in a.only]
    seconds=sum((c['load']['duration_sec']+15)*3*a.repetitions for c in configs)
    for c in configs: print(c['experiment_id'],c['load']['rate_rps'],flush=True)
    print(f'{len(configs)} scenarios, {len(configs)*3*a.repetitions} runs, {seconds/3600:.2f} hours nominal',flush=True)
    if not a.run: return
    output=ROOT/'results/raw'/a.tag
    paths=[output/c['experiment_id'] for c in configs]
    if any(x.exists() for x in paths): p.error('series exists; use another tag or select unstarted scenarios')
    status=subprocess.check_output(['git','status','--porcelain'],cwd=ROOT,text=True)
    if status.strip(): p.error('commit changes or ignore generated results before running')
    output.mkdir(parents=True,exist_ok=True)
    for c in configs:
        name=c['experiment_id']; c['repetitions']=a.repetitions
        path=output/(name+'.json'); path.write_text(json.dumps(c,indent=2)+'\n',encoding='utf-8')
        subprocess.run(['go','run','./cmd/experiment','-config',str(path),'-output',str(output),'-series',name],cwd=ROOT,check=True)


if __name__=='__main__': main()
