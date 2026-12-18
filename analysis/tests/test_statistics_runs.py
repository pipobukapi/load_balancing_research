import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import numpy as np
import pandas as pd
from statistics_runs import interval, aggregate, scenario_key, METRICS


def test_interval():
    assert np.isnan(interval([1])['ci_low'])
    assert interval([2,2,2])['ci_high']==2
    assert interval([np.nan])['n']==0
    assert interval([1,2,3])['ci_low']<2<interval([1,2,3])['ci_high']


def test_pairing():
    rows=[]
    for alg,rep,seed,value in [('a',1,42,3),('b',1,42,1),('a',2,43,9),('b',2,44,2)]:
        rows.append(dict(series='s',experiment_id='e',scenario='x',algorithm=alg,repetition=rep,seed=seed,**dict.fromkeys(METRICS,value)))
    _,pairs=aggregate(pd.DataFrame(rows))
    assert (pairs.n==1).all()
    assert (pairs['mean']==2).all()
    assert pairs.ci_low.isna().all()


def test_scenario():
    assert scenario_key({'seed':1,'load':{'rate':2}})==scenario_key({'seed':2,'load':{'rate':2}})
    assert scenario_key({'load':{'rate':2}})!=scenario_key({'load':{'rate':3}})
