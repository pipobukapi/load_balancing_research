import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import numpy as np
import pandas as pd
from visualize_runs import ecdf, metric_plot


def test_ecdf():
    x,y=ecdf([3,1,1,np.nan]); np.testing.assert_array_equal(x,[1,1,3]); np.testing.assert_allclose(y,[1/3,2/3,1])
    assert len(ecdf([])[0])==0


def test_metric_plot(tmp_path):
    d=pd.DataFrame({'metric':['p95_ms']*2,'algorithm':['round_robin','least_connections'],'mean':[10,20],'n':[1,3],'ci_low':[np.nan,18],'ci_high':[np.nan,22]})
    metric_plot(d,'p95_ms','Latency',tmp_path/'plot')
    assert (tmp_path/'plot.png').stat().st_size>0
    assert (tmp_path/'plot.svg').stat().st_size>0
