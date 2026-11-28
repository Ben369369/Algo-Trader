"""Summarize evidence and create an exportable audit figure, entirely offline."""
import os
import json
import sqlite3
from pathlib import Path
import datetime as dt
import pandas as pd
import numpy as np
OUT=Path(__file__).resolve().parent/'audit_results'
os.environ['MPLCONFIGDIR']=str(OUT/'mplconfig')
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

report=json.loads((OUT/'summary.json').read_text())
logged=pd.read_csv(OUT/'logged_equity.csv',parse_dates=['timestamp'])
first,last=logged.iloc[0],logged.iloc[-1]
days=(last.timestamp.date()-first.timestamp.date()).days
anniversary=first.timestamp.replace(year=first.timestamp.year+1)
remaining=(anniversary-last.timestamp).days
equity=pd.read_csv(OUT/'market_data_composite_equity.csv',index_col=0,parse_dates=True)
spy=pd.read_csv(OUT/'market_data_spy_equity.csv',index_col=0,parse_dates=True)
ret=equity.equity.pct_change().dropna()
sret=spy.equity.pct_change().reindex(ret.index)
beta=float(ret.cov(sret)/sret.var())
stats={'observed_simple_return_pct':float((last.equity/first.equity-1)*100),'elapsed_days':days,'anniversary':str(anniversary.date()),'required_gain_pct':float((first.equity*1.14/last.equity-1)*100),'remaining_days_at_last_log':remaining,'annualized_pace_pct':float(((last.equity/first.equity)**(365/days)-1)*100),'geometric_target_at_last_log':float(first.equity*1.14**(days/365)), 'composite_vol_pct':float(ret.std()*np.sqrt(252)*100),'spy_vol_pct':float(sret.std()*np.sqrt(252)*100),'beta_vs_spy':beta,'daily_regression_intercept_annual_pct':float((ret.mean()-beta*sret.mean())*252*100),'cash_below_5000_days':int((equity.cash<5000).sum()),'total_backtest_days':len(equity)}
with sqlite3.connect('data/market_data.db') as conn:
    bars=pd.read_sql_query("SELECT timestamp,close FROM ohlcv WHERE symbol='SPY' ORDER BY timestamp",conn)
    crwd=pd.read_sql_query("SELECT timestamp,close FROM ohlcv WHERE symbol='CRWD' AND (timestamp BETWEEN '2023-06-20' AND '2023-07-01' OR timestamp BETWEEN '2026-06-20' AND '2026-07-05') ORDER BY timestamp",conn)
crwd.to_csv(OUT/'crwd_seams.csv',index=False)
bars.timestamp=pd.to_datetime(bars.timestamp)
matched=bars[(bars.timestamp.dt.date>=first.timestamp.date())&(bars.timestamp.dt.date<=last.timestamp.date())]
stats['spy_close_return_since_first_log_pct']=float((matched.close.iloc[-1]/matched.close.iloc[0]-1)*100)
stats['spy_comparison_end']=str(matched.timestamp.iloc[-1].date())
(OUT/'analysis.json').write_text(json.dumps(stats,indent=2))
print(json.dumps(stats,indent=2))

fig,axes=plt.subplots(2,2,figsize=(13,8))
for stem,label in [('market_data_composite','Composite simulation'),('market_data_stocks','Stocks simulation'),('market_data_spy','SPY simulation')]:
    frame=pd.read_csv(OUT/(stem+'_equity.csv'),index_col=0,parse_dates=True)
    axes[0,0].plot(frame.index,frame.equity/1000,label=label)
axes[0,0].set(title='Existing engine on current local database',ylabel='Portfolio value ($ thousands)')
axes[0,0].legend(fontsize=8)
rolling=equity.equity.pct_change(252).dropna()*100
axes[0,1].hist(rolling,bins=30,color='#387ba6')
axes[0,1].axvline(14,color='#c04d43',linestyle='--',label='14% target')
axes[0,1].set(title='Overlapping 252-session composite returns',xlabel='Return (%)',ylabel='Window count')
axes[0,1].legend(fontsize=8)
axes[1,0].scatter(logged.timestamp,logged.equity/1000,s=9,label='Local paper-account observations')
target_dates=pd.date_range(first.timestamp,anniversary,periods=100)
target=first.equity*1.14**((target_dates-first.timestamp).total_seconds()/(365*86400))
axes[1,0].plot(target_dates,target/1000,linestyle='--',label='14% geometric reference path')
axes[1,0].set(title='First-year goal (assumes no account cash flows)',ylabel='Portfolio value ($ thousands)')
axes[1,0].legend(fontsize=8)
axes[1,1].plot(equity.index,equity.exposure*100,color='#387ba6',linewidth=.7)
axes[1,1].set(title='Composite simulated capital deployment',ylabel='Invested equity (%)')
for ax in axes.flat: ax.grid(alpha=.2)
fig.suptitle('Trading strategy audit | Historical simulations are not forecasts',fontsize=14)
fig.tight_layout()
fig.savefig(OUT/'audit_overview.png',dpi=160)
fig.savefig(OUT/'audit_overview.pdf')
