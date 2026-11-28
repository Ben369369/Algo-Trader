"""Offline extraction of EC2 evidence; never connects to the broker."""
import re, json, datetime
from pathlib import Path
from collections import Counter
root=Path(__file__).resolve().parent
out=root/'audit_results/ec2'
app=(out/'tradingbot/logs/tradingbot.log').read_text(encoding='utf-8',errors='replace')
journal=(out/'tradingbot-service.log').read_text(encoding='utf-8',errors='replace')
def values(text,field):
    return [(m.group(1),float(m.group(2).replace(',',''))) for m in re.finditer(r'(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}).*?'+field+r'\s*:\s*\$(-?[\d,]+\.\d+)',text)]
equities=values(journal,'Portfolio value')
cash=values(journal,'Cash')
latest=equities[-1]
days=(datetime.date.fromisoformat(latest[0][:10])-datetime.date(2026,2,25)).days
counts=Counter()
evidence=[]
patterns={'pyramid':'Pyramided +','order_failure':'Order failed for','sector_action':'Sector rotation:', 'cash_floor':'below the minimum buffer', 'cash_skip':'would push cash below buffer', 'state_reconstruction':'Initialised missing state', 'restart':'Started tradingbot.service', 'crash':'Main process exited','failed_service':'Failed with result'}
for n,line in enumerate(journal.splitlines(),1):
    hits=[k for k,v in patterns.items() if v in line]
    for k in hits: counts[k]+=1
    if hits: evidence.append(f'{n}: {line}')
(out/'selected_evidence.txt').write_text('\n'.join(evidence),encoding='utf-8')
daily={}
for timestamp,value in equities: daily[timestamp[:10]]={'timestamp':timestamp,'equity':value}
summary={'journal_first_line':journal.splitlines()[0],'journal_last_line':journal.splitlines()[-1], 'latest_equity':latest,'first_journal_equity':equities[0], 'observed_equity_dates':len(daily),'latest_cash':cash[-1], 'minimum_cash':min(cash,key=lambda p:p[1]), 'negative_cash_dates':sorted(set(t[:10] for t,v in cash if v<0)), 'simple_return_since_100000_pct':(latest[1]/100000-1)*100,'required_return_to_114000_pct':(114000/latest[1]-1)*100,'annualized_pace_pct':((latest[1]/100000)**(365/days)-1)*100,'event_counts':dict(counts),'daily_last_observation':daily}
# Values printed in final journal holdings snapshot; entry prices are rounded.
positions=[('COP',222,128.58,1866.19),('SLB',582,55.10,604.94),('TGT',65,159.08,-202.97),('TMO',16,616.69,-41.15)]
summary['last_printed_holdings']=[{'symbol':s,'qty':q,'approx_market_value':q*p+u,'approx_weight_using_last_equity_pct':(q*p+u)/latest[1]*100} for s,q,p,u in positions]
(out/'summary.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
print(json.dumps({k:v for k,v in summary.items() if k!='daily_last_observation'},indent=2))
