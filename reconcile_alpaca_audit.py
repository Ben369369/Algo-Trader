"""Offline reconciliation of the downloaded Alpaca export using decimal cash math."""
import json, re
from pathlib import Path
from decimal import Decimal as D
from collections import defaultdict
from datetime import datetime

root=Path(__file__).resolve().parent
r=json.loads((root/'alpaca-audit-export.json').read_text())
out=root/'audit_results/alpaca'
out.mkdir(exist_ok=True)
orders={}
def flatten(items):
    for o in items:
        orders[o['id']]=o
        flatten(o.get('legs') or [])
flatten(r['all_orders'])
flatten(r['open_orders'])
log=(root/'audit_results/ec2/tradingbot-service.log').read_text(encoding='utf-8')
fills=[a for a in r['activities_since_launch'] if a['activity_type']=='FILL']
cash=D('100000'); fee=D('0'); holdings=defaultdict(lambda:D('0')); flow=defaultdict(lambda:D('0')); per_order=defaultdict(lambda:dict(qty=D('0'),value=D('0')))
cash_rows=[]
for a in sorted(r['activities_since_launch'],key=lambda a:a.get('transaction_time',a.get('date',''))):
    if a['activity_type']=='FILL':
        q,p=D(a['qty']),D(a['price']); sign=1 if a['side']=='buy' else -1
        holdings[a['symbol']]+=sign*q
        cash-=sign*q*p; flow[a['symbol']]-=sign*q*p
        per_order[a['order_id']]['qty']+=q; per_order[a['order_id']]['value']+=q*p
    else:
        cash+=D(a.get('net_amount','0')); fee+=D(a.get('net_amount','0'))
    cash_rows.append({'time':a.get('transaction_time',a.get('date')),'cash':float(cash)})
position_rows=[]
for p in r['positions']:
    s=p['symbol']; stop_legs=[o for o in orders.values() if o['symbol']==s and o['side']=='sell' and o['type'] in ['stop','stop_limit','trailing_stop'] and o['status'] in ['held','new','accepted','pending_new','partially_filled']]
    represented=sum((D(o['qty'])-D(o['filled_qty']) for o in stop_legs),D('0'))
    position_rows.append({'symbol':s,'qty':float(D(p['qty'])),'qty_from_fills':float(holdings[s]),'market_value':float(p['market_value']),'weight_pct':float(D(p['market_value'])/D(r['account']['equity'])*100),'qty_with_recorded_nonterminal_stop':float(represented),'qty_without_recorded_stop':float(D(p['qty'])-represented),'stop_details':[{'qty':o['qty'],'stop_price':o['stop_price'],'status':o['status']} for o in stop_legs]})
parent_buys=sorted([o for o in r['all_orders'] if o['side']=='buy'],key=lambda o:o['created_at'])
pairs=[]
for i,o in enumerate(parent_buys):
    for p in parent_buys[i+1:]:
        delta=(datetime.fromisoformat(p['created_at'].replace('Z','+00:00'))-datetime.fromisoformat(o['created_at'].replace('Z','+00:00'))).total_seconds()
        if delta>120: break
        if o['symbol']==p['symbol'] and o['qty']==p['qty']:
            pairs.append({'symbol':o['symbol'],'qty':o['qty'],'seconds_apart':delta,'first_id':o['id'],'second_id':p['id'],'first_time':o['created_at'],'second_time':p['created_at'],'first_in_ec2_log':o['id'] in log,'second_in_ec2_log':p['id'] in log,'first_status':o['status'],'second_status':p['status']})
equity=[D(str(x)) for x in r['portfolio_history']['equity'] if x and x>0]
peak=D('100000'); maxdd=D('0')
for x in equity:
    peak=max(peak,x); maxdd=min(maxdd,x/peak-1)
attribution=[]
mv={p['symbol']:D(p['market_value']) for p in r['positions']}
for s in flow:
    attribution.append({'symbol':s,'net_trading_pnl_including_open':float(flow[s]+mv.get(s,D('0')))})
result={'equity':r['account']['equity'],'cash_reported':r['account']['cash'],'cash_reconstructed':str(cash),'cash_difference':str(cash-D(r['account']['cash'])),'fees_net':str(fee),'return_pct':float((D(r['account']['equity'])/100000-1)*100),'remaining_return_to_goal_pct':float((D('114000')/D(r['account']['equity'])-1)*100),'daily_max_drawdown_pct':float(maxdd*100),'max_daily_equity':str(max(equity)),'positions':position_rows,'near_duplicate_pairs':pairs,'symbol_pnl':sorted(attribution,key=lambda a:a['net_trading_pnl_including_open']),'minimum_reconstructed_cash':min(cash_rows,key=lambda x:x['cash']),'fill_count':len(fills),'unique_filled_order_ids':len(per_order),'activity_types':sorted(set(a['activity_type'] for a in r['activities_since_launch'])),'nonzero_reconstructed_positions':{k:str(v) for k,v in holdings.items() if v}}
(out/'reconciliation.json').write_text(json.dumps(result,indent=2))
(out/'cash_ledger.json').write_text(json.dumps(cash_rows,indent=2))
print(json.dumps(result,indent=2))
