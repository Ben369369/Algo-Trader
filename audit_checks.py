"""Offline reproductions of audit findings; all broker operations are mocked."""
import datetime
import json
import sqlite3
from unittest.mock import Mock, patch
import audit_strategy as audit
from strategy.executor import TradeExecutor, _spy_realized_vol
from utils import earnings
import pandas as pd

results = {}
with sqlite3.connect(audit.Config.DB_PATH) as conn:
    closes = [r[0] for r in conn.execute("SELECT close FROM ohlcv WHERE symbol='SPY' ORDER BY timestamp DESC LIMIT 16").fetchall()][::-1]
results['vol_guard'] = {'actual_function': _spy_realized_vol(), 'correct_table_vol': float(audit.np.diff(audit.np.log(closes)).std()*audit.np.sqrt(252))}
assert results['vol_guard']['actual_function'] == 0
assert results['vol_guard']['correct_table_vol'] > 0

executor = TradeExecutor.__new__(TradeExecutor)
executor._state = {}
executor._save_state = Mock()
executor.broker = Mock()
executor.broker.get_account.side_effect = [{'portfolio_value':100000,'cash':0}, {'portfolio_value':80000,'cash':0}]
executor.execute_best(pd.DataFrame())
executor.execute_best(pd.DataFrame())
results['peak_initialization'] = {'state_after_20pct_loss':executor._state,'save_calls':executor._save_state.call_count}
assert '__portfolio_peak__' not in executor._state

# Real date objects occur in earnings calendars; current parser drops them.
with patch('yfinance.Ticker') as ticker:
    ticker.return_value.calendar = {'Earnings Date':[datetime.date.today()]}
    result = earnings._fetch_nearest_earnings('TEST',datetime.date.today())
results['earnings_date_object'] = {'event_today_returned':result}
assert result is None

# Execute the actual main.run orchestration with all external work mocked.
import main
empty = pd.DataFrame()
broker = Mock()
broker.get_account.return_value = dict(portfolio_value=100000,cash=100000,pnl_today=0)
broker.is_market_open.return_value = True
broker.get_positions.return_value = []
scanner = Mock()
scanner.scan_all_momentum.return_value = (empty,'TRENDING_UP')
scanner.scan_all.return_value = empty
trade_executor = Mock()
trade_executor.execute_best.return_value = []
lock = {'exists':False}
with patch.object(main.Config,'validate',return_value=True), patch.object(main,'BrokerConnection',return_value=broker), patch.object(main,'DataPipeline'), patch.object(main,'MarketScanner',return_value=scanner), patch.object(main,'TradeExecutor',return_value=trade_executor), patch.object(main,'rank_sectors',return_value=empty), patch.object(main,'SectorRotationExecutor') as sector, patch.object(main,'_entries_already_ran',side_effect=lambda:lock['exists']), patch.object(main,'_mark_entries_ran',side_effect=lambda:lock.update(exists=True)), patch('builtins.print'):
    main.run(True)
    results['daily_lock'] = {'stock_entry_calls':trade_executor.execute_best.call_count,'sector_constructor_calls':sector.call_count,'lock_created':lock['exists']}
assert results['daily_lock']['sector_constructor_calls'] == 0

from run_sector_backtest import _momentum_score
prices = pd.Series(range(100,500),dtype=float)
results['legacy_future_index'] = {'score_at_first_bar':_momentum_score(prices,0),'expected_without_history':None}
assert results['legacy_future_index']['score_at_first_bar'] is not None

(audit.OUT / 'checks.json').write_text(json.dumps(results,indent=2),encoding='utf-8')
print(json.dumps(results,indent=2))
