import datetime
import json
import sqlite3
from unittest.mock import Mock
import pandas as pd
import pytest
import requests
from config.settings import Config
from utils.execution import IntentStore, intent_id, trading_date, load_state, save_state, execution_lock
from utils.broker import BrokerConnection, BrokerError, flatten_orders
from strategy.risk import RiskBudget, stop_coverage
from strategy import executor as ex


def order(symbol='AAPL', **changes):
    return dict(id='one', symbol=symbol, side='buy', qty='100', filled_qty='0',
        status='new', type='limit', limit_price='100', created_at=trading_date()+'T13:30:00Z',
        client_order_id='old', legs=None, **{}) | changes


def position(symbol='AAPL', qty=100, price=100):
    return dict(symbol=symbol, qty=qty, market_value=qty*price, avg_entry_price=price,
                unrealized_pl=0, unrealized_plpc=0)


def gateway(tmp_path):
    broker = BrokerConnection.__new__(BrokerConnection)
    broker.intents = IntentStore(tmp_path/'intents.db')
    broker._request = Mock()
    broker.by_client_id = Mock(return_value=None)
    return broker


def fake_broker(tmp_path):
    broker = Mock()
    broker.intents = IntentStore(tmp_path/'intents.db')
    broker.list_orders.return_value = []
    broker.get_positions.return_value = []
    broker.get_account.return_value = dict(portfolio_value=100000., cash=100000.)
    broker.historical_peak.return_value = 105000.
    broker.is_market_open.return_value = True
    broker.reconcile_intents.return_value = True
    broker.get_latest_price.return_value = 100.
    return broker


def test_same_intent_after_restart_never_posts_twice(tmp_path):
    broker = gateway(tmp_path)
    broker._request.return_value = order()
    cid = intent_id('AAPL','buy')
    assert broker._submit({'symbol':'AAPL'},cid)['id']=='one'
    # Simulate lagging broker lookup and a newly constructed gateway on restart.
    again = gateway(tmp_path)
    assert again._submit({'symbol':'AAPL','qty':'200'},cid) is None
    again._request.assert_not_called()


def test_timeout_after_acceptance_reconciles_without_second_post(tmp_path):
    broker = gateway(tmp_path)
    broker.by_client_id.side_effect = [None, order()]
    broker._request.side_effect = requests.Timeout()
    cid = intent_id('AAPL','buy')
    assert broker._submit({'symbol':'AAPL'},cid)['id']=='one'
    assert broker._request.call_count==1
    assert not broker.intents.unresolved()


def test_unknown_timeout_remains_durable_and_blocks_retry(tmp_path):
    broker = gateway(tmp_path)
    broker._request.side_effect = requests.Timeout()
    cid = intent_id('AAPL','buy')
    assert broker._submit({'symbol':'AAPL'},cid) is None
    assert broker._submit({'symbol':'AAPL'},cid) is None
    assert broker._request.call_count==1
    assert broker.intents.unresolved()==[cid]


def test_broker_existing_id_is_reused_across_hosts(tmp_path):
    broker = gateway(tmp_path)
    broker.by_client_id.return_value = order()
    assert broker._submit({'symbol':'AAPL'},intent_id('AAPL','buy'))['id']=='one'
    broker._request.assert_not_called()


def test_lookup_outage_does_not_submit(tmp_path):
    broker = gateway(tmp_path)
    broker.by_client_id.side_effect = requests.Timeout()
    with pytest.raises(requests.Timeout):
        broker._submit({'symbol':'AAPL'},intent_id('AAPL','buy'))
    broker._request.assert_not_called()


def test_pending_orders_reserve_cash_and_block_same_symbol():
    budget = RiskBudget(dict(portfolio_value=100000,cash=24000),[],[order()])
    assert budget.cash==14000
    assert not budget.permits('AAPL',1,100)
    assert not budget.permits('JPM',100,100)
    assert budget.permits('JPM',80,100)


def test_partial_fills_reserve_only_remaining_quantity():
    orders = [order(qty='100',filled_qty='40'), order(id='stop',side='sell',type='stop',qty='40')]
    budget = RiskBudget(dict(portfolio_value=100000,cash=96000),[position(qty=40)],orders)
    assert budget.cash==90000
    assert budget.exposure['AAPL']==10000


def test_local_reservation_prevents_second_batch_spending():
    budget = RiskBudget(dict(portfolio_value=100000,cash=24000),[],[])
    assert budget.permits('AAPL',100,100)
    budget.reserve('AAPL',100,100)
    assert not budget.permits('JPM',100,100)


def test_pending_market_order_blocks_unbounded_risk():
    budget = RiskBudget(dict(portfolio_value=100000,cash=100000),[],[order(type='market',limit_price=None)])
    assert budget.blocked


def test_etf_and_stocks_share_sector_dollar_limit():
    holdings=[position('XLE',100,150)]
    budget=RiskBudget(dict(portfolio_value=100000,cash=85000),holdings,[])
    assert budget.permits('COP',100,100)
    budget.reserve('COP',100,100)
    assert not budget.permits('SLB',1,50)


def test_existing_concentration_blocks_new_risk():
    budget=RiskBudget(dict(portfolio_value=100000,cash=40000),[position('COP',300,100),position('SLB',600,50)],[])
    assert budget.blocked


def test_stock_sleeve_cap_reserves_sector_budget():
    budget=RiskBudget(dict(portfolio_value=100000,cash=100000),[],[])
    for symbol in ['AAPL','JPM','TMO','COP','CAT']:
        assert budget.permits(symbol,100,100)
        budget.reserve(symbol,100,100)
    assert not budget.permits('AMT',100,100)


def test_duplicate_nested_stop_not_double_counted():
    stop=order(id='stop',side='sell',type='stop',status='held',qty='82')
    flat=flatten_orders([order(legs=[stop]),stop])
    assert stop_coverage(flat,'AAPL')==82


def test_peak_initializes_from_broker_history_and_survives_drop(tmp_path):
    broker=fake_broker(tmp_path)
    executor=ex.TradeExecutor(broker)
    executor.update_peak()
    assert load_state(ex.STATE_FILE)['__portfolio_peak__']==105000
    broker.get_account.return_value=dict(portfolio_value=80000,cash=80000)
    executor=ex.TradeExecutor(broker)
    executor.update_peak()
    assert executor._state['__drawdown__'] > .2
    assert broker.historical_peak.call_count==1


def test_corrupt_state_is_not_silently_overwritten():
    ex.STATE_FILE.write_text('{broken')
    with pytest.raises(json.JSONDecodeError):
        load_state(ex.STATE_FILE)
    assert ex.STATE_FILE.read_text()=='{broken'


def test_atomic_state_preserves_valid_previous_file_on_nonfinite():
    save_state(ex.STATE_FILE,{'x':1})
    with pytest.raises(ValueError):
        save_state(ex.STATE_FILE,{'x':float('nan')})
    assert load_state(ex.STATE_FILE)=={'x':1}


def test_volatility_correct_table_and_unknown_data():
    assert ex._spy_realized_vol() is None
    with sqlite3.connect(Config.DB_PATH) as conn:
        conn.execute('CREATE TABLE ohlcv (symbol TEXT,timestamp TEXT,close REAL)')
        conn.executemany('INSERT INTO ohlcv VALUES (?,?,?)', [('SPY',f'2020-01-{d:02}',100+d*d) for d in range(1,17)])
    assert ex._spy_realized_vol()>0


def test_cancel_not_acknowledged_never_sells(tmp_path,monkeypatch):
    broker=gateway(tmp_path)
    broker.is_market_open=Mock(return_value=True)
    broker.list_orders=Mock(return_value=[order(side='sell',type='stop')])
    broker.get_order=Mock(return_value=order(status='pending_cancel'))
    broker.get_positions=Mock(return_value=[position()])
    monkeypatch.setattr('utils.broker.time.sleep',lambda _:None)
    assert broker.close_position('AAPL') is None
    assert all(c.args[0]!='POST' for c in broker._request.call_args_list)


def test_exit_uses_fresh_quantity_after_cancel(tmp_path):
    broker=gateway(tmp_path)
    broker.is_market_open=Mock(return_value=True)
    broker.list_orders=Mock(return_value=[])
    broker.cancel_orders_for_symbol=Mock(return_value=True)
    broker.get_positions=Mock(return_value=[position(qty=37.5)])
    broker._request.return_value=order(side='sell',qty='37.5')
    broker.close_position('AAPL')
    assert broker._request.call_args.kwargs['payload']['qty']=='37.5'


def test_no_market_buy_path(tmp_path):
    with pytest.raises(ValueError):
        gateway(tmp_path).place_market_order('COP',58,'buy')


def test_uncovered_pyramid_shares_get_stop_without_canceling_existing(tmp_path):
    broker=fake_broker(tmp_path)
    broker.get_positions.return_value=[position('COP',222,128)]
    broker.list_orders.return_value=[order('COP',id='a',side='sell',type='stop',qty='82',status='held'),
                                     order('COP',id='b',side='sell',type='stop',qty='82',status='held')]
    save_state(ex.STATE_FILE,{'COP':dict(entry_date=trading_date(),entry_price=128,stop_price=90,
        target_price=200,high_water_mark=100,strategy='momentum',pyramided=True)})
    ex.TradeExecutor(broker).check_exits()
    assert broker.ensure_stop.call_args.args[1]==58
    broker.cancel_orders_for_symbol.assert_not_called()
    broker.place_market_order.assert_not_called()


def test_exit_keeps_metadata_until_flat(tmp_path):
    broker=fake_broker(tmp_path)
    broker.get_positions.return_value=[position()]
    save_state(ex.STATE_FILE,{'AAPL':dict(entry_date='2020-01-01',stop_price=90,target_price=200,
        high_water_mark=100,strategy='momentum')})
    ex.TradeExecutor(broker).check_exits()
    broker.close_position.assert_called_once_with('AAPL')
    assert 'AAPL' in load_state(ex.STATE_FILE)


def test_pending_entry_metadata_survives_no_position(tmp_path):
    broker=fake_broker(tmp_path)
    broker.list_orders.return_value=[order()]
    save_state(ex.STATE_FILE,{'AAPL':{'entry_pending':True}})
    ex.TradeExecutor(broker).refresh()
    assert 'AAPL' in load_state(ex.STATE_FILE)


def test_earnings_date_objects_are_supported(monkeypatch):
    from utils.earnings import _fetch_nearest_earnings
    import yfinance
    today=datetime.date.today()
    monkeypatch.setattr(yfinance,'Ticker',lambda _:Mock(calendar={'Earnings Date':[today]}))
    assert _fetch_nearest_earnings('AAPL',today)==today


def test_sector_true_skip_excludes_recent_month():
    from strategy.sector_rotation import sector_momentum
    series=pd.Series([100.]*300)
    series.iloc[-21:]=200
    assert sector_momentum(series,63)==0


def test_scheduler_catches_up_once_and_uses_eastern_slots():
    from main import due_slot,EASTERN
    now=datetime.datetime(2026,9,14,12,1,tzinfo=EASTERN)
    assert due_slot(now,{})=='12:00'
    assert due_slot(now,{'__scan_slots__':{'09:30':'2026-09-14','12:00':'2026-09-14'}}) is None


def test_execution_lock_is_reentrant():
    with execution_lock():
        with execution_lock():
            pass


def test_confirmed_canceled_exit_retries_remaining_shares(tmp_path):
    broker=gateway(tmp_path)
    broker.is_market_open=Mock(return_value=True)
    broker.by_client_id.side_effect=[order(id='canceled-exit',side='sell',status='canceled'),None,None]
    broker.list_orders=Mock(return_value=[])
    broker.cancel_orders_for_symbol=Mock(return_value=True)
    broker.get_positions=Mock(return_value=[position(qty=17)])
    broker._request.return_value=order(side='sell',qty='17')
    broker.close_position('AAPL')
    payload=broker._request.call_args.kwargs['payload']
    assert payload['qty']=='17'
    assert payload['client_order_id']==intent_id('AAPL','exit','canceled-exit')


def test_unknown_exit_never_gets_new_retry_id(tmp_path):
    broker=gateway(tmp_path)
    broker.is_market_open=Mock(return_value=True)
    broker.intents.prepare(intent_id('AAPL','exit'),{'symbol':'AAPL'})
    assert broker.close_position('AAPL') is None
    broker._request.assert_not_called()


def test_stale_unfilled_entry_is_canceled_without_position(tmp_path):
    broker=fake_broker(tmp_path)
    broker.list_orders.side_effect=[[order(created_at='2020-01-01T14:30:00Z',
                                           client_order_id=intent_id('AAPL','buy'))],[]]
    broker.cancel_orders_for_symbol.return_value=True
    ex.TradeExecutor(broker).check_exits()
    broker.cancel_orders_for_symbol.assert_called_once_with('AAPL')


def test_earnings_blocks_entries_but_retains_fresh_sell(monkeypatch):
    from strategy.scanner import MarketScanner
    scanner=MarketScanner.__new__(MarketScanner)
    scanner.expected_session='2026-09-11'
    frame=pd.DataFrame({'timestamp':['2026-09-11'],'sell':[True]})
    monkeypatch.setattr('strategy.scanner.is_near_earnings',lambda *args:True)
    monkeypatch.setattr(Config,'USE_EARNINGS_FILTER',True)
    assert not scanner._entry_allowed('AAPL',frame)
    assert scanner._fresh_signal(frame.iloc[-1],frame)
    scanner.expected_session='2026-09-14'
    assert not scanner._fresh_signal(frame.iloc[-1],frame)


def test_sector_runs_when_stock_entries_already_completed(tmp_path,monkeypatch):
    import main
    monkeypatch.setattr(main,'STATE_FILE',ex.STATE_FILE)
    save_state(ex.STATE_FILE,{'__stock_entries_date__':trading_date()})
    broker=fake_broker(tmp_path)
    scanner=Mock()
    scanner.scan_all_momentum.return_value=(pd.DataFrame(),'TRENDING_UP')
    scanner.scan_all.return_value=pd.DataFrame()
    stocks=Mock()
    sectors=Mock()
    monkeypatch.setattr(Config,'validate',lambda:True)
    monkeypatch.setattr(main,'BrokerConnection',lambda:broker)
    monkeypatch.setattr(main,'TradeExecutor',lambda _:stocks)
    monkeypatch.setattr(main,'SectorRotationExecutor',lambda _:sectors)
    monkeypatch.setattr(main,'DataPipeline',Mock())
    monkeypatch.setattr(main,'MarketScanner',lambda **kwargs:scanner)
    assert main.run()
    sectors.rebalance.assert_called_once()
    stocks.execute_best.assert_not_called()


def test_incremental_download_refreshes_previously_partial_tail(monkeypatch):
    from data.pipeline import DataPipeline
    pipeline=DataPipeline.__new__(DataPipeline)
    today=datetime.datetime.now().date()
    pipeline._get_stored_range=Mock(return_value=(str(today-datetime.timedelta(days=2000)),str(today)))
    pipeline._fetch_range=Mock(return_value=1)
    pipeline.download_symbol('AAPL')
    assert pipeline._fetch_range.call_args.args[1].date()==today-datetime.timedelta(days=7)


def test_backtest_sector_ranking_excludes_recent_month_and_future():
    from backtest.engine import BacktestEngine
    engine=BacktestEngine.__new__(BacktestEngine)
    dates=pd.date_range('2020-01-01',periods=301)
    close=pd.Series([100.]*301,index=dates)
    close.iloc[-22:]=200.
    engine._etf_close={'XLK':close}
    assert engine._rank_sectors_asof(dates[-1])==[('XLK',0.)]


def test_process_lock_excludes_another_process(tmp_path):
    import subprocess
    import sys
    source=('from pathlib import Path\n'
            'from config.settings import Config\n'
            f'Config.DATA_DIR=Path({str(tmp_path)!r})\n'
            'from utils.execution import execution_lock\n'
            'try:\n'
            '    with execution_lock(): pass\n'
            'except OSError:\n'
            '    raise SystemExit(23)\n')
    with execution_lock():
        result=subprocess.run([sys.executable,'-c',source],capture_output=True,timeout=15)
    assert result.returncode==23,result.stderr.decode()
    result=subprocess.run([sys.executable,'-c',source],capture_output=True,timeout=15)
    assert result.returncode==0,result.stderr.decode()


def test_foreign_partial_entry_is_never_canceled(tmp_path):
    broker=fake_broker(tmp_path)
    broker.list_orders.return_value=[order(filled_qty='2',status='partially_filled',
        client_order_id='405e82d4-7f3a-4c1e-9a55-000000000000',created_at='2020-01-01T14:30:00Z')]
    ex.TradeExecutor(broker).check_exits()
    broker.cancel_orders_for_symbol.assert_not_called()


def test_own_partial_entry_is_still_canceled(tmp_path):
    broker=fake_broker(tmp_path)
    broker.list_orders.side_effect=[[order(filled_qty='2',status='partially_filled',
        client_order_id=intent_id('AAPL','buy'))],[]]
    broker.cancel_orders_for_symbol.return_value=True
    ex.TradeExecutor(broker).check_exits()
    broker.cancel_orders_for_symbol.assert_called_once_with('AAPL')


def test_foreign_position_adopted_without_signal_exit(tmp_path):
    broker=fake_broker(tmp_path)
    broker.get_positions.return_value=[position('MS',49,100)]
    broker.list_orders.return_value=[order('MS',qty='49',filled_qty='49',status='filled',
        client_order_id='dab1e1cb-3eb6-4ffa-ab7c-68bfa700a9e7',filled_at=trading_date()+'T13:31:00Z')]
    ranked={'momentum':pd.DataFrame([dict(symbol='MS',direction='SELL')])}
    ex.TradeExecutor(broker).check_exits(ranked)
    state=load_state(ex.STATE_FILE)['MS']
    assert state['strategy']=='unknown' and state['stop_price']==94.0
    broker.close_position.assert_not_called()
    assert broker.ensure_stop.call_args.args[1:3]==(49,94.0)


def test_legacy_recovered_momentum_label_skips_signal_exit(tmp_path):
    broker=fake_broker(tmp_path)
    broker.get_positions.return_value=[position('KO',70,100)]
    save_state(ex.STATE_FILE,{'KO':dict(entry_date=trading_date(),entry_price=100,stop_price=90,
        target_price=0,high_water_mark=100,strategy='momentum',recovered=True)})
    ranked={'momentum':pd.DataFrame([dict(symbol='KO',direction='SELL')])}
    ex.TradeExecutor(broker).check_exits(ranked)
    broker.close_position.assert_not_called()
