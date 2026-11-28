"""Sector rankings and a fill-aware rotation executor."""
import datetime
import sqlite3
import pandas as pd
from config.settings import Config
from utils.logger import logger
from utils.execution import serialized, load_state, save_state, trading_date, intent_id
from utils.broker import TERMINAL

SECTOR_ETFS = Config.SECTOR_ETF_SYMBOLS
SECTOR_NAMES = dict(zip(SECTOR_ETFS, ['Technology','Financials','Energy','Healthcare',
    'Industrials','Consumer Discretionary','Consumer Staples','Materials','Real Estate',
    'Communication','Utilities']))
LOOKBACK_3M, LOOKBACK_6M, LOOKBACK_12M, SKIP_DAYS = 63, 126, 252, 21
TOP_N = 3


def _load_etf(symbol, db_path):
    with sqlite3.connect(db_path) as conn:
        df = pd.read_sql_query('SELECT timestamp,close FROM ohlcv WHERE symbol=? ORDER BY timestamp',
                               conn, params=(symbol,))
    if df.empty:
        return None
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df.set_index('timestamp')['close']


def sector_momentum(prices, lookback):
    return float(prices.iloc[-(SKIP_DAYS+1)] / prices.iloc[-(lookback+SKIP_DAYS+1)] - 1)


def rank_sectors(db_path=None, expected_session=None):
    rows = []
    for symbol in SECTOR_ETFS:
        prices = _load_etf(symbol, db_path or Config.DB_PATH)
        if prices is None:
            continue
        # Trading uses finalized prior-session bars only.
        prices = prices[prices.index.date < datetime.date.fromisoformat(trading_date())]
        if len(prices) < LOOKBACK_12M+SKIP_DAYS+1:
            continue
        if expected_session and prices.index[-1].date().isoformat() != expected_session:
            return pd.DataFrame()  # Do not rank a mixture of stale and fresh sectors.
        m3, m6, m12 = [sector_momentum(prices, n) for n in (LOOKBACK_3M,LOOKBACK_6M,LOOKBACK_12M)]
        rows.append(dict(symbol=symbol, sector=SECTOR_NAMES[symbol], price=float(prices.iloc[-1]),
                         mom_3m=m3*100, mom_6m=m6*100, mom_12m=m12*100, composite=(m3+m6)*50))
    if len(rows) != len(SECTOR_ETFS):
        return pd.DataFrame()
    df = pd.DataFrame(rows).sort_values(['composite','symbol'], ascending=[False,True]).reset_index(drop=True)
    df.index += 1
    return df


def top_sectors(n=TOP_N, db_path=None):
    ranked = rank_sectors(db_path)
    return [] if ranked.empty else ranked.head(n)['symbol'].tolist()


class SectorRotationExecutor:
    ALLOCATION_PCT, TOP_N, REBALANCE_DAYS = .15, 3, 25

    def __init__(self, broker=None):
        from strategy.executor import TradeExecutor
        self.executor = TradeExecutor(broker=broker)
        self.broker = self.executor.broker

    @serialized
    def rebalance(self):
        if not self.broker.is_market_open():
            return []
        from strategy.executor import STATE_FILE
        state = load_state(STATE_FILE)
        last = state.get('__sector_rebalance__')
        today = datetime.date.fromisoformat(trading_date())
        if last and (today-datetime.date.fromisoformat(last)).days < self.REBALANCE_DAYS:
            return []
        ranked = rank_sectors(expected_session=self.broker.previous_session())
        if ranked.empty:
            return []
        if Config.SECTOR_ABS_FILTER:
            ranked = ranked[ranked['composite'] > 0]
        targets = ranked.head(self.TOP_N)['symbol'].tolist()
        positions = self.broker.get_positions()
        dropped = [p['symbol'] for p in positions if p['symbol'] in SECTOR_ETFS and p['symbol'] not in targets]
        orders = []
        for symbol in dropped:
            order = self.broker.close_position(symbol)
            if order:
                orders.append(order)
        if dropped:
            return orders  # Sale proceeds must be confirmed before spending them.
        budget = self.executor.entry_budget()
        if budget.blocked:
            logger.warning('Sector entries blocked by portfolio risk/reconciliation checks')
            return orders
        complete = True
        for symbol in targets:
            if symbol in budget.held:
                continue
            price = self.broker.get_latest_price(symbol)
            if not price:
                complete = False
                continue
            limit = round(price*(1+Config.ENTRY_LIMIT_BUFFER), 2)
            qty = int(budget.equity*self.ALLOCATION_PCT/limit)
            if not budget.permits(symbol, qty, limit):
                complete = False
                continue
            state = load_state(STATE_FILE)
            state[symbol] = dict(entry_date=trading_date(), entry_price=limit,
                high_water_mark=price, strategy='sector', is_sector_etf=True,
                client_order_id=intent_id(symbol, 'buy'), entry_pending=True)
            save_state(STATE_FILE, state)
            order = self.broker.place_entry_order(symbol, qty, limit)
            if order is None:
                return orders
            budget.reserve(symbol, qty, limit)
            orders.append(order)
        confirmed = {p['symbol'] for p in self.broker.get_positions()}
        active_buys = [o for o in self.broker.list_orders() if o['symbol'] in SECTOR_ETFS
                       and o['side']=='buy' and o['status'] not in TERMINAL]
        if complete and set(targets).issubset(confirmed) and not active_buys:
            state = load_state(STATE_FILE)
            state['__sector_rebalance__'] = trading_date()
            save_state(STATE_FILE, state)
        return orders
