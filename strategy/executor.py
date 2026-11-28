import datetime
import math
import sqlite3
import numpy as np
from config.settings import Config
from utils.logger import logger
from utils.broker import BrokerConnection, TERMINAL, flatten_orders
from utils.execution import load_state, save_state, serialized, trading_date, intent_id, is_own_order
from strategy.sizer import PositionSizer
from strategy.risk import RiskBudget, stop_coverage

STATE_FILE = Config.DATA_DIR / 'positions_state.json'


def _spy_realized_vol(lookback=15):
    """None means unknown, never zero risk. Caller must block new entries."""
    try:
        with sqlite3.connect(Config.DB_PATH) as conn:
            rows = conn.execute('SELECT close FROM ohlcv WHERE symbol=? AND substr(timestamp,1,10) < ? '
                                'ORDER BY timestamp DESC LIMIT ?', ('SPY', trading_date(), lookback + 1)).fetchall()
        closes = np.array([r[0] for r in rows], dtype=float)[::-1]
        if len(closes) != lookback + 1 or not np.isfinite(closes).all() or (closes <= 0).any():
            return None
        return float(np.diff(np.log(closes)).std() * np.sqrt(252))
    except (sqlite3.Error, ValueError, TypeError):
        logger.error('SPY volatility unavailable; new entries blocked')
        return None


def _strategy_params(strategy):
    mr = strategy == 'mean_reversion'
    return {'take_profit_pct': Config.MR_TAKE_PROFIT_PCT if mr else Config.MOM_TAKE_PROFIT_PCT,
            'max_hold_days': Config.MR_MAX_HOLD_DAYS if mr else Config.MOM_MAX_HOLD_DAYS,
            'trail_stop_pct': Config.MR_TRAIL_STOP_PCT if mr else Config.MOM_TRAIL_STOP_PCT}


class TradeExecutor:
    def __init__(self, broker=None):
        self.broker = broker or BrokerConnection()
        self._state = load_state(STATE_FILE)

    def _save_state(self):
        save_state(STATE_FILE, self._state)

    def refresh(self):
        self._state = load_state(STATE_FILE)
        self.orders = self.broker.list_orders()
        # Include locally acknowledged orders not yet visible in list_orders.
        listed = {o['id'] for o in self.orders}
        self.orders += [o for o in flatten_orders(self.broker.intents.acknowledged()) if o['id'] not in listed]
        self.positions = self.broker.get_positions()
        held = {p['symbol'] for p in self.positions}
        pending = {o['symbol'] for o in self.orders if o['status'] not in TERMINAL}
        for symbol in list(self._state):
            if not symbol.startswith('__') and symbol not in held | pending:
                del self._state[symbol]
        for position in self.positions:
            symbol = position['symbol']
            if self._state.get(symbol, {}).get('entry_pending'):
                state = self._state[symbol]
                entry = next((o for o in self.orders if o.get('client_order_id') == state.get('client_order_id')
                              and float(o.get('filled_qty') or 0) > 0), None)
                if entry:
                    # A partial fill already has a holding age; do not reset on restart.
                    state['entry_date'] = (entry.get('filled_at') or entry['created_at'])[:10]
                    state['entry_price'] = position['avg_entry_price']
                    state['entry_order_id'] = entry['id']
            if symbol not in self._state:
                # Recover entry age from broker order fills, never invent today's date.
                net, start = 0.0, None
                for order in sorted([o for o in self.orders if o['symbol'] == symbol and float(o.get('filled_qty') or 0) > 0],
                                    key=lambda o:o.get('filled_at') or o['created_at']):
                    if order['side'] == 'buy' and net <= 1e-8:
                        start = order
                    net += float(order['filled_qty']) * (1 if order['side'] == 'buy' else -1)
                if start is None or abs(net - position['qty']) > 1e-6:
                    logger.error(f'{symbol}: cannot reconcile entry history; metadata needs review')
                    continue
                is_etf = symbol in Config.SECTOR_ETF_SYMBOLS
                stop_orders = [o for o in self.orders if o['symbol']==symbol and o.get('stop_price') and o['status'] not in TERMINAL]
                # Never leave an adopted stock without a protective level.
                stop = max((float(o['stop_price']) for o in stop_orders),
                           default=round(position['avg_entry_price']*(1-Config.RECOVERED_STOP_PCT), 2))
                # A foreign entry's strategy is unknown: 'unknown' disables signal exits
                # while momentum-style trail/time exits still apply.
                strategy = 'sector' if is_etf else ('momentum' if is_own_order(start) else 'unknown')
                if not is_own_order(start):
                    logger.error(f'{symbol}: position opened by another process (client={start.get("client_order_id")}); '
                                 'adopting with protective exits only')
                self._state[symbol] = dict(entry_date=(start.get('filled_at') or start['created_at'])[:10],
                    entry_price=position['avg_entry_price'], high_water_mark=position['avg_entry_price'],
                    stop_price=stop, target_price=0, strategy=strategy,
                    is_sector_etf=is_etf, recovered=True, entry_order_id=start['id'])
        self._save_state()

    def update_peak(self):
        account = self.broker.get_account()
        equity = account['portfolio_value']
        if not math.isfinite(equity) or equity <= 0:
            raise ValueError('Invalid equity')
        prior = self._state.get('__portfolio_peak__')
        if prior is None:
            prior = self.broker.historical_peak()
        if not math.isfinite(prior) or prior <= 0:
            raise ValueError('Invalid saved portfolio peak')
        peak = max(prior, equity)
        self._state['__portfolio_peak__'] = peak
        self._state['__drawdown__'] = max(0, (peak-equity)/peak)
        self._save_state()
        return account

    def entry_budget(self):
        self.refresh()
        account = self.update_peak()
        budget = RiskBudget(account, self.positions, self.orders)
        vol = _spy_realized_vol()
        with sqlite3.connect(Config.DB_PATH) as conn:
            row = conn.execute("SELECT MAX(substr(timestamp,1,10)) FROM ohlcv WHERE symbol='SPY' "
                               "AND substr(timestamp,1,10) < ?", (trading_date(),)).fetchone()
        fresh_spy = row and row[0] == self.broker.previous_session()
        if (not self.broker.reconcile_intents() or vol is None or vol > Config.VIX_THRESHOLD
                or not fresh_spy
                or self._state['__drawdown__'] >= Config.MAX_DRAWDOWN_LIMIT
                or any(p['symbol'] not in self._state for p in self.positions)):
            budget.blocked = True
        return budget

    @serialized
    def execute_best(self, ranked_df, max_entries=5, strategy='momentum'):
        if ranked_df is None or ranked_df.empty or not self.broker.is_market_open():
            return []
        budget = self.entry_budget()
        if budget.blocked:
            logger.warning('New stock entries blocked by portfolio risk/reconciliation checks')
            return []
        placed = []
        for _, row in ranked_df[ranked_df['direction']=='BUY'].drop_duplicates('symbol').iterrows():
            if len(placed) >= max_entries:
                break
            symbol = row['symbol']
            price = self.broker.get_latest_price(symbol)
            if not price:
                continue
            limit = round(price * (1 + Config.ENTRY_LIMIT_BUFFER), 2)
            atr = float(row.get('atr', 0))
            if not math.isfinite(atr) or atr <= 0:
                continue
            qty = PositionSizer.calculate(budget.equity, limit, risk_pct=Config.MAX_RISK_PER_TRADE,
                                          atr=atr, atr_multiplier=Config.ATR_STOP_MULT)
            if not budget.permits(symbol, qty, limit):
                continue
            stop = PositionSizer.stop_price(limit, atr=atr, atr_multiplier=Config.ATR_STOP_MULT)
            target = round(limit*(1+_strategy_params(strategy)['take_profit_pct']), 2)
            # Persist metadata before submit so a crash cannot lose strategy/stop rules.
            self._state[symbol] = dict(entry_date=trading_date(), entry_price=limit,
                stop_price=stop, target_price=target, high_water_mark=price, strategy=strategy,
                client_order_id=intent_id(symbol, 'buy'), entry_pending=True)
            self._save_state()
            order = self.broker.place_bracket_order(symbol, qty, 'buy', stop, target, limit_price=limit)
            if order is None:
                break  # Unknown outcome: no more capital committed in this batch.
            budget.reserve(symbol, qty, limit)
            placed.append(order)
        return placed

    @serialized
    def check_exits(self, ranked_by_strategy=None):
        if not self.broker.is_market_open():
            return
        self.refresh()
        canceled = False
        for order in self.orders:
            if order['side'] == 'buy' and order['status'] not in TERMINAL:
                if not is_own_order(order):
                    # Canceling another process's entry also cancels its stop/target legs.
                    logger.error(f"FOREIGN ORDER: {order['symbol']} buy {order['qty']} "
                                 f"id={order['id']} client={order.get('client_order_id')}; "
                                 'another process is trading this account')
                    continue
                created = datetime.datetime.fromisoformat(order['created_at'].replace('Z', '+00:00'))
                if (float(order.get('filled_qty') or 0) > 0 or
                        (datetime.datetime.now(datetime.timezone.utc)-created).total_seconds() >= Config.ENTRY_ORDER_TTL_SECONDS):
                    canceled = self.broker.cancel_orders_for_symbol(order['symbol']) or canceled
        if canceled:
            self.refresh()
        # Risk-data outages must not disable already-known price/time exits.
        try:
            self.update_peak()
        except Exception as exc:
            logger.error(f'Peak update unavailable: {type(exc).__name__}; exits remain enabled')
        ranked_by_strategy = ranked_by_strategy or {}
        today = datetime.date.fromisoformat(trading_date())
        for position in self.positions:
            symbol = position['symbol']
            try:
                self._check_position(position, ranked_by_strategy, today)
            except Exception as exc:
                logger.exception(f'{symbol}: exit/protection check failed: {type(exc).__name__}')

    def _check_position(self, position, ranked_by_strategy, today):
        symbol = position['symbol']
        state = self._state.get(symbol)
        if not state:
            return
        active = [o for o in self.orders if o['symbol']==symbol and o['status'] not in TERMINAL]
        pending_buys = [o for o in active if o['side']=='buy']
        for order in (o for o in pending_buys if is_own_order(o)):
            created = datetime.datetime.fromisoformat(order['created_at'].replace('Z', '+00:00'))
            if (datetime.datetime.now(datetime.timezone.utc)-created).total_seconds() >= Config.ENTRY_ORDER_TTL_SECONDS:
                self.broker.cancel_orders_for_symbol(symbol)
                return  # Next monitor tick sees confirmed fills/cancellations.
        if pending_buys or any(o['side']=='sell' and o['type']=='market' for o in active):
            return
        price = self.broker.get_latest_price(symbol)
        if not price:
            logger.warning(f'{symbol}: fresh price unavailable')
            return
        state['entry_pending'] = False
        state['high_water_mark'] = max(state.get('high_water_mark', price), price)
        self._save_state()
        is_etf = symbol in Config.SECTOR_ETF_SYMBOLS
        params = _strategy_params(state.get('strategy', 'momentum'))
        reason = None
        trail = Config.SECTOR_TRAIL_PCT if is_etf else params['trail_stop_pct']
        if not is_etf:
            if state.get('stop_price', 0) and price <= state['stop_price']:
                reason = 'soft stop'
            elif state.get('target_price', 0) and price >= state['target_price']:
                reason = 'take profit'
            elif (today-datetime.date.fromisoformat(state['entry_date'])).days >= params['max_hold_days']:
                reason = 'time exit'
            # Legacy adoptions labeled 'momentum' before this fix have no known strategy either.
            frame = None if state.get('recovered') else ranked_by_strategy.get(state.get('strategy','momentum'))
            if frame is not None and not frame.empty:
                match = frame[frame['symbol']==symbol]
                if not match.empty and match.iloc[0]['direction']=='SELL':
                    reason = reason or 'signal exit'
        if trail > 0 and price <= state['high_water_mark']*(1-trail):
            reason = reason or 'trailing stop'
        if reason:
            logger.info(f'{symbol}: {reason}; requesting reconciled exit')
            self.broker.close_position(symbol)
            return  # Keep metadata until broker confirms flat.
        if not is_etf:
            uncovered = position['qty'] - stop_coverage(self.orders, symbol)
            if uncovered > 1e-8:
                episode = f"{state['entry_date']}:{position['qty']}"
                self.broker.ensure_stop(symbol, uncovered, state.get('stop_price', 0), episode)

    def _pyramid(self, *args, **kwargs):
        raise RuntimeError('Pyramiding is disabled pending validated sizing and protection')

    def _exit_position(self, symbol, position, reason):
        return self.broker.close_position(symbol)
