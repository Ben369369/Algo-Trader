"""Broker gateway: bounded requests, durable intents and acknowledged exits."""
import datetime
import math
import time
from urllib.parse import quote
import requests
from config.settings import Config
from utils.logger import logger
from utils.execution import IntentStore, intent_id, serialized

TERMINAL = {'filled', 'canceled', 'expired', 'rejected', 'replaced'}


class BrokerError(RuntimeError):
    def __init__(self, status):
        super().__init__(f'Broker request failed (HTTP {status})')
        self.status = status


def flatten_orders(rows):
    result = {}
    def visit(order):
        result[order['id']] = order
        for leg in order.get('legs') or []:
            visit(leg)
    for row in rows:
        visit(row)
    return list(result.values())


class BrokerConnection:
    def __init__(self):
        self.session = requests.Session()  # No automatic POST retries.
        self.session.headers.update({'APCA-API-KEY-ID': Config.ALPACA_API_KEY,
                                     'APCA-API-SECRET-KEY': Config.ALPACA_SECRET_KEY})
        self.intents = IntentStore()
        self.get_account()
        logger.info(f'Connected to Alpaca [{Config.ALPACA_MODE.upper()}]')

    def _request(self, method, path, *, params=None, payload=None, data=False):
        base = Config.alpaca_data_url() if data else Config.alpaca_base_url()
        response = self.session.request(method, base + path, params=params, json=payload,
                                        timeout=(5, 20), allow_redirects=False)
        if not 200 <= response.status_code < 300:
            raise BrokerError(response.status_code)
        return response.json() if response.content else None

    def get_account(self):
        acc = self._request('GET', '/v2/account')
        return {'status': acc['status'], 'portfolio_value': float(acc['equity']),
                'cash': float(acc['cash']), 'buying_power': float(acc['buying_power']),
                'pnl_today': float(acc['equity']) - float(acc['last_equity'])}

    def get_positions(self):
        return [{**p, 'qty': float(p['qty']), 'avg_entry_price': float(p['avg_entry_price']),
                 'market_value': float(p['market_value']),
                 'unrealized_pl': float(p['unrealized_pl']),
                 'unrealized_plpc': float(p['unrealized_plpc'])}
                for p in self._request('GET', '/v2/positions')]

    def list_orders(self, status='all'):
        rows, seen = [], set()
        params = dict(status=status, limit=500, direction='desc', nested='true')
        for _ in range(100):
            page = self._request('GET', '/v2/orders', params=params)
            if not page:
                return flatten_orders(rows)
            if page[-1]['id'] in seen:
                raise RuntimeError('Order pagination did not advance')
            rows.extend(page)
            seen.update(o['id'] for o in page)
            if len(page) < 500:
                return flatten_orders(rows)
            params['before_order_id'] = page[-1]['id']
        raise RuntimeError('Order pagination limit exceeded')

    def get_order(self, order_id):
        return self._request('GET', '/v2/orders/' + quote(order_id, safe=''))

    def by_client_id(self, client_id):
        try:
            return self._request('GET', '/v2/orders:by_client_order_id',
                                 params={'client_order_id': client_id})
        except BrokerError as exc:
            if exc.status == 404:
                return None
            raise

    def reconcile_intents(self):
        for cid in self.intents.unresolved():
            order = self.by_client_id(cid)
            if order:
                self.intents.record(cid, 'acknowledged', order)
        return not self.intents.unresolved()

    @serialized
    def _submit(self, payload, client_id):
        existing = self.by_client_id(client_id)
        local = self.intents.get(client_id)
        if existing:
            if local:
                self.intents.record(client_id, 'acknowledged', existing)
            return existing
        if local:
            logger.error(f'Intent {client_id} already attempted; awaiting reconciliation')
            return None
        payload = {**payload, 'client_order_id': client_id}
        self.intents.prepare(client_id, payload)
        try:
            order = self._request('POST', '/v2/orders', payload=payload)
        except Exception as exc:
            logger.error(f'Order {client_id}: {type(exc).__name__}; checking broker state')
            try:
                order = self.by_client_id(client_id)
            except Exception:
                order = None
            if order:
                self.intents.record(client_id, 'acknowledged', order)
                return order
            if isinstance(exc, BrokerError) and exc.status in {400, 401, 403, 422}:
                self.intents.record(client_id, 'rejected')
            return None
        self.intents.record(client_id, 'acknowledged', order)
        logger.info(f"Order acknowledged: {order['id']} | {order['symbol']} | "
                    f"{order['side']} {order['qty']} | client={client_id} | status={order['status']}")
        return order

    def place_bracket_order(self, symbol, qty, side, stop_price, take_profit_price,
                            limit_price=None):
        if side != 'buy' or qty <= 0 or not limit_price:
            raise ValueError('Entries require a positive quantity and a bounded buy limit')
        if not all(math.isfinite(x) for x in [qty, stop_price, take_profit_price, limit_price]):
            raise ValueError('Nonfinite entry parameters')
        if not 0 < stop_price < limit_price < take_profit_price:
            raise ValueError('Invalid bracket levels')
        return self._submit(dict(symbol=symbol, qty=str(qty), side='buy', type='limit',
                                 limit_price=round(limit_price, 2), time_in_force='gtc',
                                 order_class='bracket', stop_loss={'stop_price':round(stop_price, 2)},
                                 take_profit={'limit_price':round(take_profit_price, 2)}),
                            intent_id(symbol, 'buy'))

    def place_entry_order(self, symbol, qty, limit_price):
        if qty <= 0 or not math.isfinite(limit_price) or limit_price <= 0:
            raise ValueError('Invalid ETF entry')
        return self._submit(dict(symbol=symbol, qty=str(qty), side='buy', type='limit',
                                 limit_price=round(limit_price, 2), time_in_force='day'),
                            intent_id(symbol, 'buy'))

    def place_market_order(self, symbol, qty, side, note=''):
        if side != 'sell' or qty <= 0:
            raise ValueError('Market buys are disabled; use the risk-managed entry path')
        return self._submit(dict(symbol=symbol, qty=str(qty), side=side,
                                 type='market', time_in_force='day'), intent_id(symbol, 'exit'))

    def cancel_orders_for_symbol(self, symbol):
        orders = [o for o in self.list_orders() if o['symbol'] == symbol and o['status'] not in TERMINAL]
        for order in orders:
            try:
                self._request('DELETE', '/v2/orders/' + order['id'])
            except BrokerError as exc:
                if exc.status not in {404, 422}:
                    raise
        for _ in range(6):
            if all(self.get_order(o['id'])['status'] in TERMINAL for o in orders):
                return True
            time.sleep(.5)
        logger.error(f'{symbol}: cancellation not confirmed; no replacement exit submitted')
        return False

    @serialized
    def close_position(self, symbol):
        if not self.is_market_open():
            return None
        cid = intent_id(symbol, 'exit')
        # Replacement IDs require confirmed terminal status, never a timeout.
        for attempt in range(4):
            existing = self.by_client_id(cid)
            if not existing:
                if self.intents.get(cid):
                    return None
                break
            if existing['status'] not in {'canceled', 'expired', 'rejected'}:
                return existing
            cid = intent_id(symbol, 'exit', existing['id'])
        else:
            logger.error(f'{symbol}: confirmed exit retry limit reached; review required')
            return None
        if any(o['symbol'] == symbol and o['side'] == 'sell' and o['type'] == 'market'
               and o['status'] not in TERMINAL for o in self.list_orders()):
            return None
        if not self.cancel_orders_for_symbol(symbol):
            return None
        position = next((p for p in self.get_positions() if p['symbol'] == symbol), None)
        if not position:
            return None
        if position['qty'] <= 0:
            raise ValueError('Unexpected short position; refusing a long-only exit')
        return self._submit(dict(symbol=symbol, qty=str(position['qty']), side='sell',
                                 type='market', time_in_force='day'), cid)

    def ensure_stop(self, symbol, qty, stop_price, episode):
        if not self.is_market_open() or qty <= 0:
            return None
        live = self.get_latest_price(symbol)
        if not live or not math.isfinite(stop_price) or not 0 < stop_price < live:
            logger.error(f'{symbol}: cannot attach stop at/above market; evaluate exit first')
            return None
        return self._submit(dict(symbol=symbol, qty=str(qty), side='sell', type='stop',
                                 stop_price=round(stop_price, 2), time_in_force='gtc'),
                            intent_id(symbol, 'protect', episode))

    def get_latest_price(self, symbol):
        trade = self._request('GET', f'/v2/stocks/{quote(symbol, safe="")}/trades/latest', data=True)['trade']
        timestamp = datetime.datetime.fromisoformat(trade['t'].replace('Z', '+00:00'))
        age = (datetime.datetime.now(datetime.timezone.utc) - timestamp).total_seconds()
        price = float(trade['p'])
        return price if math.isfinite(price) and price > 0 and -5 <= age <= 120 else None

    def is_market_open(self):
        return self._request('GET', '/v2/clock')['is_open']

    def next_market_open(self):
        return self._request('GET', '/v2/clock')['next_open']

    def historical_peak(self):
        history = self._request('GET', '/v2/account/portfolio/history',
                                params={'period':'1A', 'timeframe':'1D'})
        values = [float(x) for x in history['equity'] if x is not None and float(x) > 0]
        if not values or not all(math.isfinite(x) for x in values):
            raise ValueError('Cannot initialize portfolio peak from broker history')
        return max(values)

    def previous_session(self):
        from utils.execution import trading_date
        today = datetime.date.fromisoformat(trading_date())
        rows = self._request('GET', '/v2/calendar', params={
            'start': str(today-datetime.timedelta(days=14)),
            'end': str(today-datetime.timedelta(days=1))})
        if not rows:
            raise ValueError('Previous trading session unavailable')
        return rows[-1]['date']
