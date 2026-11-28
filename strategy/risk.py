"""Shared cash/exposure rules for stocks and ETFs; no broker mutations."""
import math
from collections import defaultdict
from config.settings import Config
from utils.broker import TERMINAL
from utils.execution import trading_date

ETF_GROUPS = {'XLK':'Tech', 'XLC':'Tech', 'XLF':'Finance', 'XLE':'Energy',
              'XLV':'Healthcare', 'XLI':'Industrial', 'XLY':'Consumer',
              'XLP':'Consumer', 'XLB':'Materials', 'XLRE':'REIT', 'XLU':'Utilities'}


def sector(symbol):
    return ETF_GROUPS.get(symbol, Config.SECTOR_MAP.get(symbol, 'Other'))


def stop_coverage(orders, symbol):
    return sum(max(0, float(o['qty']) - float(o.get('filled_qty') or 0))
               for o in orders if o['symbol'] == symbol and o['side'] == 'sell'
               and o['type'] in {'stop', 'stop_limit', 'trailing_stop'}
               and o['status'] not in TERMINAL)


class RiskBudget:
    def __init__(self, account, positions, orders):
        self.equity = float(account['portfolio_value'])
        self.cash = float(account['cash'])
        if not all(math.isfinite(x) for x in (self.equity, self.cash)) or self.equity <= 0:
            raise ValueError('Invalid account equity/cash')
        self.exposure = defaultdict(float)
        self.held = set()
        self.blocked = not Config.NEW_ENTRIES_ENABLED
        for p in positions:
            qty, value = float(p['qty']), float(p['market_value'])
            if not math.isfinite(qty) or not math.isfinite(value) or qty <= 0:
                self.blocked = True
            self.exposure[p['symbol']] += abs(value)
            self.held.add(p['symbol'])
            if p['symbol'] not in Config.SECTOR_ETF_SYMBOLS and stop_coverage(orders, p['symbol']) + 1e-8 < qty:
                self.blocked = True
        for o in orders:
            if o['side'] == 'buy' and str(o.get('created_at', ''))[:10] == trading_date():
                self.held.add(o['symbol'])
            if o['side'] != 'buy' or o['status'] in TERMINAL:
                continue
            self.held.add(o['symbol'])
            remaining = max(0, float(o['qty']) - float(o.get('filled_qty') or 0))
            price = float(o.get('limit_price') or 0)
            if price <= 0 or not math.isfinite(price):
                # Unbounded pending legacy market buys cannot be safely reserved.
                self.blocked = True
                continue
            cost = remaining * price
            self.cash -= cost
            self.exposure[o['symbol']] += cost
        self.groups = defaultdict(float)
        self.counts = defaultdict(int)
        self.sleeves = defaultdict(float)
        for symbol, value in self.exposure.items():
            group = sector(symbol)
            self.groups[group] += value
            if symbol not in Config.SECTOR_ETF_SYMBOLS:
                self.counts[group] += 1
            sleeve = 'sector' if symbol in Config.SECTOR_ETF_SYMBOLS else 'stock'
            self.sleeves[sleeve] += value
            cap = .15 if sleeve == 'sector' else Config.MAX_POSITION_SIZE
            if value > self.equity * cap + .01:
                self.blocked = True
        if any(v > self.equity * Config.MAX_SECTOR_EXPOSURE + .01 for v in self.groups.values()):
            self.blocked = True

    def permits(self, symbol, qty, limit_price):
        if self.blocked or symbol in self.held or qty <= 0:
            return False
        if not math.isfinite(limit_price) or limit_price <= 0:
            return False
        cost = qty * limit_price
        sleeve = 'sector' if symbol in Config.SECTOR_ETF_SYMBOLS else 'stock'
        cap = .15 if sleeve == 'sector' else Config.MAX_POSITION_SIZE
        sleeve_cap = Config.SECTOR_SLEEVE_CAP if sleeve == 'sector' else Config.STOCK_SLEEVE_CAP
        return (cost <= self.cash - Config.MIN_CASH_BUFFER
                and cost <= self.equity * cap
                and cost + self.groups[sector(symbol)] <= self.equity * Config.MAX_SECTOR_EXPOSURE
                and cost + self.sleeves[sleeve] <= self.equity * sleeve_cap
                and (sleeve == 'sector' or self.counts[sector(symbol)] < Config.MAX_POSITIONS_PER_SECTOR))

    def reserve(self, symbol, qty, price):
        # Reserve immediately on submission, even before fills become visible.
        cost = qty * price
        self.cash -= cost
        self.held.add(symbol)
        self.exposure[symbol] += cost
        self.groups[sector(symbol)] += cost
        sleeve = 'sector' if symbol in Config.SECTOR_ETF_SYMBOLS else 'stock'
        self.sleeves[sleeve] += cost
        if sleeve == 'stock':
            self.counts[sector(symbol)] += 1
