"""Paper-account deployment preflight. Sends GET requests only; never trades."""
import json
from config.settings import Config
from utils.broker import BrokerConnection
from utils.execution import load_state
from strategy.risk import RiskBudget, stop_coverage


def main():
    if Config.ALPACA_MODE != 'paper' or not Config.validate():
        raise SystemExit('Preflight requires valid PAPER configuration')
    state = load_state(Config.DATA_DIR / 'positions_state.json')
    broker = BrokerConnection()
    account = broker.get_account()
    positions = broker.get_positions()
    orders = broker.list_orders()
    budget = RiskBudget(account, positions, orders)
    peak = max(account['portfolio_value'], state.get('__portfolio_peak__') or broker.historical_peak())
    result = dict(mode=Config.ALPACA_MODE, equity=account['portfolio_value'],
        cash=account['cash'], historical_or_saved_peak=peak,
        drawdown=(peak-account['portfolio_value'])/peak,
        exposure_checks_block_entries=budget.blocked,
        unresolved_intent_count=len(broker.intents.unresolved()),
        previous_session=broker.previous_session(),
        market_open=broker.is_market_open(), holdings=[dict(symbol=p['symbol'],
            qty=p['qty'], stop_covered_qty=stop_coverage(orders,p['symbol']),
            has_saved_metadata=p['symbol'] in state) for p in positions])
    print(json.dumps(result, indent=2))
    print('GET-only broker preflight complete. This does not certify order placement or signal readiness.')


if __name__ == '__main__':
    main()
