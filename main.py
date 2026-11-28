"""Single-owner trading service with persistent scan slots and minute protection checks."""
import datetime
import time
from zoneinfo import ZoneInfo
from config.settings import Config
from utils.logger import logger
from utils.broker import BrokerConnection
from utils.execution import serialized, load_state, save_state, trading_date
from data.pipeline import DataPipeline
from strategy.scanner import MarketScanner
from strategy.scorer import TradeScorer
from strategy.executor import TradeExecutor, STATE_FILE
from strategy.sector_rotation import SectorRotationExecutor

EASTERN = ZoneInfo('America/New_York')
SLOTS = ('09:30', '12:00', '15:30')


@serialized
def run(execute_entries=True):
    if not Config.validate():
        raise ValueError('Invalid trading configuration')
    broker = BrokerConnection()
    if not broker.is_market_open():
        return False
    executor = TradeExecutor(broker)
    # Existing holdings are protected before slow data/earnings downloads.
    executor.check_exits()
    DataPipeline().download_all()
    expected = broker.previous_session()
    scanner = MarketScanner(expected_session=expected)
    mom, regime = scanner.scan_all_momentum()
    mr = scanner.scan_all()
    ranked_mom = TradeScorer.score_momentum(mom) if not mom.empty else mom
    ranked_mr = TradeScorer.score(mr) if not mr.empty else mr
    executor.check_exits({'momentum':ranked_mom, 'mean_reversion':ranked_mr})
    # Separate sector lifecycle, independent of stock daily completion. Sector
    # fills/pending reservations are visible to the following stock risk budget.
    SectorRotationExecutor(broker).rebalance()
    state = load_state(STATE_FILE)
    legacy_done = (Config.DATA_DIR / f'entries_ran_{trading_date()}.lock').exists()
    if execute_entries and not legacy_done and state.get('__stock_entries_date__') != trading_date():
        if regime == 'TRENDING_UP':
            executor.execute_best(ranked_mom, strategy='momentum')
        elif regime == 'RANGING':
            executor.execute_best(ranked_mr, strategy='mean_reversion')
        state = load_state(STATE_FILE)
        state['__stock_entries_date__'] = trading_date()
        save_state(STATE_FILE, state)
    account = broker.get_account()
    logger.info(f"Portfolio value : ${account['portfolio_value']:,.2f} | Cash: ${account['cash']:,.2f}")
    return True


@serialized
def protection_check():
    broker = BrokerConnection()
    TradeExecutor(broker).check_exits()


def due_slot(now, state):
    if now.weekday() >= 5:
        return None
    done = state.get('__scan_slots__', {})
    day = now.date().isoformat()
    due = [slot for slot in SLOTS if slot <= now.strftime('%H:%M') and done.get(slot) != day]
    return max(due) if due else None


@serialized
def tick():
    now = datetime.datetime.now(EASTERN)
    if now.weekday() >= 5 or not '09:30' <= now.strftime('%H:%M') <= '16:00':
        return
    state = load_state(STATE_FILE)
    slot = due_slot(now, state)
    if slot:
        # A delayed startup can catch up once, but never replay multiple batches.
        if run(execute_entries=True):
            state = load_state(STATE_FILE)
            state['__scan_slots__'] = {s: now.date().isoformat() for s in SLOTS if s <= slot}
            save_state(STATE_FILE, state)
    else:
        protection_check()


if __name__ == '__main__':
    while True:
        try:
            tick()
        except Exception:
            logger.exception('Trading cycle failed; next cycle will retry with the same durable intents')
        time.sleep(60)
