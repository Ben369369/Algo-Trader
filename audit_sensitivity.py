"""Diagnostic variants, not parameter optimization or deployable strategy changes."""
import json
import types
import audit_strategy as a

results = {}
db = a.ROOT / 'data/market_data_10y.db'
variants = ['cash_buffer', 'true_skip_month', 'sectors_no_breaker', 'slippage_15bp', 'exclude_crwd', 'fresh_start_20260225']
for name in variants:
    source = a.source
    kwargs = dict(include_sector_sleeve=True)
    symbols = None
    if name == 'cash_buffer':
        source = source.replace('cost > cash:', 'cost > cash - Config.MIN_CASH_BUFFER:')
    elif name == 'true_skip_month':
        source = source.replace('sub.iloc[-1] / sub.iloc[-(LOOKBACK_3M + SKIP_DAYS)]', 'sub.iloc[-(SKIP_DAYS + 1)] / sub.iloc[-(LOOKBACK_3M + SKIP_DAYS + 1)]')
        source = source.replace('sub.iloc[-1] / sub.iloc[-(LOOKBACK_6M + SKIP_DAYS)]', 'sub.iloc[-(SKIP_DAYS + 1)] / sub.iloc[-(LOOKBACK_6M + SKIP_DAYS + 1)]')
    elif name == 'sectors_no_breaker':
        kwargs.update(strategies=(),breaker_covers_sectors=False)
    elif name == 'slippage_15bp':
        source = source.replace('SLIPPAGE_PCT         = 0.0005','SLIPPAGE_PCT         = 0.0015')
    elif name == 'exclude_crwd':
        symbols = [s for s in a.Config.symbols() if s != 'CRWD']
    elif name == 'fresh_start_20260225':
        db = a.ROOT / 'data/market_data.db'
        source = source.replace('for today in all_dates:', 'for today in all_dates:\n            if today < pd.Timestamp("2026-02-25", tz="UTC"):\n                continue')
    module = types.ModuleType('sensitivity_engine')
    exec(compile(source,'<diagnostic_engine>','exec'),module.__dict__)
    engine = module.BacktestEngine(db_path=db,**kwargs)
    equity,trades = engine.run(symbols=symbols)
    result = a.summarize('sensitivity_'+name,engine,equity,trades)
    results[name] = result
    print(name,json.dumps(result),flush=True)
    (a.OUT / 'sensitivity.json').write_text(json.dumps(results,indent=2),encoding='utf-8')
