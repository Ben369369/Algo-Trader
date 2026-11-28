"""Offline audit: read existing databases and write reproducible evidence under audit_results.

Run with venv/Scripts/python.exe audit_strategy.py. No broker/network calls.
Production strategy files are never modified. Extra ledger fields are injected
into a private, in-memory copy of the engine for diagnostic purposes only.
"""
import os
from pathlib import Path
import json
import re
import sqlite3
import types
import sys

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "audit_results"
OUT.mkdir(exist_ok=True)
os.environ["LOG_FILE"] = str(OUT / "audit.log")
import pandas as pd
import numpy as np
from config.settings import Config
from backtest.metrics import compute_metrics
from loguru import logger

source = (ROOT / "backtest/engine.py").read_text(encoding="utf-8")
source = source.replace(
    'equity_rows.append({"date": today, "equity": equity})',
    'equity_rows.append({"date": today, "equity": equity, "cash": cash, '
    '"exposure": (equity-cash)/equity, "breaker": breaker_active, '
    '"positions": len(positions)})')
engine_module = types.ModuleType("audit_engine")
exec(compile(source, str(ROOT / "backtest/engine.py"), "exec"), engine_module.__dict__)
logger.remove()

def database_info(path):
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as conn:
        tables = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        frame = pd.read_sql_query("SELECT * FROM ohlcv ORDER BY symbol,timestamp", conn)
    frame["date"] = pd.to_datetime(frame.timestamp)
    ranges = frame.groupby("symbol").agg(rows=("close", "size"), start=("timestamp", "min"), end=("timestamp", "max"))
    ranges.to_csv(OUT / (path.stem + "_coverage.csv"))
    bad = frame[(frame.low > frame.high) | (frame.open < frame.low) | (frame.open > frame.high) | (frame.close < frame.low) | (frame.close > frame.high) | (frame.close <= 0) | (frame.volume < 0)]
    changes = frame.groupby("symbol").close.pct_change()
    extreme = frame.loc[changes.abs() > .30, ["symbol", "timestamp", "close"]].copy()
    extreme["return"] = changes[changes.abs() > .30]
    extreme.to_csv(OUT / (path.stem + "_extreme_returns.csv"), index=False)
    return {"tables": tables, "rows": len(frame), "symbols": len(ranges), "start": frame.timestamp.min(), "end": frame.timestamp.max(), "invalid_ohlc": len(bad), "null_cells": int(frame.isna().sum().sum()), "extreme_returns_over_30pct": len(extreme)}

def summarize(name, engine, equity, trades):
    equity.to_csv(OUT / (name + "_equity.csv"))
    trades.to_csv(OUT / (name + "_trades.csv"), index=False)
    result = compute_metrics(equity, trades, engine.initial_capital)
    annual = {}
    prev = engine.initial_capital
    for year, group in equity.groupby(equity.index.year):
        annual[str(year)] = round((group.equity.iloc[-1] / prev - 1) * 100, 3)
        prev = group.equity.iloc[-1]
    rolling = equity.equity.pct_change(252).dropna()
    result.update(annual_returns_pct=annual, rolling_252d_min_pct=float(rolling.min()*100) if len(rolling) else None, rolling_252d_median_pct=float(rolling.median()*100) if len(rolling) else None, rolling_252d_hit14_pct=float((rolling>=.14).mean()*100) if len(rolling) else None)
    if "exposure" in equity:
        result.update(mean_exposure_pct=float(equity.exposure.mean()*100), breaker_days=int(equity.breaker.sum()), last_equity=float(equity.equity.iloc[-1]), last_cash=float(equity.cash.iloc[-1]))
    result["closed_trade_pnl_by_sleeve"] = trades.groupby("strategy").pnl.agg(["count", "sum", "mean"]).to_dict("index") if not trades.empty else {}
    return result

def main():
    report = {"configuration": {k: getattr(Config,k) for k in ["ALPACA_MODE", "MAX_RISK_PER_TRADE", "MAX_POSITION_SIZE", "MAX_DRAWDOWN_LIMIT", "MIN_CASH_BUFFER", "VIX_THRESHOLD", "USE_EARNINGS_FILTER", "MOM_MAX_HOLD_DAYS", "MR_MAX_HOLD_DAYS", "MOM_TRAIL_STOP_PCT", "SECTOR_TRAIL_PCT", "SECTOR_ABS_FILTER", "PYRAMID_THRESHOLD", "PYRAMID_ADD_PCT"]}, "databases": {}, "runs": {}}
    for filename in ["market_data.db", "market_data_10y.db"]:
        path = ROOT / "data" / filename
        report["databases"][filename] = database_info(path)
        cases = {"composite": dict(include_sector_sleeve=True), "stocks": {}, "momentum": dict(strategies=("momentum",)), "mean_reversion": dict(strategies=("mean_reversion",)), "sectors": dict(strategies=(),include_sector_sleeve=True)}
        for label, kwargs in cases.items():
            name = path.stem + "_" + label
            engine = engine_module.BacktestEngine(db_path=path, **kwargs)
            equity, trades = engine.run()
            result = summarize(name, engine, equity, trades)
            report["runs"][name] = result
            print(name, json.dumps(result), flush=True)
            if label == "composite":
                spy = engine.spy_benchmark(equity)
                report["runs"][path.stem + "_spy"] = summarize(path.stem + "_spy", engine, spy, pd.DataFrame())
            (OUT / "summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    log = (ROOT / "logs/tradingbot.log").read_text(encoding="utf-8", errors="replace")
    observations = [(m[0],float(m[1].replace(",", ""))) for m in re.findall(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}).*Portfolio value\s*:\s*\$([\d,.]+)", log)]
    pd.DataFrame(observations,columns=["timestamp","equity"]).to_csv(OUT / "logged_equity.csv",index=False)
    report["logs"] = {"first": observations[0], "last": observations[-1], "observations": len(observations), "dates": len(set(x[0][:10] for x in observations)), "max_observed": max(x[1] for x in observations)}
    (OUT / "summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

if __name__ == "__main__":
    main()
