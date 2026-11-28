import os
from pathlib import Path

# Prevent imports from writing the production log. Never allow test HTTP calls.
Path('audit_results/test_runtime').mkdir(parents=True, exist_ok=True)
os.environ['LOG_FILE'] = 'audit_results/test_runtime/tests.log'

import pytest
import requests
from config.settings import Config
from strategy import executor


@pytest.fixture(autouse=True)
def isolate(monkeypatch, tmp_path):
    def blocked(*args, **kwargs):
        raise AssertionError('Unexpected real network request in test')
    monkeypatch.setattr(requests.Session, 'request', blocked)
    monkeypatch.setattr(Config, 'DATA_DIR', tmp_path)
    monkeypatch.setattr(Config, 'DB_PATH', tmp_path / 'market.db')
    monkeypatch.setattr(executor, 'STATE_FILE', tmp_path / 'positions_state.json')
    for name, value in dict(MAX_POSITION_SIZE=.1, MAX_SECTOR_EXPOSURE=.25,
        MAX_RISK_PER_TRADE=.02, MAX_DRAWDOWN_LIMIT=.1, STOCK_SLEEVE_CAP=.55,
        SECTOR_SLEEVE_CAP=.45, MIN_CASH_BUFFER=5000., NEW_ENTRIES_ENABLED=True,
        MAX_POSITIONS_PER_SECTOR=2, VIX_THRESHOLD=.2).items():
        monkeypatch.setattr(Config, name, value)
