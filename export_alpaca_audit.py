"""Read-only paper-account evidence export. Run in the bot directory on EC2.

Uses only HTTPS GET requests to Alpaca's paper endpoint. Does not import the
bot, submit/cancel orders, alter state, or export credentials.
"""
import json
import os
from pathlib import Path
from datetime import datetime, timezone
import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
BASE = 'https://paper-api.alpaca.markets/v2'


def collect_pages(get, path, params, cursor_name, size):
    records, seen = [], set()
    params = dict(params)
    for _ in range(1000):
        page = get(path, params)
        if not isinstance(page, list):
            raise RuntimeError('Expected an array for ' + path)
        if not page:
            return records
        new = [row for row in page if row['id'] not in seen]
        if not new:
            raise RuntimeError('Pagination did not advance for ' + path)
        records.extend(new)
        seen.update(row['id'] for row in new)
        if len(page) < size:
            return records
        params[cursor_name] = page[-1]['id']
    raise RuntimeError('Pagination safety limit reached for ' + path)


def main():
    load_dotenv(ROOT / '.env')
    key = os.getenv('ALPACA_API_KEY', '')
    secret = os.getenv('ALPACA_SECRET_KEY', '')
    if not key or not secret:
        raise SystemExit('Missing credentials in the bot environment or .env.')
    session = requests.Session()
    session.headers.update({'APCA-API-KEY-ID': key, 'APCA-API-SECRET-KEY': secret})

    def get(path, params=None):
        response = session.get(BASE + path, params=params, timeout=45,
                               allow_redirects=False)
        if response.status_code != 200:
            raise RuntimeError(f'GET {path}: HTTP {response.status_code}')
        return response.json()

    result = {'export_started_utc': datetime.now(timezone.utc).isoformat(),
              'endpoint': BASE, 'errors': {}}
    jobs = {
        'account': lambda: {k: v for k, v in get('/account').items() if k in {
            'created_at', 'status', 'currency', 'cash', 'equity', 'last_equity',
            'portfolio_value', 'buying_power', 'long_market_value',
            'short_market_value', 'initial_margin', 'maintenance_margin',
            'multiplier', 'trading_blocked', 'account_blocked'}},
        'positions': lambda: get('/positions'),
        'open_orders': lambda: collect_pages(get, '/orders',
            {'status':'open', 'limit':500, 'direction':'desc', 'nested':'true'},
            'before_order_id', 500),
        'all_orders': lambda: collect_pages(get, '/orders',
            {'status':'all', 'limit':500, 'direction':'desc', 'nested':'true'},
            'before_order_id', 500),
        'activities_since_launch': lambda: collect_pages(get, '/account/activities',
            {'after':'2026-02-25T00:00:00Z', 'direction':'asc', 'page_size':100},
            'page_token', 100),
        'portfolio_history': lambda: get('/account/portfolio/history',
            {'period':'1A', 'timeframe':'1D'}),
    }
    for name, job in jobs.items():
        try:
            result[name] = job()
            print(name + ': exported', flush=True)
        except Exception as exc:
            # Do not serialize request objects, headers, or raw exception text.
            result['errors'][name] = type(exc).__name__
            print(name + ': failed (' + type(exc).__name__ + ')', flush=True)
    result['export_finished_utc'] = datetime.now(timezone.utc).isoformat()
    destination = ROOT / 'alpaca-audit-export.json'
    destination.write_text(json.dumps(result, indent=2), encoding='utf-8')
    session.close()
    print('Saved ' + str(destination))
    if result['errors']:
        raise SystemExit('Partial export: see errors in the JSON file.')


if __name__ == '__main__':
    main()
