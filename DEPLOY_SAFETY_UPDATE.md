This update was installed on EC2 in PAPER mode on September 14, 2026. The following procedure is retained for future deployments. Keep the EC2 process as the only trading owner; do not also launch main.py on Windows. See [operations notes](OPERATIONS.md) for the September 15 verification and remaining investigation.

1. In Windows PowerShell, from the tradingbot directory, upload the package:

```powershell
scp -i "C:\Users\benon\Downloads\Benedict.pem" .\tradingbot-safety-update.tar.gz ubuntu@100.62.101.95:/home/ubuntu/
```

2. In the EC2 SSH terminal, stop the service and back up its current code and state before extracting:

```bash
cd /home/ubuntu/tradingbot
sudo systemctl stop tradingbot.service
pgrep -af 'python.*main.py'
```

The last command should show no remaining bot process. If another bot process appears, identify its owner before continuing.

```bash
backup_path="/home/ubuntu/tradingbot-before-safety-$(date -u +%Y%m%dT%H%M%SZ).tar.gz"
tar -czf "$backup_path" main.py config strategy utils data/positions_state.json
tar -tzf /home/ubuntu/tradingbot-safety-update.tar.gz
tar -xzf /home/ubuntu/tradingbot-safety-update.tar.gz -C /home/ubuntu/tradingbot
./venv/bin/python -m pytest tests -q
./venv/bin/python verify_deployment.py
```

Run commands one at a time and stop on any failure. The archive contains source, regression tests and documentation only. It must not contain .env, positions_state.json, market_data.db or order_intents.db. The preflight must report paper mode and the expected holdings. Exposure checks blocking new entries are expected for the audited oversized positions. The preflight does not change broker orders or reset state. If pytest is unavailable, install it in this virtual environment with `./venv/bin/python -m pip install pytest`, then rerun the tests.

3. After tests and preflight succeed, start and inspect the service:

```bash
sudo systemctl start tradingbot.service
systemctl show tradingbot.service --no-pager -p MainPID -p NRestarts -p ActiveState
sudo journalctl -u tradingbot.service -n 80 --no-pager
```

The first market-open cycle can submit paper exits or missing protection. Watch the journal and broker orders during that cycle; a successful service start on Sunday cannot validate Monday's order handling. Preserve the new data/order_intents.db and data/execution.lock files. If startup fails, leave the service stopped while reviewing the failure; do not silently roll back to the older duplicate-prone executor.
