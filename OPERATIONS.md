# Paper trading operations

Run one trading owner per Alpaca account. The EC2 systemd service is the intended owner. Keep the Windows `TradingBot` scheduled task disabled and do not launch `start_bot.bat` or `main.py` locally against the same account. A host-local execution lock cannot exclude another computer or legacy program.

## Deployment verification

The September 2026 release passed 35 offline regression tests on Windows and Ubuntu. Operator-provided EC2 logs show the new service completing a market-open scan, blocking entries under portfolio checks and submitting supplemental stock protection. Later snapshots reported matching stop quantities for every holding and zero unresolved local intents. These observations do not certify future fills or stop execution.

Unexpected market buys with UUID client IDs were submitted after the updated service logged an entry block. This release's entry path uses limit orders and `tb2-` client IDs. A Windows scheduled launcher was discovered and disabled; its existence does not prove it submitted those specific orders. The origin remains under investigation. Zero unresolved intents refers only to the local ledger, not every external application using the account.

## Routine checks on EC2

```bash
cd /home/ubuntu/tradingbot
systemctl show tradingbot.service --no-pager -p MainPID -p NRestarts -p ActiveState
./venv/bin/python verify_deployment.py
sudo journalctl -u tradingbot.service --since "15 minutes ago" --no-pager
```

The preflight makes broker GET requests only, but initializes the local intent database if absent. Review holdings, stop quantities, saved metadata and unresolved intents. Review order type, status and remaining quantity before treating a reported stop as executable protection. An acknowledged sell can be a stop order; it is not evidence of a completed sale. A canceled order can have partial fills.

An exposure block can be expected while legacy holdings exceed limits. Do not raise limits or delete state just to clear it. Missing fresh prices skip software price checks for the affected holding. Broker stops and software exits have different failure modes; continue reviewing warnings.

If unexplained orders recur, retain their IDs, client IDs, creation/fill timestamps and the relevant service logs. Check other computers, scheduled jobs and connected applications before attributing them to a particular source. Do not publish API keys, account exports, databases or raw logs in GitHub issues.

## State and release handling

Preserve EC2's `.env`, position state, market database and intent ledger during deployment. Never copy laptop position state over server state. Follow [deployment instructions](DEPLOY_SAFETY_UPDATE.md); use `python build_safety_package.py` to build and verify the source-only archive. The archive and generated manifest are local artifacts.

Tests use isolated state and block real HTTP. Run `python -m pytest tests -q` in the virtual environment. The legacy daily backtest is not a validation of the updated execution controls or the annual return target; see [change details and limitations](SAFETY_CHANGES.md).

## Foreign orders (September 27, 2026)

`FOREIGN ORDER` errors in the journal mean something other than this release is trading the account. Orders without a `tb2-` client ID are not ours. The definitive fix is to regenerate the paper API keys in the Alpaca dashboard, update `.env` on EC2 only, and restart the service; whatever fails afterwards was the other trader.
