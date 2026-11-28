**Trading strategy audit — September 12, 2026**

**Subsequent EC2 evidence:** See `EC2_AUDIT_ADDENDUM.md`. The uploaded server logs update the latest observed equity to $102,402.48 on September 11 (+2.40% assuming no cash flows), and document negative cash, actual pyramiding, and substantial energy concentration. The September 7 figures below are retained as the original local-only snapshot.

**Assessment:** The strategy has an encouraging historical composite result, but the current evidence does not justify treating 14% in the bot's first year as an expected outcome. Several confirmed execution and risk-control defects prevent the running program from implementing the portfolio that produced the headline backtest. Small changes to execution assumptions can also push the simulator into a permanent cash state. Fix correctness and measurement before increasing risk or tuning signals to recover the return gap.

This audit inspected the local strategy, execution, scheduling, data, metrics, configuration, state, and logs. It ran ten strategy simulations across two databases, two matched SPY benchmarks, six diagnostic variants, and five offline defect reproductions. All broker interactions in the reproductions were mocked. Production strategy files, account settings, positions, and orders were not changed. EC2 and Alpaca account history were not accessed. The user confirmed that the account is paper and that the target means the first 12 months from launch.

**Your first-year goal and the evidence available**

| Item | Evidence / calculation |
|---|---|
| First local account observation | February 25, 2026: $100,000 |
| Latest local account observation | September 7, 2026: $103,935.22 |
| Observed balance increase | 3.94% |
| First anniversary inferred from local logs | February 25, 2027 |
| Target anniversary balance | $114,000 |
| Additional dollars needed at last observation | $10,064.78 |
| Return needed on that last balance | 9.68% over the remaining 171 days |
| Annualized pace of the observed increase | Approximately 7.53%; descriptive, not a forecast |
| Geometric 14% reference balance on September 7 | Approximately $107,212 |

These calculations assume no deposits, withdrawals, transfers, or paper-account resets. They use the first logged account connection as the launch date, not a verified first fill. The logs contain 290 equity observations on only 56 distinct dates; they are not a complete daily account record. A shortfall against a geometric reference path is not proof that the goal will be missed: equity returns do not arrive smoothly. Conversely, needing another 9.68% does not establish that the strategy can earn it.

For rough market context, the stored adjusted SPY closes rose about 11.12% from February 25 to September 4. That is not a fully reconciled account benchmark: the dates/times, cash flows, dividend treatment, and real deployment history differ. Use official account equity and activities to make the comparison exact.

**What was reproduced**

The older `data/market_data_10y.db` reproduces the README very closely: 14.02% CAGR, 1.132 zero-risk-free-rate Sharpe, and -12.28% maximum drawdown. It contains data from July 2020 to July 2026, not ten years. The current database has more recent observations and some older SPY history, but most stock histories still begin in July 2020. Neither validates performance through the first-quarter 2020 crash or the 2008 crisis.

| Existing-engine run | CAGR | Maximum drawdown | Sharpe* | Period |
|---|---:|---:|---:|---|
| Older DB, composite | 14.02% | -12.28% | 1.132 | Aug 2020–Jul 2026 |
| Older DB, SPY | 16.07% | -24.49% | 0.975 | Same dates |
| Current DB, composite | 13.76% | -11.94% | 1.091 | Aug 2020–Sep 2026 |
| Current DB, stocks together | 11.61% | -10.44% | 1.033 | Same dates |
| Current DB, momentum alone | 7.64% | -11.21% | 0.799 | Same dates |
| Current DB, mean reversion alone | 6.11% | -9.90% | 0.983 | Same dates |
| Current DB, SPY | 16.18% | -24.49% | 0.985 | Same dates |
| Current DB, sectors alone | -1.78% | -12.42% | -0.316 | Aug 2021–Sep 2026 |

*The code's Sharpe assumes a zero risk-free rate. Sector-only starts later and retains the 15%-per-ETF allocation, rather than investing 100% in the sleeve. Standalone results cannot be added or compared as though every sleeve had equal risk or equal invested capital.*

The current composite's calendar returns are 12.46% in 2021, -3.18% in 2022, 20.02% in 2023, 26.26% in 2024, 15.75% in 2025, and 14.02% for partial 2026 through September 4. Its 2020 return is zero; despite an August 2020 equity-curve start, the older composite's first invested day is May 12, 2021. Warmup and idle time must be made explicit.

On the older database, only 43.48% of overlapping 252-session composite windows achieved at least 14%; the median was 12.27% and the worst was -9.31%. The corresponding current-database figures are 46.09%, 12.98%, and -6.98%. These windows overlap heavily, come from selected historical data, and inherit the backtest defects. They are **not independent trials or an estimated probability of your success**. They nevertheless demonstrate that a 14% CAGR does not mean 14% in a particular year.

A diagnostic fresh-start run with $100,000 on February 25, 2026, using the existing composite engine and pre-start price history for indicators, returned **-3.48% through September 4**, with -11.34% drawdown. It starts in cash and first queues stocks after its first simulated close. It does not reconstruct your actual fills, older strategy versions, earnings exclusions, intraday execution, or EC2 behavior. Its value is to expose startup/path dependence: the long-running portfolio's positive 2026 return is not the return available to a newly launched bot.

**Confirmed defects, ordered by practical priority**

**1. Normal entry execution prevents the sector rebalance from running.** In `main.py:132`, `_mark_entries_ran()` creates the daily lock after the stock-entry attempt, including attempts producing no orders. At `main.py:144`, the sector step requires that the same lock not exist. With the market open and an up/ranging regime, the stock step therefore suppresses the sector step. The offline reproduction executes actual `main.run()` with mocked dependencies: one stock-entry call, a created lock, and zero sector-executor constructions. Down-regime paths can behave differently because they do not create the lock. This is not a blanket statement that sector ETFs can never exist in the account; local state contains XLI, whose provenance is not established.

The backtest reserves capital for sectors first and then buys stocks. Live orchestration attempts stocks first, and has no explicit sleeve capital reservation. Simply moving the lock does not solve allocation competition. Implement independent durable completion records for stocks and sectors, reserve sleeve budgets before ordering, and record completion only after the intended operation's outcome is known.

**2. Portfolio high-water mark fails to initialize.** At `strategy/executor.py:107`, a missing peak defaults to the current equity. The subsequent condition saves it only if current equity is greater than that default. On first use they are equal, so nothing is saved; the next run repeats the error. Starting with an empty state, the reproduction passes equity of $100,000 and then $80,000: no peak is saved. Local `positions_state.json` has no `__portfolio_peak__`. The sector executor reads the same missing field and also defaults to current equity.

Initialize the peak explicitly; update it from a shared equity monitor regardless of entry eligibility; adjust performance and peak accounting for external cash flows. Even with initialization fixed, the 10% threshold is an entry halt, not a guarantee that losses stop at 10%.

**3. The backtest drawdown halt can become permanent.** `backtest/engine.py:308` blocks entries while equity is more than 10% below its historical peak. If existing holdings are sold and the account becomes cash, equity cannot recover because there is no cash yield or re-entry/reset policy. This happens in the sector-only simulation: 877 blocked days on the current database, finishing entirely in cash, with zero returns in 2024–2026. Older-database momentum alone also becomes stuck and finishes near flat (-0.05% CAGR), whereas the current database produces 7.64% CAGR. Changed history, not just an extended end date, can alter the entire path.

Define an explicit drawdown state machine: normal, reduced exposure, halted, and controlled recovery. A cooldown, smaller restart risk, and fresh regime confirmation are candidate policies to validate, not assurances of improvement. Do not solve this by deleting drawdown protection or automatically forgetting losses each day.

**4. The volatility guard is silently disabled.** `_spy_realized_vol()` at `strategy/executor.py:17` queries `market_data` ordered by `date`. Both databases contain `ohlcv`, with `timestamp`. The broad exception handler returns 0.0. Reproduction: actual function 0.0, correct-table latest 15-return annualized volatility approximately 8.43%. That recent value would not trigger a 20% threshold; the defect is that the guard cannot trigger on any date with this schema. Correct the query, require adequate fresh data, and distinguish unavailable risk data from zero volatility. Realized SPY volatility is also not an interchangeable reading of option-implied VIX; label it accurately.

**5. Pyramiding bypasses risk gates and leaves extra quantity outside the original bracket.** `_pyramid()` at `strategy/executor.py:391` buys 50% more shares after an 8% gain, checking cash but not the drawdown halt, volatility gate, regime, aggregate risk, or position cap. It is called from `check_exits()`, including nominal exit-only runs, before time/target exits. An initially 10% position can become roughly 15–16% before accounting for portfolio movement. No new stop/target orders are attached to the added shares and the original bracket is not resized. The backtest has no pyramiding.

Temporarily disable additions until modeled and tested. If retained, route additions through the same risk manager, size against the total position, confirm fills, and reconcile protective quantity. Test a same-run pyramid followed by a time exit: the current exit uses the position quantity fetched before the addition and can leave residual shares.

**6. Order submission is treated as completed execution.** The broker wrapper returns accepted/submitted orders; the executor immediately records entries or deletes state on exits. Cancellation errors are logged but do not block the follow-on sell. There is no wait for cancel acknowledgments, fill reconciliation, deterministic client order ID, or partial-fill state machine. Position reconciliation removes metadata whenever the symbol is not yet held, without checking pending entry orders. This can misclassify pending orders and lose holding-period/risk metadata. The SDK's order listing also needs explicit pagination/nested-order handling as appropriate.

Alpaca documents separate order states and recommends streaming updates; bracket exit orders activate after the entry fills, and cancellation/fill races can occur. Use confirmed broker state as the authority and retain pending operations until reconciled. [Alpaca order documentation](https://docs.alpaca.markets/us/docs/orders-at-alpaca).

**7. Earnings filtering has two correctness problems.** `utils/earnings.py` retains values only if they have a `.date()` method. A Python `datetime.date` does not; the installed yfinance implementation in `venv/Lib/site-packages/yfinance/scrapers/quote.py:779` explicitly produces `datetime.date` values. A mocked event scheduled for today is therefore discarded. Normalize date and datetime values explicitly and test the before/after window. Upcoming-only calendars may also lose the recently completed event needed for the two-day post-earnings blackout.

Separately, `strategy/scanner.py:18` and `:64` filter symbols before producing any signals. When that filter works, existing positions near earnings also lose signal-based exits, although hard/soft/time exits remain. Always compute held-position exit signals; apply entry eligibility separately. The backtest omits earnings entirely, so fixing this also changes the live/backtest difference.

**8. Missing state fabricates holding age and stop rules.** `strategy/executor.py:280` uses today's date, a 6% stop, and momentum labeling when reconstructing a stock from the broker. August 26 logs explicitly show this reconstruction for COP, SLB, TGT, TMO and others. Their stored August 26 dates therefore cannot be assumed to be actual purchase dates. Repeated reconstruction can extend time-based holds. JSON writes are non-atomic, parse errors return empty state, and separate processes/machines can overwrite or disagree about metadata. Persist an order/fill ledger, recover original dates from activities, and enforce one execution owner.

**9. Stale data and operational failures can undermine exits.** The pipeline catches download failures and continues; scanner outputs do not carry a freshness gate or common as-of session. SPY and stocks can be evaluated from different dates. Incremental fetching starts after the last stored date, so it cannot repair the last bar if it was incomplete or corrected. The current explicit end date may exclude intraday data depending on API semantics; this audit did not establish an actual partial-bar incident. Refetch a controlled overlapping tail and require finalized session data.

`main.run()` refreshes the entire universe and performs both scans before checking soft exits. Network/earnings delays therefore delay protection. Top-level connection failures can terminate the process, and the local log ends with a DNS failure on September 7. EC2 service supervision is unknown. The schedule converts Eastern to local time once at startup, which can drift across DST on a UTC server; startup before the open can also skip that day's full-entry opportunity if the next job is an exit check. Move protective monitoring onto an independently supervised loop, handle exceptions with alerts, use an exchange-aware schedule, and measure heartbeat/data/execution latency.

**Data and simulation validity**

The current database has 117,558 rows and 78 symbols; the older database has 111,623 rows and 75 symbols. Basic OHLC ordering and null checks passed. That is not enough to establish price integrity. Current CRWD history jumps from $35.45 on June 26, 2023 to $144.30 on June 27 (+307.05%), then from $700.04 on June 26, 2026 to $185.65 on June 29 (-73.48%). These are strong signs of inconsistent adjustment segments. The pipeline itself documents that incremental all-adjusted fetches can produce seams. CrowdStrike's disclosed split became effective after July 1, 2026, supporting further investigation of these discontinuities rather than interpreting them as ordinary returns. [CrowdStrike SEC filing](https://www.sec.gov/Archives/edgar/data/1535527/000153552726000029/crwd-20260826xex991.htm).

Preserve raw data, corporate actions, adjustment version, and download timestamps; rebuild affected histories consistently before trusting revised results. Do not blindly remove all large returns: the ORCL +35.94% observation is a flag for verification, not proof of corruption. The exclusion sensitivity below uses the older DB and does not quantify the impact of the current CRWD seam.

Both ranking implementations claim to skip the most recent month, but use today's close divided by a price 84/147 array positions back. This includes the recent month. A true skipped-month numerator should be the close 21 sessions back, with explicitly defined lag endpoints. The existing code also requires 273 bars for sector ranking despite using only the shorter components. `mom_12_1` is computed for stock scans but is not used in the buy rule or scorer. The stock breakout condition is within 5% of the rolling closing high, not necessarily a new high; MACD rising is required, but positive MACD is not. Documentation should describe actual rules.

The separate `run_sector_backtest.py` is unsuitable as validation: it uses today's closing SPY condition and sector close scores to trade today's open. Worse, `_momentum_score()` permits negative `.iloc` indices during warmup, which select rows near the end of the dataset. The reproduction produces a score on the very first bar when no momentum history exists. Its allocation and bear-market logic differ from the live sleeve. Archive its performance claims until rebuilt causally. `dashboard.html` contains static 10.57% sector CAGR and other figures that do not match the reproduced live-engine cases; it is not an account performance dashboard.

The main engine is better: stock queues use prior-day signals, sector rankings use strictly earlier data, commissions and slippage are charged, and stop gaps can fill below stop. However, it still differs materially from execution:

- Daily-bar highs set trailing high-water marks and daily lows trigger trails, whereas the bot samples latest prices at a few checks. Different monitoring produces different trades.
- It processes hard stops/targets before trails. A tighter trail crossed before a looser hard stop can be ignored, and a target can take precedence over an earlier trail. Daily OHLC cannot resolve intraday ordering. Use conservative explicit rules or intraday replay.
- It omits the live stock cash reserve, pyramiding, earnings and research boosts, pending orders, partial fills, and execution delays. The current composite has cash below $5,000 on 319 of 1,517 simulated dates.
- It sizes with adjusted historical bars while live fills and bracket prices are actual traded prices. Dividend/split accounting must use a coherent scheme; the absence of a separate dividend ledger does not prove dividends are omitted because `adjustment='all'` already embeds adjustments. Do not add dividend cash to adjusted-price returns indiscriminately.
- It uses IEX bars, including IEX volume, for signals and simulated stop/high/low execution. IEX is one venue, whereas SIP aggregates exchanges; these are materially different data populations. [Alpaca market data FAQ](https://docs.alpaca.markets/us/docs/market-data-faq).
- Closed-trade P&L omits entry commission although account cash includes it. Attribution also excludes open-position P&L. A displayed sleeve P&L sum is not its complete contribution to portfolio return.
- Drawdown metrics start their running peak at the first recorded close, potentially missing an initial-capital-to-first-close loss. Sharpe excludes the risk-free return. The CLI labels CAGR difference versus SPY as alpha, although that is not risk-adjusted alpha.

**Sensitivity results: no optimized settings selected**

These changes were applied only to private in-memory engine copies. The first five use the older database; each changes one diagnostic dimension from its applicable baseline.

| Diagnostic | CAGR | Maximum drawdown | Interpretation |
|---|---:|---:|---|
| Original composite | 14.02% | -12.28% | Reproduced headline |
| $5,000 cash reserve applied to both sleeves | 0.25% | -10.90% | Different trade path; 1,113 breaker days |
| Slippage 15 bp per side instead of 5 bp | 1.68% | -13.40% | Different trade path; 831 breaker days |
| True skipped-month sector calculation | 14.24% | -11.25% | Similar endpoint does not validate robustness |
| Exclude CRWD | 14.25% | -12.29% | Older-DB headline not dependent on CRWD alone |
| Sector-only with entry breaker disabled | 2.75% | -12.42% | Compared with -1.85% sector-only baseline |

The cash-reserve variant deliberately applies a common reserve to both sleeves; current live code enforces it only on stock entries. It is not a fully repaired live mirror. The slippage result is also not simply a fee subtraction: altered prices/ranks/cash availability change which trades occur, and the drawdown state amplifies those differences. The appropriate conclusion is **fragility of the portfolio policy**, not that live returns must equal these low numbers.

**Strategy assessment and suggestions**

There are useful foundations: simple interpretable signals, separate momentum/reversal exits, an explicit market filter, liquid instruments, position caps, and transaction costs in the main simulator. The current composite took materially less historical drawdown than SPY. That is potentially valuable even though its CAGR was lower. Its simulated annualized volatility was about 12.58% versus SPY's 16.61%. Compare against a similarly risky stock/cash benchmark before deciding whether the complexity is worthwhile.

The weaknesses are the narrow present-day stock universe, many discretionary thresholds/weights, correlated price indicators, and no preserved untouched validation period. The configuration says parameters were validated by A/B tests on 2020–2026, the same period used for the headline. That is model selection evidence, not independent confirmation. A modern surviving-stock list applied backward can introduce selection/survivorship bias; there is no point-in-time constituent or delisting record. Trying many settings and choosing the best historical result creates overfitting risk. [Bailey et al., The Probability of Backtest Overfitting](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf).

My recommended sequence:

1. **Make execution reliable.** Repair the daily lock and peak initialization; disable or fully protect pyramids; repair earnings parsing while retaining exit signals; add fill/cancel reconciliation and persistent state. Keep paper evaluation running under a supervised single execution owner. Version every deployment and effective configuration.
2. **Make the test represent that implementation.** Rebuild clean corporate-action-consistent data, unify portfolio policy between simulation and trading, use exact launch/rebalance timing, add the cash reserve and recovery policy, and remove lookahead in the legacy script. Agree on entry/exit ordering and explicitly reconcile dividends. Simulate each change separately and together.
3. **Measure the actual return gap.** Obtain daily Alpaca equity, activities/cash flows, orders/fills, EC2 logs, and deployed code version. For each expected trade, identify signal difference, earnings exclusion, cash constraint, lock, outage, rejection, or fill-price difference. This is how to distinguish strategy weakness from implementation loss.
4. **Establish simpler comparators.** Test matched-period SPY, a fixed stock/cash mix, and a basic sector-momentum system with the same data and cost conventions. Use comparable volatility/drawdown and cash-yield assumptions. Seek evidence that each added rule improves outcomes beyond a simple baseline.
5. **Test portfolio construction before more indicators.** Enforce sleeve budgets and look-through sector weights across stocks and ETFs. Two tech stocks plus XLK can create substantial shared exposure. The current grouping also combines consumer staples/discretionary and classifies AMZN/META/GOOGL broadly as Tech. Distinguish economic classification from intentional risk groups. Evaluate aggregate stop risk and gap scenarios, not only counts.
6. **Validate exits and ranking without chasing one best point.** Compare a small prespecified neighborhood of holding periods/trails; test whether momentum targets/timeouts cut exceptional winners and whether reversal holdings lose their edge after reversion. Report stability across years and symbols, turnover, holding time, profit factor, net expectancy, exposure, and capital-weighted sleeve contribution. Do not simultaneously retune every RSI/MACD/volume parameter.
7. **Use honest forward evidence.** Preserve a frozen rule set for future paper trading, then reconcile it daily to simulation. Earlier calendar splits can diagnose instability but cannot make already-used 2020–2026 data untouched again. Use walk-forward tests, blocked resampling where appropriate, and scenario tests; overlapping one-year windows are not independent observations.

Increasing `MAX_RISK_PER_TRADE` is unlikely to be the first useful lever. With a 10% allocation and a 6% stop distance, planned loss is about 0.6% of portfolio, so the allocation cap binds before the 2% risk budget. Stop risk is not a maximum realized loss because gaps can fill worse. Buying more correlated positions or using leverage solely to catch up to 14% would change the risk objective before the edge is established. The user has not yet specified a maximum tolerable drawdown; that needs to be explicit before proposing an allocation change.

Paper trading is valuable for testing decisions and operations, but its fill model does not establish real-money execution quality. Alpaca identifies omitted effects such as market impact and latency-related execution behavior. Use paper results as an operational and forward-signal test, then estimate realistic execution costs separately. [Alpaca paper-trading documentation](https://docs.alpaca.markets/us/v1.4.2/docs/paper-trading).

**What EC2/account evidence would resolve**

The useful next evidence is the deployed commit/configuration, service start/restart history, timestamped bot logs from launch through now, and Alpaca daily portfolio history plus order/fill and cash-flow activities. Do not include API secrets. This would establish the latest return, the true first fill, whether local state is stale, whether the EC2 code shares these defects, whether manual trades occurred, and whether apparent local logging gaps represent actual downtime. Current evidence cannot assign a percentage of underperformance to any particular bug or give a defensible probability of reaching the anniversary goal.

**Reproducibility and artifacts**

Run from the repository root using the existing environment:

```powershell
.\venv\Scripts\python.exe audit_strategy.py
.\venv\Scripts\python.exe audit_checks.py
.\venv\Scripts\python.exe audit_sensitivity.py
.\venv\Scripts\python.exe audit_analysis.py
```

`audit_results/summary.json` contains the ten runs and two benchmarks, effective non-secret settings, database counts, annual returns, rolling returns, exposure, and breaker counts. `checks.json` contains the five mocked reproductions. `sensitivity.json` contains the six diagnostics. Equity/trade CSVs, database coverage, CRWD seam observations, and extracted log equity are also saved. `audit_overview.png` and `audit_overview.pdf` provide an exportable visual summary. The scripts read existing market data and do not refresh it or submit broker orders.
