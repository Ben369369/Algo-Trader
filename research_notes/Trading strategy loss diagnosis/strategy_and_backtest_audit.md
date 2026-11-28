# Strategy and backtest audit

Evidence date: 2026-10-31. Sources are repository files (`path:line`, relative to the repo root) and my own runs. Run labels such as `[oos]` refer to batches in `C:/Users/benon/AppData/Local/Temp/claude/c--Users-benon-OneDrive---Princeton-University-Desktop-tradingbot/d6a31979-2e21-48f1-9f92-d4c8b5c47e52/scratchpad/out2/`. That folder is temporary and was wiped once during this work, so all key numbers are copied here.

**Bottom line (judgment, not a measurement):** the backtest does not establish an edge. Alpha over SPY is not distinguishable from zero on the tuning data (t = 1.45), and it is significantly negative in the 2011-2020 period the rules were never tuned on (t = -2.85). There the rules also finished below all 60 random-pick placebos of each type. What holds up is lower market exposure (beta about 0.6), which can be bought far more simply.

**How the runs were made:**
- Runs used a text-patched copy of `backtest/engine.py` on scratch copies of the code and databases. No broker endpoint was called.
- With default settings the harness matched the engine: HEAD code on `market_data_10y.db` gave 14.02% CAGR, Sharpe 1.13, -12.3% DD. The prior -3.48% / -11.34% fresh-start run also reproduced exactly `[s0, final]`.
- Data sets:
  - `iex_10y`: the project's tuning database, July 2020 to July 2026.
  - `iex_oct26`: a full Alpaca IEX refetch to 2026-10-30.
  - `yahoo`: adjusted consolidated OHLC from 2009, fetched without Alpaca credentials.
- "No breaker" means the 10% entry halt is off. It is a diagnostic that separates the permanent-cash cliff from signal quality, not a recommendation.

## Exact rules per sleeve

### Takeaway
It is a long-only daily system with a hard-coded list of 63 stocks and 11 sector ETFs. SPY regime selects at most one stock sleeve for new entries each day, and the sector sleeve runs independently. By my manual count there are about 63 tunable numbers in the backtested rules and about 74 including live-only controls.

### Cited Findings
**Universe**
- 63 hard-coded names, `config/settings.py:110-127`. History: 9 stocks plus SPY on 2026-02-25 (commit f93a360), 27 by 2026-03-19 (ccf9b63), 63 on 2026-06-28 (5d904d3), four days before the overhaul. There is no point-in-time membership or delisted names.

**Regime (`strategy/regime.py:30-38`, `main.py:43-46`)**
- SMA50 < SMA200: TRENDING_DOWN, no new stock entries.
- Close < 0.97 x SMA50: RANGING, mean reversion may enter.
- Close >= SMA50, SMA50 > SMA200 and RSI > 45: TRENDING_UP, momentum may enter.
- Anything else: RANGING.
- Open positions keep the exit rules of the sleeve that opened them (`strategy/executor.py:222`).

| Item | Momentum | Mean reversion v2 | Sector rotation |
|---|---:|---:|---:|
| Entry | RSI 50-75; close >= 0.95 x 20-day closing high; MACD histogram rising; close > SMA50; SMA50 > SMA200; 20-day return above SPY (`strategy/momentum_signals.py:45-46,70-78`) | RSI < 35; 20-day z-score < -1; close > 0.95 x SMA200; SMA50 > SMA200 (`strategy/signals.py:47,53-57`) | Top 3 of 11 SPDRs by mean of 3m and 6m return, skipping 21 sessions; composite > 0 (`strategy/sector_rotation.py:14,28-29,46,80-82`) |
| Signal exit | Close < SMA50 (`momentum_signals.py:82-83`) | z >= 0 or RSI > 55 (`signals.py:61-64`) | Falls out of the target list at rebalance |
| Hard stop | 2 x ATR(14) | 2 x ATR(14) | None |
| Target | 20% | 10% | None |
| Time exit | 45 calendar days | 10 calendar days | None |
| Trail | 10% | Off (`config/settings.py:78-83`) | Off (`config/settings.py:86`) |
| Size | Risk 2% of equity at the stop, capped at 10% of equity (`strategy/sizer.py`, `backtest/engine.py:180-192`) | Same | 15% of equity each, every 25 calendar days (`sector_rotation.py:60`) |

- **Scoring only ranks.** There is no minimum score. Candidates are taken in score order, up to 5 entries per day (`strategy/scorer.py:26-31,77-83`, `strategy/executor.py:129,137`). Weights: MR 0.30/0.35/0.20/0.15; momentum 0.25/0.30/0.20/0.15/0.10.
- **Portfolio limits in both backtest and live:** at most 2 stocks per sector group (`config/settings.py:34`) and a 10% drawdown entry halt (`backtest/engine.py:313`, `strategy/executor.py:123`).
- **Live-only limits (`strategy/risk.py:66-85`, `strategy/executor.py:121-124`, `config/settings.py:18-21,67-68`):** $5,000 cash floor, 25% sector group cap, 55% stock sleeve cap, 45% ETF sleeve cap, 20% SPY 15-day volatility gate, limit entries at +0.25% with a 300-second life.
- **Parameter count (my manual estimate):** regime 5, momentum entry 11, momentum exit 6, mean reversion 11, scorer about 15, Bollinger and volume 3, portfolio 5, sector 7, for about 63. Live-only controls add about 11.
- **Code and comment mismatches:** the comment says "within 2%" of the high but the code uses 5% (`momentum_signals.py:44-46`). `mom_12_1` is computed but unused.

### Inferences
- About 63 parameters against about 525 trades in one 5.4-year invested window is a large model for one market path.

### Gaps
- The count excludes structural choices (which sleeves, which indicators), which are also degrees of freedom.

## Survivorship and look-ahead

### Takeaway
The stock list is chosen with hindsight, and that materially flatters any test on it. I found no look-ahead in the engine's signal timing: signals use day T's close and fills use T+1's open. Fills use IEX prices, which understate drawdown compared with consolidated data.

### Cited Findings
**Timing (code review, `backtest/engine.py`)**
- Exits use the prior day's signal (:335-341). Entries queued from today's close fill at tomorrow's open (:403-404, :481-522). Sector ranks use only earlier data (:201). Stops assume the worse of open or stop (:444). Stops are checked before targets on the same bar (:443-448). I found no future-data leak.

**Selection effect (estimate, not a clean survivorship measure)**

| Period (Yahoo data, 5 bp) | EW list, monthly | RSP | SPY | Composite, no breaker |
|---|---:|---:|---:|---:|
| 2011-01 to 2020-07 | 17.36% | 10.58% | 12.61% | 1.68% |
| 2021-05 to 2026-10 | 17.43% | 9.05% | 13.28% | 12.75% |

- Passive holding of this list beat SPY by about 4-5 points a year and RSP by about 7-8. That gap is my rough proxy for hindsight lift, and it also includes a size tilt `[stats]`.

**Dropping winners and losers, 2023-on ranking, iex_oct26 `[surv]`** (dropping names picked by outcome is hindsight in both directions)

| Variant | CAGR / Sharpe, no breaker | CAGR / Sharpe, breaker |
|---|---:|---:|
| Base | 13.53 / 1.06 | 13.40 / 1.06 |
| Drop NVDA | 11.96 / 0.95 | 5.38 / 0.55 |
| Drop top 5 | 10.89 / 0.89 | 5.83 / 0.59 |
| Drop top 10 | 10.55 / 0.87 | 3.60 / 0.41 |
| Drop top 20 | 5.79 / 0.55 | 2.81 / 0.33 |
| Drop bottom 20 | 14.59 / 1.11 | 14.45 / 1.11 |
| Original 27 names | 10.37 / 0.90 | 7.13 / 0.73 |
| Original 9 names | 7.75 / 0.76 | 7.16 / 0.72 |
| Random 32 of 63 (60 draws), median | 10.20 / 0.86 | 6.14 / 0.63 |
| Leave one out (63), range | 11.81 to 15.10 | 5.38 to 14.90 |

- With the breaker on, removing any one of 21 of 63 names (33%) sent the portfolio to cash for more than 60 final sessions.
- Top 5 symbols contributed 44% of closed P&L and top 10 contributed 74% `[stats]`.

**Data source**
- Consolidated data, 2021-05 to 2026-10, no breaker: 12.75%, Sharpe 0.95, -17.85% DD. IEX over the same dates: 15.3%, 1.12, -12.2% `[oos, stats]`.
- Mean daily range is 2.31% on IEX against 2.42% on Yahoo. On about 38% of stock-days the IEX low sits more than 5 bp above the consolidated low `[final]`.
- The April 2025 trough is -17.85% on Yahoo and -12.17% on IEX. That difference decides whether the 10% breaker strands the portfolio.

### Inferences
- Selection likely inflates the absolute return but not the conclusion. The composite underperforms a passive hold of its own list.
- Narrower IEX ranges likely trigger fewer stops, which would flatter results. This mechanism is inferred; the cause was not isolated.

### Gaps
- No point-in-time S&P 500 membership was available, so true survivorship bias is not measured.

## Costs and fill assumptions

### Takeaway
The backtest assumes 5 bp per side plus a commission, filled at the next open. Costs alone cost about 1.6-3.2 points of CAGR from 5 to 20 bp. The much larger risk is the breaker cliff, which can halve returns on small path changes.

### Cited Findings
- Assumptions: $0.005 per share with a $1 minimum, and 5 bp per side (`backtest/engine.py:49-51`). Removing commission adds only about 0.15 points `[cost_iex]`.
- Turnover is about 9-10x equity per year in buys, so each extra 1 bp per side costs about 0.2 points a year (calculation).

| Scenario (all next-open unless noted) | IEX 2020-08 to 2026-07, breaker | IEX, no breaker | Yahoo 2021-05 to 2026-10, breaker | Yahoo, no breaker |
|---|---:|---:|---:|---:|
| 5 bp | 13.87 / 1.08 | 14.01 / 1.08 | 6.39 / 0.60 | 12.88 / 0.95 |
| 10 bp | 13.16 / 1.03 | 13.29 / 1.03 | 5.78 / 0.56 | 11.95 / 0.90 |
| 20 bp | 6.33 / 0.60 | 12.37 / 0.95 | 5.79 / 0.56 | 9.64 / 0.75 |
| 30 bp | -0.56 / -0.04 | 8.44 / 0.68 | 8.32 / 0.67 | 8.48 / 0.67 |
| Adverse open k=0.10, 10 bp | 6.46 / 0.62 | 12.58 / 0.97 | 5.61 / 0.55 | 9.76 / 0.77 |
| Adverse open k=0.25, 5 bp | 10.02 / 0.82 | 10.23 / 0.82 | 7.15 / 0.58 | 7.27 / 0.58 |
| Fill at T+1 close, 5 bp | 13.32 / 1.06 | 13.39 / 1.05 | 6.30 / 0.59 | 9.13 / 0.71 |

- Cells are CAGR % / Sharpe. Adverse k means a buy fills at open + k x (high - open) and a sell at open - k x (open - low) `[cost_iex, cost_yahoo]`.
- The IEX breaker column drops from 13.16% at 10 bp to 7.04% at 12.5 bp because the portfolio gets stuck in cash for its last 253 sessions. The trigger is the path, not the fee itself.
- On Yahoo the same cliff occurs between 2 bp (14.79%) and 5 bp (6.39%), ending with 364 flat sessions.
- Results are not monotonic in cost (IEX 7.5 bp gives 12.33%, 10 bp gives 13.16%). This is about 1 point of pure path noise.

### Inferences
- Treat any single CAGR here as having at least 1 point of chaotic noise.
- Live entries now use limit orders after a scan, not an opening auction, so the true fill cost remains unmeasured here.

### Gaps
- Daily bars cannot model limit-order misses. Missing entries that gap or run away from the limit may be costly. Real slippage from broker fills was not computed in this workstream.

## Parameter fragility and how the overhaul was chosen

### Takeaway
The overhaul was tuned and "validated" on the same data. The chosen configuration sits at about the 89th percentile of its neighbourhood, and with the real breaker about 69% of nearby settings end stranded in cash.

### Cited Findings
- **Same-data tuning, confirmed.** All overhaul commits are dated 2026-07-02 (9cf2a8b, 346fca1, fb5af40). The commit message and `config/settings.py:74-75` say values were validated on 2020-2026. The project memory file says about 20 configs were compared on one window. Its caveats admit survivorship and "mild selection bias".
- **Overhaul lift on tuning data:** old rules 2.87% against new rules 13.87% on `iex_10y`, with the 63-name list in both `[oos]`. The old config is my reconstruction from commit 9cf2a8b's parent (10% target, 30-day hold, 7% trail, 4% breakdown, legacy signals). The project's own "about 1-2%" figure is close.

**Perturbation distribution, `iex_10y` (5 bp) `[oat, oat_nb, joint, joint_nb]`**

| Set | n | CAGR p5 | p25 | Median | p75 | p95 | Sharpe p5/50/95 | Stuck in cash > 60 sessions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| One at a time, breaker | 113 | 5.62 | 7.95 | 13.26 | 14.13 | 15.39 | 0.55 / 1.05 / 1.21 | 30.1% |
| One at a time, no breaker | 107 | 9.94 | 12.58 | 13.94 | 14.55 | 15.77 | 0.84 / 1.08 / 1.21 | 0% |
| Joint jitter, breaker | 150 | 0.02 | 6.01 | 7.56 | 10.70 | 12.92 | 0.04 / 0.71 / 1.07 | 68.7% |
| Joint jitter, no breaker | 150 | 8.99 | 10.72 | 11.83 | 12.95 | 14.81 | 0.75 / 0.95 / 1.14 | 0% |

- Joint jitter draws stop multiple 1.6-2.5, momentum target 15-30%, hold 30-60 days, trail 8-13%, MR target 7-14%, hold 7-14 days, RSI, z-score and SMA bands, and regime thresholds.
- The live setting (14.01%) beats 89.3% of its no-breaker joint neighbourhood `[final]`.
- **Examples with the breaker:** MR RSI 35 to 38 gives 5.44%. Momentum RSI cap 75 to 70 gives 6.26%. Momentum trail 10% to 8% gives 6.76%.
- **Examples without the breaker:** the same three give 10.76%, 10.71% and 10.93%. Momentum hold 90 days gives 17.73%, and RSI cap 80 gives 17.09%, so the set is not at a sharp peak.
- **Score cutoff (does not exist in code, tested as an addition):** 0.2 no change; 0.3 13.67%; 0.4 13.95%; 0.5 12.17%; 0.6 10.95% (no breaker).
- **Ranking matters in-sample:** random rank 7.37-11.56% and reverse rank 8.20% against 14.01%, no breaker.
- **CSCV probability of overfit:** 0.48 for joint no-breaker, 0.23 for joint breaker, 0.35 for one-at-a-time no-breaker `[stats]`. These compare near-identical variants, so they understate the risk from the real structural search.

### Inferences
- Removing the breaker shows the signal set is moderately stable within 2020-2026. Most of the extreme fragility comes from the breaker's absorbing cash state.
- Stability inside one window does not validate it across windows. The next section shows that distinction matters.

### Gaps
- The true number of configurations tried is unknown. Git history and the memory note give only a floor of about 20 in the final round.

## Out-of-sample and path dependence

### Takeaway
Four months after tuning are too short to judge. The long held-out test is decisive against the claimed edge: on 2011-2020 data with the same favourable list, the rules made 1.68% a year against SPY's 12.6% and lost to the pre-overhaul rules. The engine's own fresh-start paths for 2026 do resemble the live loss, but not day to day.

### Cited Findings
**After tuning, 2026-07-01 to 2026-10-30 `[oos, stats]`**
- Continuous run: -0.42%. Fresh start, IEX: +2.7%. Fresh start, Yahoo: -1.9%. SPY: +1.6%. EW list: about +6.0%.

**Held-out 2011-01 to 2020-07, Yahoo, 5 bp `[oos]`**

| Run | CAGR | Sharpe | Max DD | Note |
|---|---:|---:|---:|---|
| Current rules, breaker | -0.93% | -0.21 | -15.9% | Cash for the final 2,125 sessions |
| Current rules, no breaker | 1.68% | 0.19 | -30.4% | 908 trades |
| Pre-overhaul rules, breaker | 2.12% | 0.26 | -14.6% | |
| Pre-overhaul rules, no breaker | 3.68% | 0.39 | -17.4% | |
| Placebo random picks, no breaker (median, trend pool) | 5.66% | 0.47 | -27.2% | 30 seeds, range 2.00-7.95% |
| Placebo random picks, no breaker (median, any stock) | 6.66% | 0.53 | -27.7% | 30 seeds, range 3.42-8.48% |
| Joint-jitter neighbourhood, no breaker (median) | 3.35% | 0.30 | -29.0% | 100 draws, p5 1.43%, p95 4.95% |
| SPY | 12.61% | 0.78 | -33.7% | |

- **Placebo design:** same regime gate, same daily entry count, same exits and sizing, but random symbols `[placebo_y]`.
- **Sub-periods, no breaker:** 2011-2015 current 1.93% against old 2.71%; 2016-2020 current 2.21% against old 5.15%.
- **In the tuning era** the same placebo test favours the rules: 13.53% beats 98.3% of placebos (medians 9.02% and 8.69%), and Sharpe beats 96.7-98.3% `[placebo, final]`. In the held-out period, the rules beat 0%. This sign flip is the strongest evidence of overfitting.
- **Fresh one-year starts, no breaker, composite vs SPY (%):** 2011 -7.0/0.9; 2012 -0.6/14.2; 2013 22.0/29.0; 2014 12.0/14.6; 2015 -8.0/1.3; 2016 8.7/13.6; 2017 12.3/20.8; 2018 -8.3/-5.2; 2019 10.6/31.1; 2020 14.8/17.2; 2021 14.9/30.5; 2022 4.3/-18.6; 2023 20.3/26.7; 2024 22.2/25.6; 2025 15.7/18.0; 2026 to date 2.2/11.5 `[final]`. It trailed SPY in 15 of 16 years and beat it only in 2022. Its one strong win was a down market, consistent with a de-risking effect.

**The 2026 live comparison**
- Live is about -2.7% since February, as supplied by the coordinator. I did not query the account. The latest broker export in the repo shows +2.36% on 2026-09-12.
- SPY over 2026-02-25 to 10-30 is +9.89% `[stats]`.

| Engine path | Result |
|---|---:|
| Continuous, 02-25 to 10-30 | +1.66%, -8.73% DD |
| Fresh 02-25 to 10-30, IEX refetch | -4.2%, -9.0% DD |
| Fresh 02-25 to 10-30, Yahoo | -3.7%, -9.3% DD |
| Fresh 03-02 to 10-30 (first real fill date) | +0.6% |
| Fresh 02-25, approximate live controls | 0.0%, -4.8% DD |
| Fresh 03-02, approximate live controls | +4.9% |
| Prior diagnostic: HEAD code, stale DB, to 09-04 | -3.48%, -11.34% (reproduced exactly) |
| Current code, same stale DB, to 09-04 | -4.15%, -9.66% |
| Current code, refetched DB, to 09-03 | -2.0%, -9.0% |

- **Start-date sensitivity:** moving the start three sessions changes the result by 4.8 points.
- **57 monthly fresh starts, 247 days each, 2021-2026 `[stats]`:** median +9.65%, 5th percentile -0.98%, 12.3% negative, 1.8% at or below -2.7%, 49% beat SPY. With approximate live controls: median +2.59%, 31.6% negative, 8.8% at or below -2.7%, 23% beat SPY.
- **Day-to-day match is poor:** live daily returns (03-03 to 09-11, labels shifted one session to the broker's date convention) correlate 0.13 with both engine paths and 0.11 with SPY, with beta 0.24 `[final]`. Endpoints look close (+2.4% live, +1.8% and +2.1% engine) while SPY rose 12.1%.

### Inferences
- The live shortfall against SPY is not surprising, since the engine itself lagged SPY by 8-14 points in this window.
- The endpoint agreement should not be read as the backtest "predicting" live. Correlation of 0.13 says the account did not hold the simulated portfolio. Known causes include duplicate buys, unstopped pyramiding, 62% in two stocks and the legacy process (`ALPACA_RECONCILIATION.md`, `SAFETY_CHANGES.md:26`).
- The held-out period is one regime sample, and the list favours the strategy there, so the result is more likely an upper bound on this list's real-world performance. It does not prove future negative alpha.

### Gaps
- The rules were not checked against 2009-2010, because of the warm-up needed. Yahoo data is not the live feed.
- That the pre-2020 period was never used for tuning is inferred from the IEX cap at 2020-07 (project memory), not from a full log of past experiments.

## Statistical significance

### Takeaway
The total Sharpe is real mainly because it holds market beta. Alpha is not significant even on the tuning data, disappears on consolidated data, and is significantly negative held-out.

### Cited Findings
Excess returns over ^IRX, regression on SPY, Newey-West t-stat with 10 lags, and a circular 21-day block bootstrap with 10,000 draws. Windows start at first investment `[stats]`.

| Run | CAGR vs SPY | Sharpe (rf=0), 95% boot CI | Alpha %/yr | HAC t | Alpha boot CI | Beta | R2 |
|---|---:|---:|---:|---:|---:|---:|---:|
| IEX tuning, 2021-05 to 2026-07 | 15.96 vs 13.68 | 1.16 [0.41, 1.95] | 5.66 | 1.50 | [-1.4, 12.8] | 0.62 | 0.58 |
| IEX to 2026-10 | 15.30 vs 13.13 | 1.12 [0.40, 1.87] | 5.39 | 1.45 | [-1.8, 12.5] | 0.62 | 0.57 |
| Yahoo 2021-05 to 2026-10, breaker | 6.47 vs 13.58 | 0.60 [-0.17, 1.39] | -1.61 | -0.48 | [-8.1, 4.8] | 0.47 | 0.47 |
| Yahoo same, no breaker | 12.84 vs 13.58 | 0.95 [0.20, 1.72] | 3.05 | 0.79 | [-4.9, 11.0] | 0.61 | 0.55 |
| Yahoo held-out 2011-2020, no breaker | 1.68 vs 12.49 | 0.19 [-0.37, 0.82] | -6.65 | -2.85 | [-11.0, -2.2] | 0.69 | 0.71 |
| Yahoo held-out, breaker | -0.93 vs 12.49 | -0.21 [-0.70, 0.32] | -2.30 | -1.78 | [-4.9, -0.2] | 0.07 | 0.08 |
| Yahoo 2011-2026, no breaker | 8.09 vs 13.90 | 0.62 [0.14, 1.12] | -1.43 | -0.67 | [-5.5, 2.8] | 0.67 | 0.64 |

- **Sharpe difference against SPY, IEX to 2026-10:** median +0.24, CI [-0.35, 0.80], positive in 79% of draws. So beating SPY's Sharpe is not established even in-sample.
- **Deflated Sharpe (rough)**, IEX to 2026-10, using trial Sharpe SD 0.123 from joint no-breaker:

| Assumed trials | Benchmark Sharpe | DSR on total Sharpe | DSR on alpha information ratio |
|---:|---:|---:|---:|
| 20 | 0.23 | 0.981 | 0.807 |
| 50 | 0.28 | 0.975 | 0.776 |
| 100 | 0.31 | 0.971 | 0.754 |
| 300 | 0.36 | 0.963 | 0.720 |

### Inferences
- Total-Sharpe DSR passes mainly because stock-market exposure earned a positive return. The alpha-based figures, the relevant ones here, stay below the usual 0.95 bar for every trial count. They are also computed on the favourable IEX, hindsight-universe data, and the trial SD is a neighbourhood estimate.
- Alpha is not distinguishable from zero in-sample and is negative out-of-sample.

### Gaps
- DSR assumes trials are like my perturbations, while the actual search included structural changes. The correct deflation is probably larger.

## Simple comparators

### Takeaway
No comparator below needs 63 parameters. A simple SPY 200-day filter has a similar Sharpe to the honest composite estimate, and just holding the same stock list beat the composite in every period on consolidated data.

### Cited Findings
Yahoo data, 5 bp per side, next-open fills, zero cash yield, same dates `[stats]`. Comparators use a separate vectorized simulator, not `BacktestEngine`, because its stock logic cannot express them. The EW and 12-1 rows use the hindsight list, so treat them as inflated. Turnover is approximate one-way per year. Composite turnover is buys over mean equity, so the definitions differ slightly.

| 2021-05-12 to 2026-10-30 | CAGR | Vol | Sharpe | Max DD | Turnover |
|---|---:|---:|---:|---:|---:|
| Composite, breaker | 6.39 | 11.5 | 0.60 | -17.4 | 6.4 |
| Composite, no breaker | 12.75 | 13.8 | 0.95 | -17.9 | 10.2 |
| Composite on IEX data, continuous | 15.29 | 13.5 | 1.12 | -11.7 | 9.3 |
| SPY buy and hold | 13.28 | 16.7 | 0.85 | -24.5 | 0 |
| SPY 200-day filter | 10.29 | 11.4 | 0.94 | -19.5 | 2.7 |
| SPY 60% / cash 40% | 8.05 | 10.0 | 0.85 | -15.1 | 0.05 |
| 60/40 SPY/AGG | 8.01 | 10.7 | 0.79 | -20.7 | 0.08 |
| RSP buy and hold | 9.05 | 15.8 | 0.65 | -21.4 | 0 |
| EW list, buy and hold | 17.07 | 17.8 | 0.99 | -22.1 | 0 |
| EW list, monthly | 17.43 | 16.6 | 1.07 | -22.2 | 0.36 |
| 12-1 top 10, monthly | 23.99 | 26.2 | 0.97 | -27.5 | 3.3 |
| 12-1 top 6 (decile), monthly | 29.55 | 31.8 | 0.99 | -29.1 | 3.2 |
| Sector 10-month SMA timing | 6.23 | 9.3 | 0.73 | -12.6 | 1.2 |
| Sector 10-month top 3 | 10.94 | 16.3 | 0.74 | -20.7 | 2.9 |

| 2011-01-03 to 2020-07-31 | CAGR | Vol | Sharpe | Max DD | Turnover |
|---|---:|---:|---:|---:|---:|
| Composite, breaker | -0.93 | 4.0 | -0.21 | -15.9 | 0.8 |
| Composite, no breaker | 1.68 | 14.1 | 0.19 | -30.4 | 10.0 |
| SPY buy and hold | 12.61 | 17.2 | 0.78 | -33.7 | 0 |
| SPY 200-day filter | 7.19 | 11.6 | 0.66 | -19.5 | 2.5 |
| SPY 60% / cash 40% | 7.67 | 10.2 | 0.78 | -21.1 | 0.05 |
| 60/40 SPY/AGG | 9.37 | 10.1 | 0.93 | -21.6 | 0.09 |
| RSP buy and hold | 10.58 | 18.6 | 0.63 | -39.1 | 0 |
| EW list, buy and hold | 20.07 | 19.3 | 1.04 | -35.3 | 0 |
| EW list, monthly | 17.36 | 19.0 | 0.94 | -36.2 | 0.28 |
| 12-1 top 10, monthly | 24.55 | 23.4 | 1.05 | -32.3 | 3.1 |
| 12-1 top 6 (decile), monthly | 34.09 | 25.7 | 1.27 | -33.6 | 3.4 |
| Sector 10-month SMA timing | 7.52 | 10.1 | 0.77 | -14.1 | 0.8 |
| Sector 10-month top 3 | 10.48 | 17.2 | 0.67 | -32.4 | 2.8 |

- **Standalone sleeves, iex_oct26 `[oos]`, breaker / no breaker:**
  - Momentum: -0.36% (cash for its last 792 sessions) / 5.46%.
  - Mean reversion: 5.70%, Sharpe 0.93, 12% mean exposure (identical either way).
  - Sector: 3.69% with Sharpe 0.51 (identical either way, starts 2021-08).
  - Stocks only: 14.16% with Sharpe 1.23 / 13.65% with 1.19.
- These differ from the prior audit (sector -1.78%, momentum 7.64%, MR 6.11%). Current code and refetched data changed the paths.

### Inferences
- The sector sleeve lowers the composite's Sharpe (composite 1.06, stocks only 1.23) in the tuning data.
- 12-1 and EW figures cannot be taken as achievable returns because of list hindsight. They are useful only to show that this list had far more return available than the composite captured.

### Gaps
- Zero cash yield understates cash-heavy portfolios, including the SPY/cash mix and the composite. A cash-yield version was not run.

## Live-vs-backtest gaps and status of prior findings

### Takeaway
Most named execution defects from the September audit are fixed in the current code. But the fixes add risk controls the backtest does not model, and my approximation shows they cut historical CAGR from about 13.4% to about 5.6%. So the 14% figure does not describe the current system.

### Cited Findings
**Prior STRATEGY_AUDIT.md findings against current working-tree code**

| Finding | Status | Evidence |
|---|---|---|
| Sector lock blocks rebalance | Fixed in code | `main.py:37-49`: sector runs first with its own `__stock_entries_date__` flow |
| Portfolio peak never initialized | Fixed in code | `strategy/executor.py:96-110`, `utils/broker.py:225-231`. No cash-flow rebase |
| Vol guard reads wrong table | Fixed, fails closed | `strategy/executor.py:15-27,121` |
| Pyramiding bypasses risk | Disabled | `strategy/executor.py:250-251`; no callers found by grep |
| Earnings date parsing | Fixed | `utils/earnings.py:40-45` keeps `datetime.date` |
| Earnings filter removes exit signals | Fixed | `strategy/scanner.py:45-46,90-91` applies it to entries only |
| Earnings data limits | Open | Fails open (`utils/earnings.py:12`), and an upcoming-only calendar can miss the post-earnings window |
| Sector skip-month error | Fixed, in live and engine | `strategy/sector_rotation.py:28-29`, `backtest/engine.py:204-205` |
| Drawdown halt becomes permanent cash | **Open, live and backtest** | `backtest/engine.py:313`, `strategy/executor.py:123`, acknowledged in `SAFETY_CHANGES.md:20` |
| Duplicate submissions / submit treated as fill | Addressed by intent ledger, per `SAFETY_CHANGES.md:7,10`; not re-audited here | |
| Second legacy process trading the account | **Open operationally** | `SAFETY_CHANGES.md:26`, project memory |

- These patches are uncommitted locally (git status), and `SAFETY_CHANGES.md:1` reports EC2 installation on September 14. I did not verify what EC2 runs now.

**Gaps still open between engine and live**
- **No model of live risk controls.** The engine header says so itself (`backtest/engine.py:4-7`).
- **Tiger boosts:** live ranks with them (`main.py:34-35`, `strategy/scorer.py:34,85`); backtest does not (`engine.py:517,519`). Rank order matters in-sample (see fragility section), so this is unvalidated.
- **Earnings filter:** live only.
- **Entry orders:** live uses limits with a 5-minute life; engine assumes the open always fills.
- **Exit sampling:** live uses last-trade prices each minute (`main.py:84,93`); engine uses daily high and low on IEX.
- **Other live-only blocks:** any position missing from state or lacking stop coverage halts all entries (`strategy/executor.py:124`, `strategy/risk.py:39-40`). A foreign process could therefore block entries.

**Approximate effect of live controls, iex_oct26, daily-bar approximation `[oos]`**

| Variant | CAGR | Sharpe | Max DD | Trades | Exposure |
|---|---:|---:|---:|---:|---:|
| Engine baseline | 13.40 | 1.06 | -11.7 | 525 | 72% |
| Vol gate only, breaker | 6.90 | 0.71 | -14.9 | 329 | 47% (cash for last 373 sessions) |
| Vol gate only, no breaker | 11.95 | 1.01 | -15.0 | 472 | 68% |
| Cash and ceiling checks, no drift block, no breaker | 9.55 | 0.93 | -12.5 | 545 | 60% |
| Cash and ceiling checks, with drift block, no breaker | 6.23 | 0.86 | -9.2 | 179 | 33% |
| All controls | 5.62 | 0.84 | -9.6 | 175 | 34% |
| All controls, 10 bp | 2.56 | 0.41 | -10.2 | 171 | 32% |

- The drift block is `strategy/risk.py:67-70`: any position or group that has risen above its ceiling blocks all new entries. Since size is often near the 10% cap (only 2 x ATR risk limits it otherwise), a winner easily trips it. `SAFETY_CHANGES.md:9` notes this behaviour.

### Inferences
- The largest remaining measured gap is the drift block, which cuts trades by about two-thirds. It lowers risk (Sharpe stays 0.84-0.86), but it means the live system is a roughly one-third-invested portfolio with returns far below 14%.
- September's "new entries blocked" log (`SAFETY_CHANGES.md:1`) is consistent with these blocks, but I did not establish which check fired.

### Gaps
- My live-control run is an approximation: no limit-order misses, earnings filter, Tiger boosts or stop-coverage block.
- Exact fills, realized slippage and EC2 state after September were outside this workstream.

## Run log and limitations

### Takeaway
All reported numbers come from the final isolated runs. One batch was discarded, and one stray file remains in the repository.

### Cited Findings
- **Discarded results:** the first batch shared Python workers, so `Config` values leaked between runs (a run labeled as the base config gave 9.79% instead of 13.87%). I fixed this with `maxtasksperchild=1`, reran everything into `out2/`, and used none of the earlier numbers.
- **Lost scratchpad:** the scratchpad disappeared mid-session, so the coordinator's request to reuse its outputs was not possible. Data was refetched and all runs repeated.
- **Stray project file:** when the scratch path was missing, a failed `cd` caused me to write `show.py` (534 bytes, a results printer) into the repo root. This breaks the no-modification rule. An attempt to delete it was denied by the permission system, and I did not try another route. It is untracked and needs manual deletion. Its one execution failed on a missing file and wrote nothing else.
- **Other project changes:** none beyond this notes file, based on git status and on all runs using scratch copies.
- **Skipped:** no runs failed in final batches (0 errors across all batches). A comparator through `BacktestEngine` itself and a cash-yield variant were not done. A separate point-in-time universe test was not possible.
- **Scope note on data:** the Alpaca allowance covered extending prices to October 2026. Pre-2020 history and bond and RSP data came from Yahoo without Alpaca credentials.

### Inferences
- None beyond those above.

### Gaps
- The -2.7% live figure was supplied, not verified, in this workstream.
