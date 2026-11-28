# Live account forensics: Alpaca paper account, launch to 2026-10-30

Conventions used throughout:
- MEASURED = direct arithmetic on broker fills, orders and SIP bars. ESTIMATED = replay, model or assumption. INFERRED = timing evidence, not a broker statement.
- Link labels: [Activities](https://paper-api.alpaca.markets/v2/account/activities), [Orders](https://paper-api.alpaca.markets/v2/orders) (nested=true, status=all), [Positions](https://paper-api.alpaca.markets/v2/positions), [History](https://paper-api.alpaca.markets/v2/account/portfolio/history), [Bars](https://data.alpaca.markets/v2/stocks/bars). These are authenticated API endpoints, so they will not open in a browser.
- Prices are SIP raw daily bars for marks, SIP adjustment=all for returns, 1-minute SIP on fill days. I chose SIP over the suggested IEX because the free key returned it for historical dates. IEX differs from SIP by 15bp on average at the open (max 62bp) on buy days, and 6.5bp at the close across traded symbols since 6/30.
- Round trips are FIFO slices of (buy order, sell order). Fills are aggregated by order from activities, using activity timestamps.
- Reproducibility: the scratchpad was cleared mid-run. I re-pulled the broker data and got identical totals (173 filled orders, 86 slices, realized -$5,850.10). Replays were re-run after the re-pull. The equity, slippage and coverage tables were computed before the clear and were not re-run, but they used the same records. Current scripts: C:\Users\benon\AppData\Local\Temp\claude\c--Users-benon-OneDrive---Princeton-University-Desktop-tradingbot\d6a31979-2e21-48f1-9f92-d4c8b5c47e52\scratchpad\forensics\ (rebuild.py, core.py, a4b.py, a6.py, a7.py).

## Data integrity: do the records reconcile, and can the equity curve be trusted?

### Takeaway
The ledger reconciles to the cent. The broker's daily equity history contains a roughly $10,000 HON valuation artifact on three dates, so the previously reported -12.29% maximum drawdown is not real. The reconstructed close-to-close maximum drawdown is -8.48%, and it is happening now.

### Cited Findings
- MEASURED: cash rebuilt from $100,000 plus all fills, fees and the dividend equals $25,517.05, matching the broker. Realized -$5,850.10 + unrealized +$3,119.95 + fees -$8.74 + dividend +$7.52 = -$2,731.37, equal to the equity change to $97,268.63. — [Activities](https://paper-api.alpaca.markets/v2/account/activities); [Positions](https://paper-api.alpaca.markets/v2/positions)
- MEASURED: the account was created 2026-02-25, not 02-24, and the first fill was 2026-03-02. Returns below use the 2/24 close as the base; the account was flat until 3/2. — [Activities](https://paper-api.alpaca.markets/v2/account/activities)
- MEASURED: history timestamps are stamped one calendar day late (a Saturday 10/31 point holds the 10/30 close). After aligning, reconstructed equity equals the broker on most days (median difference $0). — [History](https://paper-api.alpaca.markets/v2/account/portfolio/history)
- MEASURED: the broker is about $10,000 below reconstruction on 6/29, 7/7 and 7/8. These are days HON was held after its 6/29 corporate-action date, and the gap is about the full value of the HON position. Broker 92,583 versus reconstructed 102,499 on 7/8. Smaller differences: -$931 on 6/2, and +$1,625 on 7/29, where the broker repeats the prior day's value. — [History](https://paper-api.alpaca.markets/v2/account/portfolio/history); [Bars](https://data.alpaca.markets/v2/stocks/bars)
- MEASURED: true equity peak was $106,015 at the 8/12 close, trough $97,030 at the 10/29 close (-8.48%). The -12.2853% figure in [ALPACA_RECONCILIATION.md](ALPACA_RECONCILIATION.md) comes from the 7/8 artifact; that file itself flagged the marks as unverified.
- MEASURED: Alpaca's adjustment=split series doubles HON before 6/29, while raw bars and fills are not doubled. Using it produces a false +$10,000 May gain. All marks here use raw bars. No fill falls outside its raw SIP daily range (+/-0.3%). — [Bars](https://data.alpaca.markets/v2/stocks/bars)
- MEASURED: only one dividend was ever credited ($7.52, TMO), despite holdings across many ex-dates. — [Activities](https://paper-api.alpaca.markets/v2/account/activities)

### Inferences
- The July "crisis" drawdown in earlier audits did not happen in economic terms. The real damage starts after 8/12.
- Some of the SPY shortfall (about $619) may be a paper-account dividend quirk rather than a trading result.

### Gaps
- Alpaca does not explain the HON marks. The zero-mark explanation is inferred from the size of the gap.

## Return versus benchmarks, beta, alpha, exposure: is the gap low exposure or bad selection?

### Takeaway
Account -2.73% versus SPY +10.81%. The gap has two distinct phases: before July it is almost entirely low exposure, and after June it is almost entirely stock selection.

### Cited Findings
MEASURED monthly returns (%) — [Bars](https://data.alpaca.markets/v2/stocks/bars); [Activities](https://paper-api.alpaca.markets/v2/account/activities):

| Month | Account | SPY | RSP | EW 11 SPDR | QQQ | EW traded names* | Avg gross | Excess vs SPY |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Feb (stub) | 0.00 | -0.20 | 0.74 | 0.59 | -0.10 | 0.15 | 0.00 | 0.20 |
| Mar | 0.24 | -4.93 | -5.97 | -4.59 | -4.84 | -1.84 | 0.15 | 5.17 |
| Apr | 2.16 | 10.51 | 6.01 | 5.49 | 15.69 | 11.78 | 0.12 | -8.35 |
| May | 1.68 | 5.26 | 2.65 | 0.61 | 10.57 | 5.37 | 0.32 | -3.58 |
| Jun | 1.18 | -1.03 | 2.28 | 0.77 | -0.15 | 1.11 | 0.37 | 2.21 |
| Jul | -1.74 | 0.03 | 1.05 | 1.11 | -6.57 | 1.40 | 1.02 | -1.77 |
| Aug | 2.15 | 2.68 | 2.04 | 1.70 | 4.18 | 4.26 | 0.91 | -0.53 |
| Sep | -6.13 | -0.33 | -4.83 | -3.74 | 3.32 | -0.54 | 0.77 | -5.80 |
| Oct | -2.01 | -0.91 | 4.95 | 4.61 | -6.66 | -1.57 | 0.59 | -1.10 |
| **Total** | **-2.73** | **10.81** | **8.58** | **6.27** | **13.98** | **21.16** | 0.53 (since 3/2) | **-13.54** |

*EW traded names has look-ahead: the universe is the names the bot actually traded. It is context, not a fair benchmark.

- MEASURED: daily OLS on SPY, 3/2 to 10/30 (n=170): beta 0.22 (SE 0.05), alpha -7.2%/yr (t -0.64), R2 0.09, volatility 9.7%. For 3/2 to 9/11: beta 0.24, alpha -0.6%/yr. For 7/1 to 10/30: beta 0.37, alpha -24.4%/yr (t -1.24). For 9/14 to 10/30: beta 0.07, alpha -35.6%/yr (t -1.06). None of the alphas is statistically distinguishable from zero. — [Bars](https://data.alpaca.markets/v2/stocks/bars)
- MEASURED: gross exposure averaged 0.53 (median 0.49). There were 48 days under 0.2 gross. Gross was above 1.0 on 10.6% of days (max 1.50 on 7/8). Cash was negative on 18 days (min -$51,535 on 7/7). — [Activities](https://paper-api.alpaca.markets/v2/account/activities)

Daily dollar attribution, MEASURED identity with benchmark return assumptions. Each day's holdings at the prior close are split into market (SPY), sector (GICS SPDR minus SPY), and stock (name minus SPDR). Trade-day effects are fill versus close. It sums exactly to -$2,731.

| Component | Launch to 6/30 | 6/30 to 10/30 | Total | Share of SPY gap |
|---|---:|---:|---:|---:|
| Market at actual exposure | +3,875 | +1,651 | +5,526 | in benchmark |
| Idle cash vs SPY (foregone) | -5,553 | -71 | -5,624 | 41% |
| Sector allocation | +1,483 | -744 | +739 | -5% |
| Stock selection, overnight holdings | +1,146 | -8,492 | -7,346 | 53% |
| Buy fill to same-day close | -1,369 | -51 | -1,420 | 10% |
| Sell fill vs same-day close | +388 | +1 | +389 | -3% |
| Dividends not credited, fees, net | -173 | -446 | -620 | 4% |
| **Account P&L** | **+5,350** | **-8,082** | **-2,731** | gap to SPY -13,881 |

The idle-cash row is a comparison to SPY and is not part of the account P&L sum. SPY dollars on running equity are +$11,150, slightly above the compounded +10.81% on $100k.

- MEASURED segments: launch to 9/11: account +2.36%, SPY +11.79%, gross 0.50, stock selection -$47. 9/11 to 10/30: account -4.98%, SPY -0.88%, RSP +1.98%, gross 0.63; of -$5,092, stock selection -$7,299, sector +$2,044, market -$226, buy/sell day terms +$444, dividend gap -$58, idle cash +$533 relative to SPY (SPY fell, so cash helped).

### Inferences
- Measured from peak, the loss is a selection loss, not an exposure loss, since gross was 0.6 to 1.0 from July on.
- Exposure explains the shortfall to SPY, not the loss of capital. Low exposure in April and May cost returns but lost no money.
- The account made no significant alpha even in its good period: trips closed before 7/1 earned $4,258 where the same dollars and dates in the sector ETFs would have earned $4,484.

### Gaps
- Attribution is close-to-close and ignores compounding and intraday path. 35 days in the conflict window is too short for a meaningful alpha test.

## Round-trip statistics: when did expectancy turn negative?

### Takeaway
All 86 slices: -$5,850, win 34%, profit factor 0.76. Expectancy was positive for trades closed through June, weakened in July, and has been clearly negative since September. Payoff ratio fell below 1 in September and October.

### Cited Findings
MEASURED — [Activities](https://paper-api.alpaca.markets/v2/account/activities); [Orders](https://paper-api.alpaca.markets/v2/orders):

- Preliminary figures verified: 61 trips, -$9,944, 26% win, +$543/-$414 are lots bought on or after 7/1. Sold by tb2: 19 slices, -$4,965 (reproduced). Lots sold on or after 7/1 including older lots: 69 slices, -$10,109.

| By exit month | n | P&L | Win% | Avg win | Avg loss | Expectancy | Payoff | PF |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Apr | 3 | +1,766 | 100 | 589 | - | +589 | - | - |
| May | 3 | -24 | 33 | 1,008 | -516 | -8 | 1.95 | 0.98 |
| Jun | 11 | +2,516 | 45 | 949 | -372 | +229 | 2.55 | 2.13 |
| Jul | 17 | -1,598 | 24 | 809 | -372 | -94 | 2.18 | 0.67 |
| Aug | 12 | +1,188 | 42 | 860 | -445 | +99 | 1.93 | 1.38 |
| Sep | 22 | -4,873 | 32 | 350 | -488 | -222 | 0.72 | 0.33 |
| Oct | 18 | -4,826 | 22 | 344 | -443 | -268 | 0.78 | 0.22 |

- By entry month, expectancy: Mar +589, Apr +1,008, May +316, Jun -38, Jul -36, Aug -100, Sep -191, Oct -381 (later months are right-censored by open winners).
- Rolling 15-slice expectancy first went negative 7/9 and was last positive 9/1. Cumulative realized P&L peaked at +$5,073 on 6/3.

| By exit type | n | P&L | Win% | Expectancy |
|---|---:|---:|---:|---:|
| Bracket target | 7 | +9,010 | 100 | +1,287 |
| Bracket stop | 16 | -7,589 | 0 | -474 |
| Simple stop (tb2) | 3 | -1,501 | 0 | -500 |
| Market, open 13:30-13:45 | 16 | -588 | 44 | -37 |
| Market, 16:00-16:05 | 28 | -2,259 | 36 | -81 |
| Market, other | 16 | -2,923 | 31 | -183 |

| By process (seller and era) | n | P&L | Win% | PF |
|---|---:|---:|---:|---:|
| UUID, sold before 9/15 | 58 | -522 | 36 | 0.97 |
| UUID, sold 9/15 or later | 9 | -363 | 11 | 0.84 |
| tb2 | 19 | -4,965 | 37 | 0.26 |

| By holding period (trading days) | n | P&L | Win% | Expectancy |
|---|---:|---:|---:|---:|
| Same day | 13 | -476 | 31 | -37 |
| 1-2 | 16 | -6,922 | 0 | -433 |
| 3-5 | 15 | -3,257 | 27 | -217 |
| 6-10 | 17 | -1,662 | 24 | -98 |
| 11-20 | 10 | -231 | 50 | -23 |
| Over 20 | 15 | +6,696 | 80 | +446 |

| By GICS sector (my mapping) | n | P&L | PF |
|---|---:|---:|---:|
| Financials | 15 | +4,009 | 5.05 |
| Comm | 3 | +1,531 | 3.85 |
| Health | 10 | +305 | 1.16 |
| Cons staples | 4 | -624 | 0.18 |
| Real estate | 3 | -1,144 | 0 |
| Materials | 7 | -1,145 | 0.65 |
| Cons disc | 4 | -1,248 | 0 |
| Industrials | 15 | -1,485 | 0.60 |
| Energy | 9 | -2,184 | 0.18 |
| Tech | 16 | -3,866 | 0.54 |

Dollar-weighted returns by exit period:

| Exit period | n | P&L | Mean return | Excess vs SPY | Excess vs sector | SPY same $ | Sector same $ |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before 7/1 | 17 | +4,258 | +3.28% | +1.32 | +0.40 | +3,203 | +4,484 |
| 7/1 to 9/14 | 41 | -4,780 | -0.94% | -1.49 | -1.05 | +2,598 | -273 |
| 9/15 on | 28 | -5,328 | -2.04% | -2.17 | -2.21 | +431 | -20 |

### Inferences
- Short holds carry the loss because losing trades get stopped within days, not because same-day churn is expensive. Holding-period statistics are biased: winners survive longer by construction, so they do not show that longer holding would help (see counterfactuals).
- The tb2 row looks worst partly because of what it inherited and when it operated; 52% of it is one NOW gap.

### Gaps
- Sell-side process labels before 9/15 cannot separate UUID processes reliably.

## Excess return, post-exit drift, and entry extension: did exits sell lows, did entries chase?

### Takeaway
Exits did not sell near lows on average; stocks kept underperforming after exit. Entries were extended relative to the same names' norm, and the most extended entries lost the most. No immediate next-day reversal appears; the shortfall builds over 3 to 20 days.

### Cited Findings
Post-exit, from exit fill, MEASURED with SPY at the 5-minute bar of the exit — [Bars](https://data.alpaca.markets/v2/stocks/bars):

| Group | n | +5d ret / xSPY | +10d ret / xSPY | +20d ret / xSPY | Mean position in +/-5d range |
|---|---:|---:|---:|---:|---:|
| All | 86 | -1.35 / -1.50 | -1.98 / -2.22 | -1.49 / -2.31 | 0.43 |
| Losers | 57 | -0.61 / -0.77 | -1.60 / -1.58 | -0.70 / -1.30 | 0.35 |
| Winners | 29 | -2.85 / -3.00 | -2.76 / -3.54 | -2.87 / -4.08 | 0.58 |
| tb2 | 19 | -2.29 / -2.50 (n=16) | -3.00 / -3.23 (n=13) | +5.47 / +5.08 (n=8) | 0.38 |
| UUID before 9/15 | 58 | -0.87 / -1.01 | -1.31 / -1.58 | -2.39 / -3.33 | 0.43 |
| UUID 9/15 on | 9 | -2.90 / -3.11 (n=8) | -5.18 / -5.21 (n=8) | -2.60 / -2.34 (n=3) | 0.49 |
| Stops (all) | 19 | +0.67 / +0.64 | -1.57 / -0.90 | -0.98 / -1.71 (n=16) | 0.31 |
| Bracket targets | 7 | -4.21 / -5.96 | -5.70 / -7.70 | -5.87 / -7.46 | 0.77 |

- 26% of exits were in the lowest quartile of the +/-5 day range, about what chance gives. Stop exits were 32%. Stops bounce modestly over 5 days (68% up), then the bounce fades by 10 days.
- Entry state on the prior close, MEASURED: mean distance above SMA50 +5.7%, trailing 5-day +2.7%, trailing 20-day +6.5%, RSI 58. Baseline for the same names on all days since 3/1: +2.8%, +0.6%, +2.7%.

| Entry distance above SMA50 | n | P&L | Expectancy | Win% | +5d xSPY | +20d xSPY |
|---|---:|---:|---:|---:|---:|---:|
| Below SMA50 | 16 | +3,091 | +193 | 50 | -0.7% | -3.3% |
| 0 to 5% | 31 | +1,702 | +55 | 42 | +0.1% | -0.7% |
| 5 to 10% | 25 | -131 | -5 | 36 | -1.0% | -2.8% |
| 10 to 20% | 15 | -5,959 | -397 | 27 | -2.1% | +0.6% |
| Over 20% | 7 | -1,433 | -205 | 14 | -6.1% | -13.1% |

- Trailing 5-day over +7%: 20 lots, -$5,840. Trailing 20-day over +15%: 11 lots, -$2,783, win 18%. Correlation of lot return with entry distance -0.28, with trailing 20-day -0.18 (n=94).
- Forward excess versus SPY from the entry fill, regardless of how the trade exited, MEASURED mean with date-clustered bootstrap 95% CI:

| Set | +1d | +5d | +10d | +20d | +60d |
|---|---:|---:|---:|---:|---:|
| All lots | +0.08 | -1.18 (-2.58, +0.18) | -1.32 (-3.04, +0.21) | -2.60 (-4.88, -0.45), n=77 | -2.63 (-5.94, +1.53), n=42 |
| Momentum since 7/2 | +0.27 | -1.22 | -1.41 | -2.57 (-6.54, +0.62), n=40 | -6.51 (-10.99, -0.13), n=12 |
| Mean reversion since 7/2 | -0.68 | -1.42 | -2.24 | -5.00 (-10.82, -0.94), n=11 | +0.78, n=6 |
| Entered before 7/2 | +0.19 | -1.04 | -0.34 | -0.78 (-3.66, +2.79) | -1.54 |
| Entered 7/2 to 9/14 | +0.38 | -0.48 | -0.79 | -2.41 (-5.88, +0.56) | -4.08 |
| Entered 9/15 on | -0.42 | -2.33 | -3.22 | -6.24 (-12.78, -0.34), n=14 | - |

- Versus the sector ETF at +20d, all lots: -2.40% (CI -4.15, -0.95). Same-names baseline over all days versus SPY: +0.28% at 5d, +0.55% at 10d, +1.08% at 20d, +3.71% at 60d.

### Inferences
- The exit question is largely closed: on these records selling did not, on average, cost money, including tb2's selling up to 10 days. tb2's positive 20-day figure is 8 trades, dominated by NOW (+23%) and COP (+14%).
- Entries, not exits, carry the measurable weakness. The evidence is modest: overlapping windows, one market regime, a limited number of distinct entry dates, and the baseline has look-ahead.
- The extension pattern is consistent with chasing, but the sample is small and NOW alone is a large part of the 10 to 20% bucket's losses.

### Gaps
- There is no ex-ante universe baseline here, so the +1.08% baseline is an upper-bound comparator. Reversal-proneness is not tested against a matched control.

## Execution: what did open-price buying cost?

### Takeaway
Implementation cost is small, about $1,200 in total. Buying at the open was neutral versus the day's VWAP over the full history, but somewhat costly in the conflict window. Execution is not a primary driver.

### Cited Findings
MEASURED, cost positive means worse than the reference — [Orders](https://paper-api.alpaca.markets/v2/orders); [Bars](https://data.alpaca.markets/v2/stocks/bars):

| Group | n | Notional | vs fill-minute VWAP | vs official open | vs day VWAP | vs close | vs prior close |
|---|---:|---:|---:|---:|---:|---:|---:|
| Buys filled 13:30-13:45 | 64 | $592,565 | $554 (9.4bp) | $516 (8.7bp) | -$16 (-0.3bp) | $571 (9.6bp) | $2,227 (37.6bp) |
| ...of which before 9/15 | 33 | $337,343 | $318 (9.4bp) | $250 (7.4bp) | -$525 (-15.6bp) | -$398 (-11.8bp) | $648 (19.2bp) |
| ...of which 9/15 on | 31 | $255,223 | $236 (9.3bp) | $267 (10.4bp) | $509 (20.0bp) | $969 (38.0bp) | $1,578 (61.8bp) |
| All market buys | 94 | $915,251 | $663 (7.2bp) | n/a | $1,028 (11.2bp) | $1,420 (15.5bp) | n/a |
| Market sells | 53 | $581,481 | $418 (7.2bp) | n/a | -$101 | -$949 (better than close) | n/a |

- Stop fills: 19 orders, total -$117 versus stop price. This includes one +$167 anomaly (JNJ 7/15 filled above its stop). Paper stops fill close to stop price; only FCX on 9/1 opened through its stops.
- Open-window buys: median fill 13:32 UTC, median submit-to-last-fill latency 137 seconds (240s before 9/15, 72s after), max 672s. 58% had multiple partial fills. Open-to-close drift on entry days -0.01%, SPY -0.10%.
- Not all buys are at the open. 30 of 94 market buys filled after 13:45, mostly before August (e.g. 16:13-16:18 baskets on 7/2).

### Inferences
- The 1-minute VWAP gives about $1,081 across buys and sells, plus $117 on stops. That is roughly 7 to 8bp per side.
- These are simulated paper fills. Real fills at the open, particularly in the first minutes, could differ. These numbers are not evidence of live execution cost.

### Gaps
- No quote-level (NBBO) test was done. Arrival-price comparison uses the 1-minute bar at submit.

## Stop failures, NOW, unprotected positions, duplicates, concentration: did risk management fail?

### Takeaway
Stops largely worked as orders. Only 3 slices lost over 8%, totalling -$4,895. NOW on 10/29 was an overnight gap; its stop was live until after the open, then apparently cancelled by tb2, but cancellation changed the result by only about $0 to $420. The real risk-control failures were position concentration, pyramiding, and unstopped sector ETFs.

### Cited Findings
Losses over 8%, MEASURED — [Orders](https://paper-api.alpaca.markets/v2/orders); [Bars](https://data.alpaca.markets/v2/stocks/bars):

| Trade | Qty | Buy to sell | Return | P&L | Stop | What happened |
|---|---:|---|---:|---:|---:|---|
| NOW 10/22-10/29 | 64 | 154.56 to 114.35 | -26.0% | -$2,573 | 142.06 | Gap open; tb2 market sell |
| XLK 6/29-7/28 | 85 | 185.17 to 168.23 | -9.1% | -$1,440 | none | ETF order had no stop; slow decline over 20 days; market sell |
| NOW 9/15-9/28 | 72 | 140.75 to 128.50 | -8.7% | -$882 | 128.42 | Open gap of -4.3% near the stop; tb2 sold 8c above the stop price |

- 19 slices lost at least 5%, totalling -$15,128. Stop distance for momentum entries had a median of 4.5% (range 2.2% to 12%).

NOW timeline, MEASURED except where marked:
- 10/28 close 150.13. 10/29 pre-market about 121.7 at 13:00 UTC. Official open 120.905 (gap -19.5%). 1-minute lows 118.26 at 13:30, 117.51 at 13:31, 115.17 at 13:32, 113.62 at 13:33. Close 109.67 (-26.9%), and 105.12 on 10/30.
- Target leg cancelled 13:30:07. Stop leg 142.06, status held, cancelled 13:31:07. tb2 market sell submitted 13:31:39, cancelled 13:31:42. tb2 market sell resubmitted 13:32:34, filled 13:33:18 to 13:33:56 at 114.35 average.
- INFERRED: tb2 cancelled the legs. Alpaca does not record who cancels, but the cancellation immediately precedes tb2's sell, and tb2's executor issues cancel-then-close (strategy/executor.py `_check_position`). Note a UUID sell (DE, 10/1) shows the same leg pattern, so timing alone is not conclusive.
- ESTIMATED: a stop live and filled at the official open would give -$2,154, versus actual -$2,573: at most $419 of cost. Other gapped paper stops (FCX and BLK on 9/1) filled about 3 to 4 minutes after the open, near where the tb2 sell filled, so the true cost may be about $0. Compared with the stop price (-$800), -$1,773 is gap risk that no stop order could prevent. Holding to the close would be -$2,873, to 10/30 -$3,164.
- INTC shows the opposite. tb2 sold it the same day it was bought (10/19) at 94.63. INTC opened at 68.36 on 10/30 (close -28.6%). A bracket holder would have gapped through the 83.91 stop: ESTIMATED -$2,646 versus actual -$45.

Protection coverage, MEASURED at 15:59 ET each day from order lifecycles:
- Position-days uncovered by month: Mar 32/33, Apr 16/25, May 10/64, Jun 10/60, Jul 41/175, Aug 21/137, Sep 20/135, Oct 0/177.
- Uncovered names: JPM (3/2-4/8, original simple order), GS (3/18-4/16, day-TIF legs before the 4/9 GTC fix), AAPL and AVGO (5/22-6/2, legs cancelled and the sell failed with "insufficient qty"; see [logs/tradingbot.log](logs/tradingbot.log) line 7681), XLI/XLE/XLK (ETF orders never had stops), SLB +194 and COP +58 (pyramids, 9/1-9/14).
- Holdover P&L on uncovered shares totalled +$908, gross of -$10,031 on down days. By name: AVGO +1,562, GS +1,423, JPM +421, XLK -1,217, SLB -743, XLI -717. Unprotected shares did not on net lose money.
- All 9 current positions have stops: AAPL, APD, BLK, CVX on bracket legs; KO, PFE, RTX, V, XOM on tb2 simple stops.
- Leg cancellations on filled parents (68): 7 OCO after target, 14 partial-parent cancels, 12 just before a tb2 sell, 24 just before a UUID sell, 11 with no sell within 3 minutes. Those 11 include the 13:31 cancels before 16:00 sells on 7/31 AAPL, 8/4 UNH, 8/14 AMZN, 8/21 BAC (about 2.5 hours unprotected, matching the "available: 0" retry failures in [EC2_AUDIT_ADDENDUM.md](EC2_AUDIT_ADDENDUM.md)).
- Since 9/15, 14 UUID bracket parents were cancelled seconds after a partial fill (1 to 47s), with $46,098 of notional unfilled. In 12 cases a tb2 stop at the same price followed within 51 to 66 seconds, in two within 2 seconds. Target legs were lost in all 14, but no target had been reached by 10/30 in the replay. This is a material tb2 interference, but brief as a protection gap.

Duplicates and concentration, MEASURED:
- 9 duplicate pairs (same symbol and quantity, under 3 minutes apart): JNJ 6/9, JPM 6/18, GOOGL 7/24, SLB, COP, C, EQIX on 8/17, FCX and BLK on 8/26. Second-lot P&L sums to +$17 net: +$2,036 and -$2,019 gross. Since 8/17 alone the second lots net -$1,470.
- Pyramids: SLB +194 at 58.35 (9/1) lost $856; COP +58 at 137.35 (9/2) lost $582. Total -$1,437. Both are in the EC2 logs. See [EC2_AUDIT_ADDENDUM.md](EC2_AUDIT_ADDENDUM.md).
- Single-name weight peaked at 32.3% (SLB). 441 of 806 position-days were over 10%, 138 over 15%, 20 over 25%. COP plus SLB reached 61.5% from 9/2. GICS sector over 25% on 56 of 174 days; Energy peaked at 61.7%, against a configured 25% cap ([config/settings.py](config/settings.py)).
- Worst overnight position-days: NOW 10/29 -$2,589, COP 9/16 -$1,927, SLB 9/14 -$1,595, SLB 9/1 -$1,145, AMAT 7/1 -$1,081, COP 9/21 -$955. The 15 worst total -$15,640. Six position-days with an open gap of -4% or worse total -$6,143.
- MEASURED 9/11 to 10/30 P&L by name: NOW -$3,455, COP -$2,227, SLB -$1,234 (sum -$6,916, more than the whole -$5,092). Largest offsets CVX +$1,378, QCOM +$1,214.

### Inferences
- COP and SLB's decline hurt because of size, which is a sizing and risk-control failure, not a stop failure. Over their full life both were small losers (COP -$281, SLB -$673); the window figure reflects earlier gains given back.
- An earnings filter could not be verified to have acted on NOW. [utils/earnings.py](utils/earnings.py) defaults to a 5-day pre-earnings blackout. If the event was after the 10/28 close, a 10/22 entry would sit just outside it (6 days). That is a hypothesis, since the running legacy code is unknown.

### Gaps
- Earnings dates are unverified: the allowed v2 endpoints have no calendar. The 10/29 NOW and 10/30 INTC moves are described as gaps; "earnings" is an inference from size and timing.
- Only INFERRED attribution is possible for who cancelled what. Alpaca records no canceller.

## Sleeves: were the sector ETF sleeve and mean reversion actually traded?

### Takeaway
The sector sleeve traded exactly once, on 6/29, and lost $2,368. Mean reversion traded 14 times since 7/2, made +$1,348, entirely from one GOOGL double lot. Momentum since 7/2 is the losing sleeve at -$6,735.

### Cited Findings
- MEASURED by order: entry-lot P&L sums to -$2,730 — [Orders](https://paper-api.alpaca.markets/v2/orders):

| Sleeve (classification) | Lots | P&L | Notional | Win% |
|---|---:|---:|---:|---:|
| Before 7/2 overhaul, bracket | 20 | +6,045 | $204,546 | 55 |
| Momentum since 7/2 (target about 1.20x fill) | 54 | -6,735 | $493,441 | 33 |
| ...entered 7/2 to 9/11 | 27 | -4,446 | | |
| ...entered 9/14 on | 27 | -2,289 | | |
| Mean reversion since 7/2 (target about 1.10x fill) | 14 | +1,348 | $140,847 | 36 |
| Sector ETF (6/29) | 3 | -2,368 | $47,263 | 0 |
| Simple orders (JPM +$416, SLB and COP pyramids) | 3 | -1,021 | $29,154 | 33 |

- Classification check: the target-ratio split is consistent with every candidate tag available in logs (14 of 14 momentum, 3 of 3 mean reversion). Tags are missing for the rest, including all entries after 9/12, so post-9/12 labels are ESTIMATED. Config: MOM_TAKE_PROFIT_PCT 0.20 and MR_TAKE_PROFIT_PCT 0.10 in [config/settings.py](config/settings.py).
- ETFs: XLE -$267 (3 days), XLK -$1,440 (20 days), XLI -$661 (49 days, closed by a 45-day time exit logged on the laptop 9/7, filled 9/8). 15% weight each, no stops. None since. Consistent with [EC2_AUDIT_ADDENDUM.md](EC2_AUDIT_ADDENDUM.md) item 5.
- Mean reversion: GOOGL 7/24 double lot +$2,068, so -$720 excluding it. 10 of 14 slices exited the same day, mostly at about noon ET. Three such exits (SBUX 9/11, BLK 9/11, SBUX 9/14) were UUID sells that predate tb2's first order (9/15 13:30:39). tb2 sold 5 for a net +$15.
- Legacy UUID entries since 9/14 carry the post-overhaul 1.20x/1.10x target structure.

### Inferences
- The UUID buyer since 9/14 appears to run post-7/2 code. So "legacy" does not imply an older strategy.
- The pre-overhaul profit should not be read as proof the old rules were better: smaller sample, strong April-May market, and forward excess not distinguishable from zero. It is a confound, not a finding about rule quality.
- MR was never tested at its intended holding period here, because most trades were closed the same day. Forward results say little for or against it (+20d n=11).

### Gaps
- Which sleeve the 20 pre-overhaul lots came from is untagged in logs.

## Counterfactuals: no tb2 interventions, and fixed holds

### Takeaway
Removing tb2 changes the result by an estimated +$1,800 to +$4,700, but this depends entirely on one COP sale that looks like an ordinary 10% trailing stop. Excluding COP, tb2's interventions net saved money. Even the best replay leaves the account about +2%, far below SPY. Fixed 20-day and 60-day holds of the same entries are far worse.

### Cited Findings
ESTIMATED, replaying bracket legs on 1-minute bars on entry day, then daily bars. Gaps fill at the open; same-bar conflict assumes the stop first (assuming the target first changed nothing). Open replays are marked at the 10/30 close. No capital limits. Actual lot P&L is -$2,730. — [Bars](https://data.alpaca.markets/v2/stocks/bars); [Orders](https://paper-api.alpaca.markets/v2/orders):

| Scenario | P&L | vs actual |
|---|---:|---:|
| A1: Same lots; tb2-touched lots held to original legs | -953 | +1,777 |
| A2: A1, and drop re-entries while replayed position still open | +323 | +3,053 |
| A3: A2, and full order size on 14 partial-cancelled parents | +1,949 | +4,680 |
| A4: A2, and UUID market sells since 9/14 also go to legs | -276 | +2,454 |
| A5: A2, with a 20 trading-day cap on replayed lots | -4,283 | -1,553 |
| A6: Legs for all entries since launch | +155 | +2,885 |

Largest lot differences in A1 versus actual:

| Lot | Actual | Replay | Difference | Note |
|---|---:|---:|---:|---|
| COP (3 lots, 222 sh) | -281 | +5,337 | +5,619 | Two 82-sh lots hit 152.13 target 10/23; 58 sh marked 154.03 |
| TMO 8/20 | +652 | +1,285 | +633 | |
| NOW 10/22 | -2,573 | -2,154 | +419 | |
| AMAT 9/30 | -616 | -755 | -140 | |
| TGT 8/20 | -306 | -580 | -274 | |
| ETN 10/20 and 10/21 | +39 | -840 | -879 | |
| BAC 9/21 | -10 | -375 | -365 | |
| MS 9/16 | +31 | -476 | -508 | |
| INTC 10/19 | -45 | -2,646 | -2,601 | Gap on 10/30 |

- A1 excluding COP: -$3,842 relative to actual. A2: -$2,566. A3: -$939. That is, tb2 net helped under each variant once COP is removed.
- MEASURED COP check: the high from 8/17 to 9/21 was 141.62; 90% of that is 127.46. tb2 sold at 127.32 (filled 14:47 UTC, not a scheduled check time). This approximately matches MOM_TRAIL_STOP_PCT 0.10 in [config/settings.py](config/settings.py) (INFERRED; the bot's sampled high water mark may differ from the bar high).
- Unfilled partial-cancel shares under legs: ESTIMATED +$1,599, of which ABBV +$812.
- Fixed hold from each entry fill, exact quantities, no capital limit, price return, ESTIMATED:

| Hold | P&L | Same $ in SPY | Same $ in sector | Lots truncated at 10/30 | Implied mean / max position value |
|---|---:|---:|---:|---:|---:|
| 5d | -7,889 | +3,155 | +2,028 | 4 | |
| 10d | -16,272 | +1,239 | +425 | 8 | |
| 20d | -22,852 | +2,014 | +3,821 | 17 | $97k / $297k |
| 60d | -17,725 | +8,282 | +20,811 | 52 | $240k / $523k |

- Entries before 9/14 only, untruncated at 20d: -$7,437, actual -$426, SPY +$3,551. Entries from 9/14 at 20d: -$15,415 (17 of 33 truncated), which includes NOW and INTC.

### Inferences
- The actual stops and exits appear to have improved on passively holding these entries by a wide margin. Stops and targets are protecting the account from its entries.
- A5 shows the replay is sensitive. The result hinges on COP surviving to its target.
- The 60-day row needs well over 100% gross and is meaningful only per dollar of entries.

### Gaps
- The replay cannot know what the legacy process's own market exits would have been for lots tb2 sold. It held those lots to legs only, likely overstating holding time. UUID sold 9 slices on its own after 9/15, so it does exit discretionally. Removing tb2 might also have changed legacy behaviour through its held-positions check and cash floor. Daily-bar ordering is approximate. Fixed-hold results mix raw price P&L with total-return benchmarks; dividends would add little.

## How much loss is the two-process conflict versus the signal?

### Takeaway
Evidence does not support churn from the conflict as the main cause. Direct conflict cost that can be shown is small, and a replay gives a range that spans zero once one COP sale is reclassified. The stronger evidence points at entry selection since July, position size in COP and SLB, and overnight gaps. I cannot state a precise share. The honest range for the tb2-versus-legacy conflict is from net beneficial to about half of the peak-to-now loss, with the weight of evidence toward the low end.

### Cited Findings
Attribution, labelled by evidence strength:

| Cause | Amount | Basis |
|---|---:|---|
| **Signal or entry selection** | | |
| Stock selection on holdings, 6/30 to 10/30 | -$8,492 | MEASURED, vs sector; contains size effects and gaps |
| Momentum lots since 7/2 | -$6,735 | MEASURED |
| Forward excess vs SPY at +20d | -2.6% per lot (CI -4.9, -0.45) | MEASURED, independent of exits; time-clustered |
| Sector ETF sleeve (a one-off) | -$2,368 | MEASURED; also a risk issue (no stops) |
| **Risk management** | | |
| Pyramids, SLB and COP | -$1,437 | MEASURED |
| NOW 10/29 loss below the stop price | -$1,773 | MEASURED; gap risk |
| COP plus SLB, 9/11 to exit, at 40% to 61% weight | -$3,461 | MEASURED; overlaps stock selection; prior gains given back |
| **Execution** | | |
| Fill vs 1-minute VWAP, buys and sells, plus stop slippage | about -$1,200 | MEASURED on simulated fills |
| **Two-process conflict** | | |
| Same-day tb2 round trips | -$255 | MEASURED |
| Same-day trips, all processes | -$476 | MEASURED |
| Duplicate second lots | +$17 net; -$1,470 since 8/17 | MEASURED; 8/17 pair is EC2-logged lot plus unlogged lot |
| Sell-then-rebuy re-entries: TMO 10/6 and 10/7 | -$703 | MEASURED |
| Replay: remove tb2 | cost $1,777 to $4,680 with COP; benefit $939 to $3,842 excluding COP | ESTIMATED |
| **Benchmark-only** | | |
| Low exposure | -$5,624 vs SPY | MEASURED; no capital lost |
| Dividends not credited | about -$619 | ESTIMATED from adjusted vs raw |

These rows overlap and are not additive. The additive decompositions are the daily attribution table and the sleeve table above.

Timeline evidence, MEASURED:
- Peak to now, 8/12 to 10/30: -$8,746, SPY -1.93%. Worst names over this span: NOW -$3,455, EQIX -$1,144, ETN -$1,045, XLI -$931, BLK -$894, SLB -$673.
- tb2's first order was 9/15 13:30:39. Of the -$8,746, -$3,654 occurred by the 9/11 close, before tb2 existed.
- The memory note's -4.65% for Aug 13 to Sep 26 ([memory note](file:///C:/Users/benon/.claude/projects/c--Users-benon-OneDrive---Princeton-University-Desktop-tradingbot/memory/rogue-legacy-trader.md)) reproduces as the 8/12 close to 9/25 close. Of that -$4,934, -$3,654 (74%) predates tb2.
- Lots entered from 9/14: 33 lots, -$2,304 (9 open). The remainder of the -$5,092 window loss (about -$2,788) is on lots carried in or marks at the start.
- tb2's -$4,965 excluding NOW 10/29 is -$2,392. 14 of 19 tb2 slices sold above the original stop leg. The other 5 are three tb2 stop fills within 3 cents of the original stop price, the COP pyramid (no leg), and the NOW gap.
- tb2's same-day noon sells were followed by declines (+5d: MS -4.5%, BAC -4.2%, INTC -4.4%), while ETN was flat (+0.3%, +0.4%). RTX has no 5-day data yet.

Conflict with earlier statements:
- The statement that churn from the conflict was the main cause is contradicted on measurement: same-day trips total -$476 and buy/sell day terms were +$444 in the conflict window.
- The preliminary note that "held 1+ day" losses dominate is verified, and it argues against churn rather than for it.
- The memory note also credits "earlier pyramid adds and duplicate baskets". Pyramid losses are confirmed. Duplicate baskets did raise concentration before the drop, but their lifetime net P&L is about zero.

### Inferences
- Overlapping processes predate tb2. The 8/17 and 8/26 pairs each have one lot in the EC2 journal and one not, and the 7/24 GOOGL pair has one in the local log. "Unlogged" alone is weak evidence (journal coverage starts 8/13), but the pairs support [ALPACA_RECONCILIATION.md](ALPACA_RECONCILIATION.md). UUID therefore does not identify a single process before 9/14.
- Same-day noon exits also appear before tb2, so that behaviour isn't unique to tb2.
- Conflict effects outside any replay exist: entry-size truncation (mixed outcome), lost targets, and the fact that every entry since 9/14 came from a process nobody intended to run. Entry quality since 9/14 tells us about that process's code, not about the tb2 release, which has placed zero buys. The live record contains no evidence on the tb2 release's own signal.
- Signal versus market regime is unresolved. Traded names fell equal-weight -2.19% (9/11 to 10/30), while RSP rose +1.98%. About 8 months and one regime cannot separate a broken signal from a bad period for it. Most of the negative entry result comes after August, with NOW and INTC gaps prominent.

### Gaps
- The identity and code of the UUID process remain unknown. Logs stop at 9/7 locally and 9/12 for EC2.
- No live logs were available for 9/13 to 10/30, so tb2 exit reasons are inferred from prices and code. The deployed tb2 version is unconfirmed; the local patch that restricts cancels to tb2 orders evidently isn't running, since partial-parent cancels continue through 10/30.
- Sample limits: 86 slices, 94 lots, alphas with t-statistics near 1. Replay results are rough estimates. No precise percentage split should be quoted between conflict and signal.
