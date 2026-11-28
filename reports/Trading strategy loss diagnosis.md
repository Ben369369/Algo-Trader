# Losses trace to entries and sizing, not churn

An earlier assessment in this conversation named the two-process conflict as the main cause of the losses, and **the forensics do not support that**. The evidence points instead to weak entry selection since July, oversized positions in COP and SLB, and overnight gaps such as NOW on 10/29, all on a paper account that stands at **-2.73% against SPY's +10.81%** since launch. The conflict's net effect cannot be pinned down: the estimates run from a net benefit to about half of the $8,746 peak-to-now loss, weighted toward the low end, and no precise split between conflict, signal, size and market regime is defensible. The bigger problem sits outside the live account. On 2011-2020 data the rules were never tuned on, the composite made **1.68% a year against SPY's 12.61%** and finished below all 60 random-pick placebo runs, so the backtest does not establish an edge. The current tb2 release has placed no buys, so its signal has no live record, and any verdict on its rules rests on simulation alone. The priorities are to stop the unidentified buyer, enforce position caps, replace the 10% breaker that strands the portfolio in cash, and then decide whether to repair the strategy at all. On this evidence an index core with at most one simple rule is the stronger default, any repair stays a hypothesis until it passes on unseen data, and 14% is not a target a strategy can deliver in one year.

**How to read the evidence.** MEASURED means arithmetic on broker fills and consolidated price bars. ESTIMATED means a replay or model. JUDGEMENT means the researchers' or my own view. Unlinked account figures come from `live_account_forensics.md` and backtest figures from `strategy_and_backtest_audit.md`, both in `research_notes/Trading strategy loss diagnosis/`. Linked sources are external; several were read only as abstracts or summaries, and I flag the weak ones.

## The live loss is smaller than first reported, and the figures now reconcile

The ledger reconciles to the cent: realized -$5,850.10, unrealized +$3,119.95, fees -$8.74 and a dividend of +$7.52 sum to -$2,731.37, taking equity to $97,268.63 (MEASURED). Where the notes disagree, use the figures below.

| Item | Use | Superseded or conflicting figure | Why |
|---|---|---|---|
| Account start | Created 2/25; first fill 3/2; returns based on the 2/24 close | 2/24 start date | Broker activities. The account was flat until 3/2. SPY shows +10.81% from 2/24 and +9.89% from 2/25 because the base date and data source differ |
| Current return | -2.73% at 10/30 | +2.36% in the latest repo export | The export is stale. It holds the 9/11 close, labelled 9/12 because broker history is stamped one calendar day late |
| Maximum drawdown | -8.48%, $106,015 on 8/12 to $97,030 on 10/29 | -12.29% in `ALPACA_RECONCILIATION.md` | The older figure comes from a roughly $10,000 HON valuation artifact on 6/29, 7/7 and 7/8. The July "crisis" did not happen in economic terms. The cause of the marks is inferred; Alpaca does not explain them |
| Two figures near -12.3% | Keep them apart | -12.29% live, -12.3% backtest | The match is coincidence. One is the artifact above, the other the composite's tuning-window drawdown |
| Aug-Sep loss of -4.65% | 8/12 close to 9/25 close | "Aug 13 to Sep 26" | Same period under the shifted date stamp. 74% of it predates tb2's first order |
| Backtest headline | 12.75% CAGR, Sharpe 0.95, -17.85% drawdown on consolidated data, no breaker; 6.39%, 0.60 with breaker | 14.0%, 1.13, -12.3% | The headline uses IEX prices on the tuning window. IEX lows sit above consolidated lows on about 38% of stock-days, which likely understates stop-outs (inferred) |
| Current live rules | About 5.62%, Sharpe 0.84, -9.6%; 2.56% at 10 bp | 14% | ESTIMATED daily-bar approximation of the live risk controls. The 14% figure never described the current system |
| Actual stop | 2 x ATR, median about 4.5% of price | "About 6%" in some notes | The flat 6% only applies to adopted positions with no stop. Sector ETFs have no stop by rule, so their uncovered days are a design choice, not an order failure |
| Momentum ETFs, year to 10/30 | MTUM about +14.1%, SPMO about +14.9% | 27-28% on Yahoo tables | Those tables hold end-September data under a wrong date label |
| Standalone sleeves, no breaker | Momentum 5.46%, mean reversion 5.70%, sector 3.69% | 7.64%, 6.11%, -1.78% in a prior audit | Current code and refetched data changed the paths, which itself shows how path-sensitive these numbers are |

## The conflict was not the main cause; selection, size and gaps carry the evidence

The additive decomposition below sums exactly to the account's result, and it shows two different problems. Before July the shortfall to SPY was mostly idle cash, with gross exposure at 0.12 to 0.37 from March to June. That cost return but lost no money. After June the loss was mostly stock selection.

| Component (MEASURED, daily holdings split into SPY, sector ETF and stock effects) | Launch to 6/30 | 6/30 to 10/30 | Total |
|---|---:|---:|---:|
| Market at actual exposure | +$3,875 | +$1,651 | +$5,526 |
| Sector allocation | +$1,483 | -$744 | +$739 |
| Stock selection, overnight holdings | +$1,146 | -$8,492 | -$7,346 |
| Buy fill to same-day close | -$1,369 | -$51 | -$1,420 |
| Sell fill versus same-day close | +$388 | +$1 | +$389 |
| Dividends not credited, fees, net | -$173 | -$446 | -$620 |
| **Account P&L** | **+$5,350** | **-$8,082** | **-$2,731** |

Idle cash relative to SPY cost a further $5,624, which is 41% of the $13,881 gap to SPY but no loss of capital. Stock selection is 53% of that gap. The selection row also contains size effects and gaps, so it is not a pure measure of signal quality.

### Why the conflict does not explain it

- **Timing.** Of the $8,746 lost from peak to 10/30, $3,654 (42%) occurred by the 9/11 close, before tb2's first order on 9/15 (MEASURED).
- **Churn is small.** Same-day round trips across all processes total -$476, tb2's alone -$255. Buy and sell day terms were +$444 in the conflict window. The losses sit in positions held a day or more (MEASURED).
- **Duplicates net to about zero.** Second lots of the 9 duplicate pairs sum to +$17, though -$1,470 since 8/17, and they did raise concentration before the drop (MEASURED).
- **The replay is decided by one sale.** Removing tb2 improves the result by an ESTIMATED $1,777 to $4,680, but excluding COP, tb2's interventions saved $939 to $3,842. That one COP sale looks like an ordinary 10% trailing stop: 90% of the 141.62 high is 127.46, and it filled at 127.32. Tb2's selling of INTC went the other way, avoiding an estimated $2,601 of loss. Capping replayed holds at 20 days flips the sign to -$1,553, and even the best replay leaves the account about +2%.
- **NOW was a gap, not a cancellation failure.** The stock opened -19.5%, against a stop at 142.06. Of the -$2,573 loss, -$1,773 is gap risk no stop could prevent. Tb2's apparent leg cancellation (INFERRED, since Alpaca does not record who cancels) cost about $0 to $419.

The conflict still did real harm that no replay captures. Fourteen bracket parents were cancelled seconds after partial fills, leaving $46,098 unfilled and losing their target legs, though no target had been reached by 10/30 in the replay. Every entry since 9/14 came from a process nobody intended to run. It is a serious operational failure, and it has to be fixed before any live result can be interpreted. Most of the money went elsewhere.

### What the evidence does support

- **Entries.** Measured from the entry fill regardless of exit, lots lagged SPY by **2.60% at 20 days** (95% CI -4.88 to -0.45, n=77), against a +1.08% baseline for the same names on all days. That baseline carries look-ahead, so it is an upper bound. Windows overlap and only one market regime is covered, so treat this as modest evidence.
- **Chasing, tentatively.** Lots entered more than 10% above SMA50 lost $7,392 across 22 lots, while lots entered below SMA50 made $3,091 across 16 (MEASURED). NOW is a large part of the 10-20% bucket.
- **Exits are not the leak.** Stocks kept underperforming after exit, by 2.31% against SPY at 20 days. Only 26% of exits fell in the lowest quartile of the surrounding range, about what chance gives. Holding the same entries for a fixed 20 days would have made -$22,852 (ESTIMATED, no capital limit, 17 lots truncated). Stops and targets are protecting the account from its entries.
- **Size.** Single-name weight peaked at 32.3% and COP plus SLB reached 61.5%, against a 10% cap and a 25% sector cap. COP, SLB and NOW lost $6,916 from 9/11 to 10/30, more than the window's whole $5,092 loss. Pyramid adds lost $1,437 (MEASURED).
- **Momentum since the overhaul.** Momentum-tagged lots since 7/2 lost $6,735, the losing sleeve. Tags after 9/12 are ESTIMATED from target ratios. Mean reversion's +$1,348 is one GOOGL double lot, and 10 of its 14 slices closed the same day, so it was never tested at its intended holding period. The sector sleeve traded once, on 6/29, for -$2,368 on three lots, which says almost nothing about it.

Execution is not a primary driver. Fills against one-minute VWAP plus stop slippage total about $1,200, or 7 to 8 bp per side, on simulated fills.

### What cannot be separated

- **Conflict versus signal.** No percentage split should be quoted. The honest range runs from net beneficial to about half of the peak-to-now loss, weighted toward the low end (JUDGEMENT). The identity and code of the UUID process are unknown, no logs exist from 9/13 to 10/30, and the deployed tb2 version is unconfirmed.
- **Signal versus regime.** Eight months and one regime cannot tell a broken signal from a bad period for it. Live alpha is -7.2% a year with a t-statistic of -0.64, indistinguishable from zero in any window.
- **Tb2's signal.** Entry quality since 9/14 describes the unidentified process, not tb2. Its release has placed zero buys, so **the live record holds no evidence on its signal**. The account also never ran the simulated portfolio: live daily returns through 9/11 correlate only 0.13 with the engine's paths, so the live result is a weak test of the backtest in either direction.

## The market explains some windows, but not September

Momentum had a hostile second half, and fairness requires saying so. July's French UMD return of -12.21% ranks 15th worst of 1,197 months since 1927, and momentum ETFs fell about 10% in October alone ([French Data Library](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html), [ChartRow](https://chartrow.com/quote/mtum/monthly-returns)). Late-October earnings shocks were severe, including NOW -26.9% and INTC -28.6% ([Trefis](https://www.trefis.com/stock/now/articles/621573/what-is-behind-the-move-in-servicenow-stock/2026-10-30), [Yahoo Finance](https://finance.yahoo.com/markets/stocks/articles/stock-market-today-nasdaq-p-123540419.html)).

| 2026, % | Mar | Apr | May | Jun | Jul | Aug | Sep | Oct |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Account | 0.24 | 2.16 | 1.68 | 1.18 | -1.74 | 2.15 | -6.13 | -2.01 |
| Average gross exposure | 0.15 | 0.12 | 0.32 | 0.37 | 1.02 | 0.91 | 0.77 | 0.59 |
| SPY | -4.93 | 10.51 | 5.26 | -1.03 | 0.03 | 2.68 | -0.33 | -0.91 |
| RSP | -5.97 | 6.01 | 2.65 | 2.28 | 1.05 | 2.04 | -4.83 | 4.95 |
| S&P 500 Momentum (Oct: SPMO) | -5.8 | 19.3 | 12.6 | 7.5 | -11.0 | 2.3 | 3.19 | -10.1 |

Sources for the momentum row: [Invesco factor dashboard](https://www.invesco.com/us-rest/contentdetail?contentId=f594a79557d5a510VgnVCM100000c2f1bf0aRCRD&dnsName=us&title=monthly-factor-dashboard&audienceType=investors) through August; September from an [S&P DJI dashboard](https://www.spglobal.com/spdji/en/documents/performance-reports/dashboard-us.pdf) snippet validated by arithmetic; October from [ChartRow](https://chartrow.com/quote/spmo/monthly-returns), an unaudited tracker. CME shows a conflicting Q3 momentum figure, and the conflict is unresolved.

Three readings follow (my arithmetic and JUDGEMENT). First, the account's exposure was badly timed relative to the factor: it sat under 0.4 gross through a roughly 44% April-June momentum run, then was near fully invested for the July unwind. Second, the steelman: compounding the table, the proxy lost about 15.5% from July to October and the account about 7.7%, so a hostile factor could plausibly account for much of the period. Third, the limit of that defence: the account's worst month was September, when momentum rose 3.19% and the loss came from concentrated stock positions. RSP's +4.95% in October and momentum ETFs still ahead of the S&P 500 for the year mean the regime cannot explain everything.

A SPY-based regime filter likely stayed "on" through both momentum unwinds, because they happened with the index flat or near highs. This is inferred and worth confirming in the logs. NOW is a useful test case: it was down about 28% over the year to end-September on approximate prices, so a 12-1 ranker probably would not have held it, while an SMA50/MACD/RSI rule could buy its rebound.

## Against established strategies, the composite shows no demonstrated edge

Most of the strategy's weakness shows up in simulation. The audit's comparison below uses the same data and costs throughout (Yahoo data, 5 bp per side, next-open fills, zero cash yield, which understates cash-heavy rows). Comparators ran on a separate simple simulator because the engine cannot express them.

| Strategy | 2021-05 to 2026-10: CAGR / Sharpe / max DD | 2011-01 to 2020-07: CAGR / Sharpe / max DD |
|---|---|---|
| Composite, breaker | 6.39 / 0.60 / -17.4 | -0.93 / -0.21 / -15.9 |
| Composite, no breaker | 12.75 / 0.95 / -17.9 | 1.68 / 0.19 / -30.4 |
| SPY buy and hold | 13.28 / 0.85 / -24.5 | 12.61 / 0.78 / -33.7 |
| SPY 200-day filter | 10.29 / 0.94 / -19.5 | 7.19 / 0.66 / -19.5 |
| SPY 60%, cash 40% | 8.05 / 0.85 / -15.1 | 7.67 / 0.78 / -21.1 |
| 60/40 SPY/AGG | 8.01 / 0.79 / -20.7 | 9.37 / 0.93 / -21.6 |
| RSP buy and hold | 9.05 / 0.65 / -21.4 | 10.58 / 0.63 / -39.1 |
| Same 63 names, equal weight, monthly (hindsight list) | 17.43 / 1.07 / -22.2 | 17.36 / 0.94 / -36.2 |

The sign flip is the strongest evidence of overfitting. In the tuning era the rules beat about 98% of placebos that used random stocks with the same gate, exits and sizing. In the held-out period they beat none of 60 runs (30 seeds each of two types; placebo medians 5.66% and 6.66%). Held-out alpha is **-6.65% a year (HAC t -2.85)**, and the composite trailed SPY in 15 of 16 fresh one-year starts, winning only in 2022. In-sample alpha was not significant either (t 1.45), and it fades to t 0.79 on consolidated data. What survives is a beta of about 0.6, which can be bought far more simply.

Two cautions keep this honest. The held-out period is one regime sample, so it does not prove future negative alpha. But the hand-picked list favours the strategy there, so the result is more likely an upper bound on real-world performance. An earlier note read the backtest as 4-5 points ahead of an equal-drawdown SPY and cash mix. That reading used the IEX figures. On consolidated data the excess shrinks, and its alpha is not significant.

The design also differs from what the momentum literature tested. It is a set of short-window time-series indicators on hand-picked names, holding 5-15 positions, labelled momentum. The evidence is for ranked 12-1 or 12-7 returns across broad universes.

| Family | Best evidence available | What it shows | View (JUDGEMENT) |
|---|---|---|---|
| Index | [Damodaran](https://pages.stern.nyu.edu/~adamodar/New_Home_Page/datafile/histretSP.html), 1928-2025; [SPIVA mid-2025](https://d1e00ek4ebabms.cloudfront.net/production/uploaded-files/spiva-us-mid-year-2025-bc7a7f61-4b27-48b0-b20a-856cc87521d0.pdf) | 10.02% geometric; 86% of large-cap funds lag over 10 years, 91% over 20 | Default and benchmark |
| Trend or SMA timing | [Concretum](https://concretumgroup.substack.com/p/global-tactical-asset-allocation) on Faber's GTAA; [CXO on Zakamulin](https://www.cxoadvisory.com/technical-trading/net-performance-of-sma-and-intrinsic-momentum-timing-strategies) | Original backtest 11.7%, Sharpe 0.81, became 6.05%, 0.68 after publication (simulated); only 3 of 8 index timing variants beat holding | Drawdown tool, not a return source |
| Stock momentum, academic | [AQR 2014](https://www.Aqr.Com/-/media/AQR/Documents/Journal-Articles/JPM-Fact-Fiction-and-Momentum-Investing.pdf?sc_lang=en); [French data](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html) (researcher's calculation) | Large-cap long side beat the market by 1.19% a year gross since 1994 (IR 0.18), and about zero since 2016 | Plan on 0.5-2% a year of alpha at best |
| Momentum ETFs | [iShares MTUM](https://www.ishares.com/us/products/251614/ishares-msci-usa-momentum-factor-etf), [Yahoo SPMO](https://finance.yahoo.com/quote/SPMO/performance/), [ETFRC QMOM](https://www.etfrc.com/QMOM) | Live 10-year about 16.5%, 20.2%, 11.9%. Holdings 125, about 100, about 65. MTUM is 51% IT | Cheaper than building it. Recent lead looks AI-driven, not a repeatable premium |
| Technical rules with snooping correction | [Sullivan, Timmermann, White](https://bashtage.github.io/kevinsheppard.com/files/teaching/mfe/advanced-econometrics/Sullivan_Timmermann_White.pdf); [Bajgrowicz, Scaillet](https://bashtage.github.io/kevinsheppard.com/files/teaching/mfe/advanced-econometrics/Bajgrowicz_Scaillet.pdf) | Out-of-sample value vanishes; low costs remove it. Index-level tests, so extending them to single stocks is an extrapolation | RSI, MACD, SMA rules remain unproven |
| Sector rotation | Local simple test, 2021-26, no costs; post-2000 ETF evidence contested | Top 3 of 9: 9.7%; with absolute filter 5.9%; equal weight 14.2%; SPY 15.1% | Not on current evidence |
| Mean reversion | [Nagel](https://nber.org/papers/w17653) | Pays mainly when VIX is high; proxies for liquidity provision; highly cost-sensitive. RSI(2) evidence is vendor-only | Weakest case |
| Smart-beta and factor products | [Huang, Song, Xiang](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/smart-beta-mirage/35CA1CEA091A485DDA960BB2D9930BC9) (abstract) | +2.77% a year before ETF listing, -0.44% after | Small tilt at most |
| Vol targeting | [Cederburg et al.](https://www.lehigh.edu/~xuy219/research/COWY.pdf) | Real-time Sharpe 0.42 versus 0.46 unmanaged; managed wins 53 of 103 | Risk tool, no Sharpe credit |
| Backtest-to-live decay, all families | [Suhonen et al. via Alpha Architect](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/); [Falck et al.](https://arxiv.org/pdf/2105.01380) | Median Sharpe fell 73% (62% on a narrower window); post-publication Sharpe falls by about half; complexity predicts decay | About 63 tunable parameters is itself a warning |

## Corrections, in priority order

Change one thing at a time and log every variant as a trial. Status labels: **Supported** means a measured failure or a primary source backs the action. **Hypothesis** means test it before believing it. **Threshold: judgement** means no published standard exists for the number. None of the items below is a known improvement to returns.

### First decision: repair, or adopt the simpler design

The honest option is that the evidence favours an index core over repair. The researchers' minimum design is 80-100% in a total-market or S&P 500 ETF, with an optional month-end trend rule on part of the core for drawdown control, and a satellite of at most 10-20% that must earn its place. The case rests on the held-out failure, base rates, and near-zero cost and operational burden. A strategy that needs this much plumbing to behave has to clear a higher bar than it has cleared.

The counter-case is real. Indexing has -25% to -50% drawdowns, and many investors abandon it at the wrong time. A trend rule is no free lunch either: the 200-day filter gave up 3 to 5.4 points of CAGR in the table above, and a local 10-month SMA check for 2020-26 showed roughly half the return with almost no month-end drawdown benefit. Choose it for drawdown control or as a behavioural commitment, not for return. The sizes above are judgement and not advice. My view is to keep the bot as a paper research project and treat the index as the default for any real money, until a candidate passes the validation below.

### Operational fixes (do these first, regardless)

These make results interpretable. They should not be expected to restore profitability.

| # | Action | Basis | Status |
|---|---|---|---|
| O1 | Stop the unidentified buyer. Move to a new paper account with new keys, and confirm the old key gets a 401 against it. Do not rely on key regeneration alone | 33 lots since 9/14 from unknown code; Alpaca's docs do not state [regeneration semantics](https://docs.alpaca.markets/docs/paper-trading) | Supported |
| O2 | One writer per account, with a lease and heartbeat. Deterministic order IDs carrying strategy and release. Any unowned order, fill or position halts entries and raises an alert | The [Knight Capital order](https://www.sec.gov/litigation/admin/2013/34-70694.pdf): stale deployment, ignored alerts | Supported by analogy; the design is engineering judgement |
| O3 | Pre-trade gate outside strategy code, covering notional, position percent, gross and net exposure including open orders, order rate, price sanity and expected account ID. Add a drilled kill switch | Knight's limits ignored open orders; [Rule 15c3-5](https://www.law.cornell.edu/cfr/text/17/240.15c3-5) sets the control classes, though it binds brokers, not retail users | Supported by analogy |
| O4 | Confirm what EC2 actually runs, commit the uncommitted safety patches, restore logging, and put the release ID on every order | No logs 9/13 to 10/30; partial-parent cancels continue, so the local patch restricting cancels evidently is not running | Supported |
| O5 | Fix the records: reconstruct equity from raw bars, retire -12.29%, align date stamps, and compare benchmarks consistently on dividends | HON artifact; $10,000 false gain on split-adjusted bars | Supported |
| O6 | Use consolidated bars for signals and backtests. A key already returned SIP history, but [paper-only entitlement wording](https://docs.alpaca.markets/docs/paper-trading) says IEX, so read the data agreement | Stops elect on the consolidated print | Supported on mechanism; size unmeasured |

### Risk fixes

| # | Action | Basis | Status |
|---|---|---|---|
| R1 | Enforce name and sector caps against broker positions, including open orders | Measured breach: 32.3% in one name and 61.7% in Energy, against 10% and 25% | Supported. Cap levels (5-10% a name): threshold judgement |
| R2 | Change how drift is handled. Any winner above its ceiling currently blocks all entries, cutting trades by about two-thirds and CAGR from about 9.6% to about 6.2% in the approximation (no breaker). Test trimming instead of blocking | Audit approximation | Hypothesis |
| R3 | Replace the absorbing 10% breaker. Removing any one of 21 of 63 names stranded it in cash for over 60 sessions, about 69% of nearby settings stranded, and held-out it sat in cash for 2,125 sessions. If its stored peak is the true $106,015, the trip level is $95,414, only about 1.9% below current equity (my arithmetic). Verify the stored peak | Audit; open in both code and backtest | The defect is Supported |
| R4 | Use a graduated ladder measured on a shadow curve, with recovery by shadow-curve rebound or a time limit, keeping the operational kill switch separate. Example rungs of 75%, 50% and 25% risk at -10%, -15% and -20%, and human review at -25% | Grossman-Zhou shape, by analogy; no direct study of retail breakers found | Hypothesis. All levels: threshold judgement |
| R5 | Keep pyramiding disabled and delete the dead code | -$1,437 on two adds; a small sample | Supported as a control, not as a return claim |
| R6 | Size on gap loss, not stop distance. A 10% position gapping -27% costs 2.7% of equity, whatever the stop. Test 2-5% weights over more names and sector-aware sizing | [Stops do not protect gaps](https://docs.alpaca.markets/docs/orders-at-alpaca); [one non-peer-reviewed study](https://equibles.com/research/how-much-do-stocks-move-after-earnings-evidence-from-12-353-s-p-500-reports) has 13.3% of 2026 reports moving 10% or more | Mechanism Supported; specific weights are Hypothesis |
| R7 | Make the earnings blackout fail closed on missing dates, then test holding versus avoiding. Momentum returns [concentrate around announcements](https://ideas.repec.org/a/taf/ufajxx/v55y1999i6p80-90.html), so a blanket exit may give up the premium | Live calendar unverified. Whether it acted on NOW is unknown, and the event date is itself inferred | Fail-closed: Supported. Blackout rule and window: Hypothesis |
| R8 | Leave the stop rule alone until tested | See the tension below | Hypothesis in every direction |

The stop question is a true conflict between notes. A 2 x ATR stop is touched by 47.9% of random entries within 20 days and 61.5% within 45, which argues for widening. [Han, Zhou and Zhu](https://forum.valuepickr.com/uploads/short-url/pZjwmAYhGmHwiZhz9LPbZW5yR6r.pdf) found tight stops improved momentum winners, though with monthly resets and no full net-of-cost result, while [Alpha Architect's](https://alphaarchitect.com/taming-the-momentum-roller-coaster-fact-or-fiction/) long-only test, seen only as a search extract, found lower drawdown but worse CAGR and Sharpe. The live record says current exits beat holding these entries by a wide margin. The best-supported reading is that stops reduce drawdown and their return effect is disputed. Test three arms: no stop with a portfolio brake, 3-4 x ATR, and a month-reset stop.

### Strategy changes (all hypotheses, none validated)

| # | Change to test | Why it is worth testing | What cuts against it |
|---|---|---|---|
| S1 | Replace the indicator composite with a single ranked 12-1 or 12-7 return, or 52-week-high proximity, rebalanced monthly on a point-in-time universe with 30-50+ names | Decades of cross-sectional support; [simpler signals decay less](https://arxiv.org/pdf/2105.01380); benchmarking against the composite is the rational default | Expected large-cap alpha is 0.5-2% a year (judgement). The 24-34% results on the 63-name list are hindsight and must not be used. Tests are confined to that list until a point-in-time universe exists |
| S2 | Buy the exposure instead, via a cheap momentum ETF as a small satellite | Live record, low fees, 100+ names | Heavy AI weighting, and -10% in October alone |
| S3 | Add an extension filter on distance above SMA50 | -$7,392 in the most extended lots | Post-hoc on 94 lots, one regime, NOW-heavy; it counts as a trial |
| S4 | Remove the 20% target and 45-day hold from momentum | Skew and 1-12 month persistence; a 90-day hold gave 17.73% in-sample | Reasoned from adjacent evidence. Live targets made +$9,010 on 7 exits, followed by further declines, which points the other way |
| S5 | Remove the sector sleeve by default | Lowers composite Sharpe (1.06 versus 1.23 stocks only); standalone 3.69%; contested literature | Live sample is one batch of 3 lots, so it neither condemns nor supports the sleeve |
| S6 | Remove or isolate mean reversion | Weakest published case; a survivor list flatters dip-buying (inferred) | Best standalone Sharpe in the backtest (0.93). The 20% vol guard blocks it when Nagel says reversal pays, a reason to test, not proof |
| S7 | Add sleeve-level vol scaling | Risk reduction is the more durable finding | Papers scale long-short factors, so this extrapolates. No Sharpe credit |
| S8 | Leave entry timing for later | Open buying was -0.3 bp against day VWAP overall, 20 bp since 9/15, and costs are small | Paper cannot test auctions, so measure this in micro-live |

Reducing the parameter count is the one design direction the evidence favours consistently ([Suhonen et al.](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/), [Falck et al.](https://arxiv.org/pdf/2105.01380)), but each simplified version is still a trial.

### Validation steps

| # | Step | Status of thresholds |
|---|---|---|
| V1 | Freeze the candidate and build a trial ledger from git and audit outputs. About 20 configurations in the final round is only a floor | No threshold |
| V2 | Report deflated Sharpe on alpha and PBO. Current alpha-based DSR is 0.72-0.81 for 20-300 assumed trials, below the 95% [paper's example](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf) uses. CSCV is 0.23-0.48 and likely understates the risk | 0.95 is the worked example's level. PBO under 0.2 is judgement |
| V3 | Require any candidate to beat same-universe equal weight, random-entry placebos and SPY on held-out data. The current composite has already failed this | Pass rule is judgement |
| V4 | Run the candidate once on a point-in-time universe with delisted names, using [fja05680/sp500](https://github.com/fja05680/sp500) for membership and [Norgate Platinum](https://norgatedata.com/stockmarketpackages.php) ($346.50 for 6 months, page undated) for prices. If it fails, retire or simplify; do not retune on it | My view: skip paying for this test on the current composite, since the hindsight list already flatters it and it failed. Spend only on a candidate |
| V5 | Stress costs at 5-25 bp one-way, fill stops at the worse of stop or open, and report time spent out of the market | Reduced risk over a third of the time triggers review: judgement |
| V6 | Forward paper gates: 60 clean sessions; 95% signal parity with the engine; 100+ logged entries and exits with arrival quotes; realized vol and drawdown in the backtest-implied range. Active Sharpe not below about -1 serves only as a failure check | All judgement; no published standard was found |
| V7 | Micro-live for 100-300 fills before any scale-up, with a pre-written stop rule | Judgement |

Do not gate on forward returns. At a true Sharpe of 0.5, rejecting zero takes about 11 years (one-sided 95%, [MinTRL](https://www.risk.net/journal-risk/2223785/sharpe-ratio-efficient-frontier)) or 16 at t=2; at 1.0 it takes 2.7 to 4. Three months of Sharpe has a standard error of about 2. A paper year can falsify an implementation, not prove skill. Backtest Sharpe barely predicted live results in the [Quantopian cohort](https://quantpedia.com/quantopians-academic-paper-about-in-vs-out-of-sample-performance-of-trading-alg/) of 888 algorithms (R-squared about 0.01-0.025).

## A 14% first year is a market outcome, not a target

Counted from the account's start, reaching 14% by late February 2027 now requires about **+17.2% in four months** (my arithmetic, $97,269 to $114,000). Pushing for that means more risk, not better rules. The S&P 500 returned at least 14% in 51 of 98 calendar years, and fell in 26 ([Damodaran](https://pages.stern.nyu.edu/~adamodar/New_Home_Page/datafile/histretSP.html), researcher's count), so a one-year 14% is common and mostly market-driven.

| Scenario (researcher's normal approximation, 3.5% cash assumed) | Expected return | Vol | Chance of 14% or more |
|---|---:|---:|---:|
| Index, forecast ([JPM 6.7%, Vanguard about 5%](https://www.morningstar.com/markets/experts-forecast-stock-bond-returns-2026-edition), search extract) | 6-7% | 15-16% | 30-33% |
| Index, historical | 10% | 16% | 40% |
| Composite at face value | 14% | 10-12.4% | 50% |
| Composite, Sharpe halved | about 10% | 12% | 37% |
| Composite, Sharpe cut 73% | about 7% | 11% | 26% |

The notes' planning figures agree once units are aligned: 3-6% excess over cash is about 7-10% total. That range is still only a literature haircut. It assumes the backtest deserves a haircut rather than rejection, and the held-out 1.68% and the 5.62% with live controls both sit below it. My planning number is therefore nothing above an index's expected return, with a real chance that signal alpha is zero. Plan for a -20% to -30% drawdown (JUDGEMENT): -12.3% came from a window excluding the 2020 crash, and consolidated data already gives -17.9%. Better objectives are implementation fidelity, risk-adjusted performance against a pre-chosen benchmark over 3-5+ years, and a drawdown limit.

## Paper fills limit what any of this shows

No real money was lost, and these results cannot measure real execution. Per [Alpaca's documentation](https://docs.alpaca.markets/docs/paper-trading), paper orders fill against the NBBO with no check of quote size, no market impact, no latency slippage, no price improvement, no regulatory fees and no dividends. [Staff also say](https://forum.alpaca.markets/t/recently-seeing-partial-fills-on-market-opg-order-s-p500-stocks/13906) OPG orders do not fill at the auction price in paper. The net bias is ambiguous: some gaps flatter paper and others, such as missing dividends and price improvement, penalize it (JUDGEMENT).

This bears directly on four findings. The roughly $1,200 execution cost is not evidence of live cost. Stops filling near their stop price, except on gaps, may not carry over. Only one dividend ($7.52) was ever credited, leaving about $619 of the SPY shortfall as a likely quirk rather than a trading result (ESTIMATED). Random partial fills also shape the record: 58% of open-window buys had multiple partial fills, well above the documentation's "10% of the time", a mismatch I cannot resolve. Partial fills also appear to have triggered the parent cancellations (my inference), so some conflict behaviour may look different live. Equally, a future paper profit would not show that execution is viable. Only micro-live trading can measure that.

Replay and fixed-hold figures are rough estimates, sample sizes are small (86 slices, 94 lots), and earnings dates behind the NOW and INTC gaps are inferred from size and timing. Temporary folders were cleared during the work. The broker totals were re-pulled and matched and the backtests rerun, but the forensic equity, slippage and coverage tables were not re-run, and the original scripts are not permanent.

## Conclusion

The conflict diagnosis was attractive because it implied a cheap cure: kill the rogue process and the old edge returns. The evidence removes that comfort. The stray process must go because it makes every result uninterpretable, but the account will not recover because of it, and there was never a demonstrated edge to return to. The only period in which the rules look good is the one they were tuned on.

What would change this conclusion is specific and cheap to state in advance: a frozen, simple candidate that beats same-universe equal weight and random-entry placebos, on data it has never touched, with alpha that survives a recorded trial count, followed by clean forward parity with its own engine. Until then, the most useful thing tb2 can produce is a clean record of what it actually does.
