# Trade less, measure more, default to the index

The best-evidenced strategy for this account is the dull one: a broad, cheap index fund held for a long time. No strategy family has strong evidence of reliably beating it after costs at this size. The most credible additions are a low-turnover profitability (quality) tilt, worth perhaps 0 to 1% a year by my judgement and unverifiable for decades, plus low volatility or managed futures, which reduce risk rather than add return. Trading more often makes things worse unless each new trade carries new information, because costs grow with the trade count while gross edge grows at best with its square root. A fixed stop and fixed target repeated many times does not create an edge: across about 7,000 configurations we tested on real prices, none beat a matched time exit after correcting for multiple tests, and a cell with a 97% win rate earned 7.8% a year against 19.1% for simply holding the same stocks. Spreading risk works on single-stock gaps and adds no return. Data buys a measurement edge, meaning you stop trusting false results, and it does not buy foresight. I recommend treating the index as the default for any real money and keeping the bot as a paper research project, with a rebuild allowed only under a small, pre-registered test budget. The account is paper, so no result so far says anything about real execution.

This is research for a decision, not personalised investment or tax advice. Dates are as of 2026-11-01.

## The eight answers at a glance

| Question | Short answer | Strongest basis |
|---|---|---|
| Best strategy? | Broad index core. Optional low-turnover quality tilt, ideally through an ETF | Published and our French data calculations; rank order is judgement |
| More trading? | Worse by default. Better execution, weekly checks with a hold band and tranches are the only defensible forms | Theory, measured intraday tests, live retail base rates |
| Spread risk? | Yes for gap and concentration risk, 25-50 names. It lowers risk and does not create return | Theory plus the account's own COP, SLB and NOW losses |
| Fixed stop and target, repeated? | No edge. It changes win rate and turnover, not the source of return | About 7,000 measured configurations plus theory |
| Datasets? | Survivorship-free prices, point-in-time membership, consolidated bars, EDGAR. Under $100 a month | Vendor pages and the project's own data errors |
| What to add? | Repair the data, a validation harness with honest controls, hard risk limits. New signals come last | See the ordered list near the end |
| Reddit, Substack, papers? | They agree on what fails: overfitting, costs, tails. No retail claim of what works has a verified record | Community claims are unverified self-reports |
| Better math? | Maximise a lower bound on net log growth, count every trial, keep 3-5 coarse parameters, never optimise win rate | Published theory plus own arithmetic |

**Evidence labels used below**

| Label | Meaning |
|---|---|
| MEASURED | Our own calculation on real prices or project data. Research-project simulations, gross or net as stated |
| THEORY | Mathematical result or model. Monte Carlo verified where stated |
| PUBLISHED BACKTEST | Peer-reviewed or working-paper simulation |
| PUBLISHED LIVE | Real-money or real-account records reported in a study, fund or filing |
| COMMUNITY | Unverified self-report from forums, Substack or vendors. Never treat as measured performance |
| JUDGEMENT | The researchers' view or mine. All planning ranges, ranks, thresholds and pass marks carry this label |

Results on the bot's 63 stocks are upper bounds. That list was chosen with hindsight and has no delisted names. Equal-weight holding of it returned 19.1% a year against 13.9% for SPY, 2010-2026 (MEASURED).

## The best strategy is an index core, and the rest is small

### Ranked shortlist

The ranking is judgement. Return and risk entries are gross paper portfolios unless stated.

| Rank | Option at $100k | Evidence type | What to expect | Main failure |
|---|---|---|---|---|
| 1 | Broad index ETF | PUBLISHED LIVE, long record; MEASURED on French data | Market return minus fund fee. French market 10.93%, Sharpe 0.60, 1994-2026 | Drawdowns to -50%, and abandoning it at the bottom |
| 2 | Long-only profitability tilt, by ETF first | PUBLISHED BACKTEST, MEASURED paper portfolios, thin live | JUDGEMENT: 0 to +1% a year over market | Expensive mega-cap growth exposure; too small to verify |
| 3 | Low-volatility tilt | MEASURED paper, live ETFs lag | Risk tool, not alpha | Bull-market lag, rate shocks |
| 4 | Managed-futures ETF, 5-20% | Long hypothetical record, short live record | Diversifier. Hypothetical 7.9% net, Sharpe 0.62, 2000-13 | Flat or whipsaw stretches; fees |
| 5 | Long-only 12-1 momentum, 50+ names or ETF | PUBLISHED BACKTEST, live ETFs | JUDGEMENT: 0.5-2% a year before retail frictions | Crowded unwinds, as in July and October 2026 |
| 6 | Net issuance or buyback tilt | PUBLISHED BACKTEST ending 2013 | Research candidate only | Stale evidence |
| 7 | Put-write ETF as equity replacement | Sponsor-linked index backtest | Equity-like return with short-tail risk | Crashes; lag in bull markets |

MEASURED: long-only large-cap portfolios from [Ken French's library](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html), gross of all costs, CRSP through 2026-09. "Big" means above NYSE median cap.

| Portfolio | 1994-2026 CAGR / Sharpe / max DD / IR | 2013-2026 CAGR / Sharpe / IR | 2021-2026 CAGR / Sharpe / max DD |
|---|---|---|---|
| Market | 10.93 / 0.60 / -50.3 / n/a | 14.82 / 0.90 / n/a | 13.45 / 0.70 / -24.8 |
| Big high profitability | 12.80 / 0.74 / -40.3 / 0.39 | 16.55 / 1.01 / 0.43 | 14.84 / 0.77 / -24.8 |
| Big conservative investment | 12.27 / 0.70 / -49.4 / 0.18 | 15.65 / 0.97 / 0.11 | 15.92 / 0.86 / -19.8 |
| Big value | 11.49 / 0.54 / -61.8 / 0.11 | 15.31 / 0.75 / 0.12 | 22.25 / 0.98 / -15.6 |
| Low variance quintile | 11.04 / 0.74 / -36.5 / -0.05 | 14.01 / 0.99 / -0.15 | 10.99 / 0.65 / -12.7 |
| Low beta quintile | 9.17 / 0.61 / -43.4 / -0.21 | 10.79 / 0.81 / -0.43 | 8.09 / 0.44 / -16.4 |

Three limits apply. The post-2013 profitability result coincides with profitable mega caps leading the market, so read it partly as regime. Long-short RMW faded to a Sharpe of 0.19 since 2013 (MEASURED), so the case rests on the long leg. Verification is the binding constraint: with `t = IR x sqrt(years)`, an IR of 0.39 needs about 26 years to reach t = 2, and a haircut IR of 0.2 needs about 100 (THEORY). A tilt therefore has to rest on prior evidence, because the bot's own record will never prove it.

### Replication is not the same as tradable

Most of the apparent disagreement in the literature goes away once these two claims are separated.

- Factor themes replicate gross: 82.4% in the US, on a CAPM-alpha test, and two authors are at AQR ([Jensen, Kelly and Pedersen](https://research-api.cbs.dk/ws/portalfiles/portal/95651880/theis_ingerslev_jensen_et_al_is_there_a_replication_crisis_in_finance_publishersversion.pdf)). With raw returns the same paper's bridge is nearer 55-61%, and [Hou, Xue and Zhang](https://econpapers.repec.org/RePEc:oup:rfinst:v:33:y:2020:i:5:p:2019-2133.) report 65% of 452 anomalies failing.
- Net of data mining and costs, the average anomaly earns about 4 bps a month and the strongest at most about 10 ([Chen and Velikov, JFQA](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/zeroing-in-on-the-expected-returns-of-anomalies/945133D5A3ECEEAF466AEE91551FD225)).
- Survivors share one feature, low turnover ([Novy-Marx and Velikov](https://mysimon.rochester.edu/novy-marx/research/ToAatTC.pdf), PUBLISHED BACKTEST, 1963-2013, long-short deciles, %/month). A buy/hold spread is the most effective simple cost control in that paper.

| Strategy | One-sided turnover | Gross | Cost | Net (t) |
|---|---|---|---|---|
| Gross profitability | 1.96 | 0.40 | 0.03 | 0.37 (2.74) |
| Value + profitability | 2.94 | 0.82 | 0.06 | 0.77 (4.82) |
| Net issuance | 14.4 | 0.57 | 0.20 | 0.37 (2.43) |
| Momentum | 34.5 | 1.33 | 0.65 | 0.68 (2.45) |
| PEAD (SUE) | 35.1 | 0.72 | 0.46 | 0.26 (1.60) |
| Short-run reversals | 90.9 | 0.37 | 1.65 | -1.28 (-6.02) |

These tables overstate what a long-only trader captures, and they are not forecasts.

### Families to avoid or only paper test

| Family | Key evidence | Verdict (JUDGEMENT) |
|---|---|---|
| Post-earnings drift | No drift outside microcaps since 2006 ([Martineau](https://cfr.ivo-welch.org/published/papers/martineau2021rest.pdf)). 2025 papers dispute it, and a rebuttal gets t=1.43 excluding microcaps ([UCLA review](https://anderson-review.ucla.edu/is-post-earnings-announcement-drift-a-thing-again/)) | Avoid in large caps |
| Earnings announcement premium | [Frazzini and Lamont](https://www.nber.org/papers/w13090) say robust; [Heitz et al.](https://www.iimb.ac.in/ARC2020/Papers/The_Disappearing_Earnings_Announcement_Premium.pdf), a working paper, say it vanished in the US after 2004 | Do not trade it, but test the blackout |
| Overnight | PUBLISHED LIVE: NightShares closed in July 2023 with about $3.7m in assets and -6.9% against the S&P 500's +22% ([Bloomberg](https://www.bloomberg.com/news/articles/2023-07-19/-night-effect-funds-to-shut-down-with-overnight-returns-elusive)) | Avoid |
| Turn of month | MEASURED: t(difference) 7.44 for 1926-87, 2.69 for 1988-2008, 0.38 for 2009-2026, -0.07 for 2021-26. Gross, one window definition | Avoid; a clean illustration of decay |
| Pairs and stat arb | [Do and Faff](https://strathprints.strath.ac.uk/41722/): largely unprofitable after 2002 net of costs | Avoid |
| Index reconstitution | S&P 500 addition effect fell from 7.6% in the 1990s to under 1% ([Greenwood and Sammon](https://www.nber.org/system/files/working_papers/w30748/w30748.pdf)) | Avoid |
| ML ranking | Profit falls 66-78% after excluding microcaps or distressed firms, and turnover is at least 87% a month ([Avramov et al.](https://si-cheng.net/wp-content/uploads/2023/05/2023-ms-avramov_cheng_metzker-machine-learning-vs.-economic-restrictions.pdf)). Cost-aware work is more positive and contested | Research only. 63 names cannot reproduce it |
| LLM news drift | Sharpe fell 6.54 to 1.22 in under three years, gross. Long leg only 8 bps a day. Unprofitable at 20 bps round trip ([Lopez-Lira and Tang v6](https://arxiv.org/pdf/2304.07619)) | Forward paper test only |

A realistic long-run expectation remains about 5-10% nominal for an equity-heavy design (JUDGEMENT, from the earlier research). Fourteen percent in one year is a market outcome and cannot be set as a target.

## Benchmark check: 12.61% includes dividends, and the window explains the gap

The researcher's question is resolved. **SPY 12.61% is a total-return figure, including dividends, for 2011-01-03 to 2020-07-31.** French's 14.23% covers five more months. The two are not in conflict.

I reproduced 12.61% exactly from cached prices (MEASURED). The `yfcache` folder holds only a cookie and a timezone file, so I used the scratchpad's `db/yahoo.db`, which the earlier fetch script built with Yahoo's `auto_adjust=True`. I fetched raw closes read-only from Yahoo for the price-only line. Buying at the 2011-01-03 open with a 5 bp cost, as the comparison simulator does, gives CAGR 12.61%, volatility 17.2%, Sharpe 0.78 and maximum drawdown -33.7%, matching all four published figures.

| Series and window | CAGR | Step |
|---|---:|---|
| SPY price only, 2011-01-03 to 2020-07-31 | 10.36% | What dividends add: about 2.2 points |
| SPY total return, same dates, close to close | 12.58% | |
| **SPY total return, engine convention (the quoted figure)** | **12.61%** | |
| SPY total return, 2010-12-31 to 2020-07-31 | 12.69% | +0.08: start date and cost convention |
| French market, 2011-01 to 2020-07 | 12.77% | Only 0.08 above SPY on matching dates |
| SPY total return, 2010-12-31 to 2020-12-31 | 13.75% | +1.06: Aug-Dec 2020, when SPY rose 15.45% |
| French market, 2011-01 to 2020-12 | 14.23% | +0.48: total market against SPY over the full decade |

The 1.62-point gap is 0.08 of convention, 1.06 of date window and 0.48 of total market against SPY. Nearly all of that last piece appears in those same five months, when the French market compounded to about +19.5% (my arithmetic). I did not decompose why. Monthly correlation with SPY was 0.996 over the decade.

**The held-out conclusion does not depend on this.** That conclusion is that on 2011-2020 data the rules were not tuned on, the composite made 1.68% a year (no breaker), with alpha of -6.65% a year (HAC t -2.85), and beat none of 60 random-pick placebo runs. The 1.68% used the same dividend-adjusted Yahoo prices over the same dates, so the comparison is like for like. Even the wrong, price-only SPY figure beats it by 8.7 points. One limit stays: the tuning-free status of that period is inferred from the IEX history cap, not from a full log of past experiments. Add one rule: every benchmark in the project must state total return or price return, and must use the strategy's exact dates. Scripts are at `C:/Users/benon/AppData/Local/Temp/claude/c--Users-benon-OneDrive---Princeton-University-Desktop-tradingbot/d6a31979-2e21-48f1-9f92-d4c8b5c47e52/scratchpad/bench_check.py` and `C:/Users/benon/AppData/Local/Temp/claude/c--Users-benon-OneDrive---Princeton-University-Desktop-tradingbot/d6a31979-2e21-48f1-9f92-d4c8b5c47e52/scratchpad/bench_raw.py`. That folder is temporary.

## More trading makes results worse unless the new trades are new bets

### Why the math is against it

THEORY: `IR = TC x IC x sqrt(BR)`, where BR counts independent bets and not trades ([Polakow and Gebbie](https://arxiv.org/pdf/physics/0601166v2)). Three results follow, all from our own derivation and simulation.

- **Slicing one signal adds nothing.** Split a forecast into m pieces and gross IR stays exactly the same while cost multiplies by m. A simulation at daily IC 0.025 and 10 bp round trip gave gross IR about 0.40 at every slice level, with net IR about -0.35, -3.5 and -15 at m = 1, 5 and 20.
- **Correlated bets cap breadth at about 1/rho.** At rho 0.2, going from 50 to 5,000 trades moves effective breadth from 4.6 to 5.0.
- **An optimum always exists.** `IR_net = IC x sqrt(N) - k x N / sigma`, so `N* = (IC x sigma / 2k)^2`. Cutting cost from 10 bp to 2 bp raises maximum IR fivefold. Execution quality permits frequency, and frequency does not improve execution.

The only form of "more trades" this math supports is a genuinely different signal with low market beta.

### What it costs

THEORY plus arithmetic: annual cost drag as a percentage of equity at $10,000 per round trip, including regulatory fees. The bot's own turnover of about 9-10x equity a year puts it near 2 round trips a week, or about 1% a year at 5 bp per side.

| Cost per side | 1 RT/week | 5 | 20 | 100 | 500 |
|---|---:|---:|---:|---:|---:|
| 1 bp (about SPY/QQQ, JUDGEMENT) | 0.12 | 0.58 | 2.31 | 11.6 | 57.9 |
| 5 bp (large caps, JUDGEMENT) | 0.53 | 2.66 | 10.6 | 53.2 | 266 |
| 10 bp | 1.05 | 5.26 | 21.0 | 105 | 526 |
| 20 bp (stocks in play, JUDGEMENT) | 2.09 | 10.5 | 41.8 | 209 | 1046 |

Shorter horizons are harder because cost per unit of risk grows with the square root of frequency. For a 2%-daily-vol stock the break-even hit rate on a symmetric bracket is below.

| Cost per side | 5 days | 1 day | 1 hour | 5 min | 1 min |
|---|---:|---:|---:|---:|---:|
| 1 bp | 50.2% | 50.6% | 51.4% | 54.9% | 61% |
| 5 bp | 51.1% | 52.6% | 56.5% | 72.6% | impossible |
| 10 bp | 52.3% | 55.1% | 62.9% | 94.7% | impossible |

Regulatory fees are small until 100+ round trips a week. SEC fees are $20.60 per $1M of sales ([SEC](https://www.sec.gov/rules-regulations/fee-rate-advisories/2026-2)), and FINRA's TAF is paused to December 31, 2026 ([SR-FINRA-2026-021](https://www.finra.org/sites/default/files/2026-09/SR-FINRA-2026-021.pdf)). Real-time SIP data adds $99 a month, or 1.19% of a $100k account each year.

### What we measured intraday

MEASURED, on 2.36 million Alpaca IEX 5-minute bars, 2021-2026, 19 large stocks plus SPY and QQQ, re-entering after each exit and flat at the close. These names are survivors, and fills assume the barrier price with no latency.

| T/S | Win % | Trades per name-day | Gross %/yr [95% CI] | Net at 1 bp a side | Net at 5 bp |
|---|---:|---:|---|---:|---:|
| 0.25/2 | 78.8 | 5.44 | -22.6 [-31.7, -13.5] | -50.0 | -159.5 |
| 0.5/0.5 | 49.9 | 8.03 | -2.9 [-11.5, +5.8] | -43.3 | -205.1 |
| 1/1 | 50.8 | 3.09 | +7.3 [-2.3, +16.8] | -8.3 | -70.5 |
| 2/1 | 44.6 | 2.11 | +12.0 [+2.7, +21.3] | +1.4 | -41.1 |

At 5 bp, all 25 cells are negative, the best at -20.4% a year. The best cell at an optimistic 1 bp, one of 25 with no multiple-testing correction, earned +10.5%. Going flat every night also gave up the overnight return on these names: close-to-open 12.4% against open-to-close 9.4%. Values below -100% mean the account would be gone. Wide-target, tight-stop cells looked better gross, consistent with intraday trending, but that is a lead and has not been established as a finding.

### Live base rates and published intraday claims

The live record is bad but covers humans, largely with higher costs, so it sets a base rate and does not prove a bot would fail. No study tests a retail algorithmic account moving from daily to intraday.

- **PUBLISHED LIVE, Taiwan, 1992-2006:** aggregate day-trader performance was negative, about 5% were profitable, and more than 75% quit within two years ([Barber et al.](https://faculty.haas.berkeley.edu/odean/papers/day%20traders/day%20trading%20and%20learning%20110217.pdf)).
- **PUBLISHED LIVE, Brazil:** 97% of those persisting over 300 days lost money, with no sign of learning ([Chague et al.](https://econpapers.repec.org/RePEc:fgv:eesptd:525)).
- **PUBLISHED LIVE, US, 1991-96:** the heaviest traders earned 11.4% against 18.5% for the lightest and 17.9% for the market, with little gross difference ([Barber and Odean](https://faculty.haas.berkeley.edu/odean/Papers%20current%20versions/Individual_Investor_Performance_Final.pdf)).
- **Speed:** sub-second horizons are not available to this bot. Modal latency races last 5-10 microseconds, and the top 6 firms take over 80% of wins ([Aquilina et al.](https://www.nber.org/system/files/working_papers/w29011/w29011.pdf)).

| Published intraday claim | Reported, PUBLISHED BACKTEST | Why to discount |
|---|---|---|
| [Gao et al.](https://assets.super.so/e46b77e7-ee08-445e-b43f-4ffd88ae0a0e/files/ee7dac49-530b-4950-b5d0-e0b5eee08f2e.pdf), SPY 1993-2013 | 6.67%, Sharpe 1.08 | Most credible, with mechanism support from [Baltussen et al.](https://www3.nd.edu/~zda/intramom.pdf). Thin net edge |
| ["Beat the Market"](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content), SPY 2007-2024 | Base 6.2%, Sharpe 0.61. Final 19.6%, Sharpe 1.33, up to 4x | No holdout or multiple-test adjustment. Authors have trading-business ties. Stated profit about $0.09 a share on $247, so an extra 1 bp a side at a $500 SPY costs more than that |
| [ORB on stocks in play](https://concretumgroup.com/a-profitable-day-trading-strategy-for-the-u-s-equity-market/), 2016-2023 | Sharpe 2.81 | Commission-centred costs. A 5-cent slip each side on a $0.20 stop is about 50% of 1R (my arithmetic) |

I found no peer-reviewed independent replication and no audited live record for these. Weak replications are negative net of slippage ([Krueger, MQL5](https://www.mql5.com/en/blogs/post/776235), and the author sells algorithms).

### Rules, and where frequency can help

The $25,000 pattern day trader minimum was replaced effective June 4, 2026 ([FINRA 26-10](https://www.finra.org/rules-guidance/notices/26-10)), and Alpaca has removed PDT flags ([Alpaca](https://alpaca.markets/blog/finra-retires-the-pdt-rule-introducing-alpacas-new-intraday-margin-framework/)). This changes little at $100k. The real risks are easier 4x leverage multiplying drag, and wash sales from re-entering a ticker within 30 days ([IRS Pub 550](https://www.irs.gov/publications/p550)).

Ranked for this bot (JUDGEMENT, all untested here):

1. Same signal, better execution. Each 1 bp saved per side is worth about 0.2 points a year at current turnover (arithmetic).
2. Use short-horizon signals to time trades already planned, an idea from [Baltussen et al.](https://www3.nd.edu/~zda/intramom.pdf) that adds no round trips.
3. Check signals daily or weekly with a buy/hold band. Weak evidence suggests weekly full reforming is worse than monthly ([CXO](https://cxoadvisory.com/momentum-investing/sacems-at-weekly-and-biweekly-frequencies)).
4. Two tranches instead of one. This reduces schedule luck rather than raising the mean ([Quantpedia](https://quantpedia.com/the-tranching-dilemma/)).
5. A paper SPY/QQQ intraday sleeve as the last test. Frequency's one real benefit is faster validation: at a mean/SD of 0.1 per trade, t = 2 takes about 400 trades.

Do not pursue stocks-in-play ORB or anything below about one minute.

## Spreading risk cuts gap and concentration losses, not the market

THEORY and arithmetic, 32%-vol stocks. Portfolio vol hits a floor of `sigma x sqrt(rho)`, so volatility diversification mostly finishes by 20-30 names. Gap loss per name keeps falling linearly, and this is the real case for holding more names.

| Names | Vol at rho 0.3 | Vol at rho 0.5 | Effective bets at rho 0.3 | Equity loss from one -27% gap, equal weight |
|---|---:|---:|---:|---:|
| 1 | 32.0% | 32.0% | 1.0 | 27.0% |
| 5 | 21.2% | 24.8% | 2.3 | 5.4% |
| 10 | 19.5% | 23.7% | 2.7 | 2.7% |
| 20 | 18.5% | 23.2% | 3.0 | 1.35% |
| 50 | 17.9% | 22.9% | 3.2 | 0.54% |
| 500 | 17.6% | 22.7% | 3.3 | 0.05% |

- **The published name counts answer different questions.** 10-15 is mean volatility reduction, 30-40 is [Statman](https://ideas.repec.org/a/cup/jfinqa/v22y1987i03p353-363_01.html), and more than 73 is reaching the target in most sampled portfolios ([Alexeev and Tapon](https://www.risk.net/journal-of-investment-strategies/2385898/the-number-of-stocks-in-your-portfolio-should-be-larger-than-you-think-diversification-evidence-from-five-developed-markets)).
- **Correlation rises when you need it low.** It climbs in bear markets ([Longin and Solnik](https://econpapers.repec.org/RePEc:bla:jfinan:v:56:y:2001:i:2:p:649-676)). Moving rho from 0.3 to 0.7 lifts the floor from 17.6% to 26.8%. Count a sector as about one bet.
- **The account's own record is the best illustration.** COP plus SLB at 61.5% loses 12.3% of equity on a shared -20% shock. At a 25% cap the same shock costs 5%.
- **Sleeves are not automatically diversifiers.** `SR_combo = SR x sqrt(M / (1 + (M-1) x rho))`. Three sleeves at SR 0.4 give 0.59 at rho 0.2 and 0.43 at rho 0.8. Long-only sleeves on the same stocks have high rho, so measure it from daily P&L.
- **Long-short gives up a free benefit.** The long-only constraint itself acts like shrinkage ([Jagannathan and Ma](https://www.nber.org/papers/w8922.pdf)). Shorts also add uncapped gap risk. It does not suit this size.

**Weighting evidence, in order of value (JUDGEMENT):**

1. Hard caps checked against broker positions plus open orders, with capped equal weight.
2. Inverse-vol weights.
3. A small blend toward shrunk minimum variance.
4. HRP, optional, with no independent evidence of beating simpler methods ([author's own simulation](https://www.smallake.kr/wp-content/uploads/2020/04/SSRN-id2708678.pdf) against CLA and inverse variance, not 1/N).
5. Never unconstrained mean-variance on stock signals.

Sample mean-variance needs about 3,000 months of data to beat 1/N with 25 assets ([DeMiguel et al.](https://econpapers.repec.org/RePEc:oup:rfinst:v:22:y:2009:i:5:p:1915-1953)). [Kritzman et al.](https://rpc.cfainstitute.org/research/financial-analysts-journal/2010/in-defense-of-optimization-the-fallacy-of-1n) dispute the conclusion, but both camps blame rolling mean estimates. At 30-100 names, minimum variance cut vol 30-40% with Sharpe often below 1/N ([Ledoit and Wolf 2017](https://www.uzh.ch/cmsssl/econ/dam/jcr:ee86799b-f478-4495-b6c5-9e3ee0b07a51/rfs_2017.pdf), my extraction from the PDF table).

**Proposed limits (JUDGEMENT, not evidence):** 25-50 names, a 3-5% name cap at entry, a 20-25% sector cap, and effective number of bets logged daily. Note the honest trade-off: a 12% vol target on 25 names implies about 65% gross, which conflicts with the $5,624 the account lost to idle cash against SPY. Choose the vol target knowingly.

## A fixed stop and target, repeated, does not create an edge

### The direct answer

No. An exit rule is not a source of return. It changes how a position's return is distributed and how long capital is exposed, not where drift comes from. Repetition multiplies whatever expectancy exists after costs, including a negative one.

**THEORY, Monte Carlo verified:**

- Driftless price: `P(win) = S / (T + S)`, and expected profit before costs is zero for every T and S. With round-trip cost c, the required win rate is `(S + c) / (T + S)`.
- With constant drift, growth per day after costs is `g = mu - c / E[tau]`, where `E[tau]` is about `a x b / sigma^2` for log barriers a and b. Barrier width controls only how often you pay costs. Halving the barriers quadruples the trades.
- Barrier shape matters only if returns are predictable in a matching way. In a simulated hidden trend regime, cutting losers and letting winners run helped (10/3 gave 5.61 bp/day against 2.96 for holding). In simulated mean reversion, the reverse helped. It is a bet on the sign of return dependence, and daily autocorrelation of 0.10 is large for real data, so this overstates what is available.
- Gaps fill past the stop. In a martingale this moves risk into the tail without changing the mean. At 1/10, the no-gap formula gives 90.9% wins, while simulation gives 89.5% with a mean loss of 10.39%.

### What the tests show

MEASURED. Yahoo adjusted daily prices, 2010-2026, next-open entry, stop checked first on same-bar ambiguity, gaps fill at the open, 10 bp a side unless noted. The universes are the 63 hand-picked stocks and 43 broad ETFs. The "matched time exit" uses the same entries and a fixed holding period blended so turnover and cost match the barrier cell. This is the honest control.

| Universe, entry | T/S | CAGR | Sharpe | Net win % | Trades/yr | Matched time exit CAGR | Difference, %/yr [95% CI] |
|---|---|---:|---:|---:|---:|---:|---|
| Stocks, random | 5/5 | 9.5 | 0.63 | 56 | 220 | 13.1 | -3.9 [-6.5, -1.5] |
| Stocks, random | 10/5 | 12.7 | 0.80 | 42 | 119 | 16.0 | -3.5 [-6.2, -1.0] |
| Stocks, random | 1/20 | 7.8 | 0.51 | 97 | 309 | 10.4 | -3.0 [-5.6, 0.0] |
| Stocks, random | 20/20 | 14.6 | 0.85 | 69 | 21 | 18.3 | -3.6 [-5.7, -1.5] |
| Stocks, 12-1 | 8/8 ATR | 23.7 | 0.95 | 69 | 24 | 23.0 | +0.3 [-3.2, +3.7] |
| ETFs, random | 5/5 | 4.4 | 0.43 | 59 | 37 | 8.1 | -4.2 [-7.0, -1.4] |
| ETFs, random | 6/3 ATR | 8.2 | 0.56 | 44 | 33 | 8.2 | -0.1 [-1.4, +1.4] |
| ETFs, 12-1 | 8/8 ATR | 14.9 | 0.72 | 69 | 13 | 11.1 | +3.2 [0.0, +6.4] |

The last row is the best-looking of 128 cells, and it does not survive correction.

| Universe, entry | Cells of 128 beating matched exit on Sharpe | Mean CAGR difference, pts | Reality check p |
|---|---:|---:|---:|
| Stocks, random | 8 | -3.0 | 0.997 |
| Stocks, trend | 12 | -3.1 | 0.993 |
| Stocks, 12-1 | 8 | -5.5 | 0.999 |
| ETFs, random | 17 | -1.9 | 0.773 |
| ETFs, trend | 2 | -2.3 | 0.791 |
| ETFs, 12-1 | 34 | -1.7 | 0.333 |

Other measured results:

- **The placebo is profitable, which is the warning.** Random entries on the 63 stocks earn +3.6 bp/day at 5/5 and +5.8 at 20/20, and 54 of 64 cells are positive. Time-only holds earn more, +8.1 bp/day at 252 days. Stripping out drift makes all 64 cells negative before any cost, on both universes.
- **Selling and rebuying does not beat holding.** At 10 bp, immediate re-entry beat buy-and-hold on CAGR in 0 of 80 percent cells on either universe, and at most 1 of 80 ATR cells. Stocks: 5/5 made 8.1%, 10/10 made 15.0% and 20/20 made 18.0%, against 19.1% for holding. ETFs: 5.3%, 8.0% and 9.3%, against 9.8%. At 5/5, no stock beat its own buy-and-hold.
- **Best in-sample does not stay best.** Walk-forward picks had lower CAGR than a plain 252-day time exit in all six panels. On excess over the matched exit, rank correlation in-sample to out-of-sample was 0.13-0.18, and excess ranged from -2.75 to +1.88% a year, with five of six intervals including zero. A low PBO of 0.00-0.14 on raw Sharpe misled, because most of that ordering is cost against barrier width.
- **Drawdown is the only recurring benefit, and it is weak.** 57-86 of 128 cells were shallower than the matched exit, with mean change only -2.1 to +1.7 points, paid for with lower CAGR. I did not determine how much of this is simply less exposure. In 2022, stock trend entries had 0 of 64 positive cells. Exits do not rescue a bad market for long entries.
- **ATR beats fixed percent only relatively.** Percent cells beat the matched exit on Sharpe in 0 of 64, and ATR cells in 8 of 64 on stocks and 17 of 64 on ETFs (random entries). Fixed percent treats SHY and NVDA alike. ATR is still not an edge over holding after correction.
- **Daily bars are not the excuse.** Against 5-minute paths, stop-first assumptions matter only below about 3/3. IEX and Yahoo gave nearly identical cell results on these grids.

These findings have limits. There is no delisted data, so stock results are upper bounds. Costs are flat per side, trailing stops were not simulated, and about 7,000 reported configurations raise the bar on any single cell. Twelve walk-forward years cannot rule out an effect of 1-2% a year.

### Published evidence on stops

PUBLISHED evidence agrees on the mechanism and disagrees at the edges.

- [Kaminski and Lo](https://dspace.mit.edu/handle/1721.1/114876): under a random walk, stops lower expected return. Under momentum they can add value.
- [Lei and Li](https://openjournals.libs.uga.edu/fsr/article/view/4933): stops mainly reduce risk.
- [Dai et al., via CXO](https://www.cxoadvisory.com/technical-trading/trailing-stop-loss-effectiveness-for-stocks): lower gross returns and volatility, reduced tails, high turnover at tight stops, on 25,997 stocks including delisted names.
- [Han, Zhou and Zhu](https://forum.valuepickr.com/uploads/short-url/pZjwmAYhGmHwiZhz9LPbZW5yR6r.pdf): a 10% stop lifted monthly momentum long-short return from 0.99% to 1.69%. That design is long-short, monthly-reset and has no take-profit, and critics stress trading costs ([Alpha Architect](https://alphaarchitect.com/2016/08/taming-the-momentum-roller-coaster-fact-or-fiction/)).
- [Carr and Lopez de Prado](https://arxiv.org/pdf/1408.1159): small targets with large stops suit a price reverting quickly to a known level, and they warn that calibrating a rule by backtest contributes to overfitting.

### Sizing cannot rescue it

THEORY, by simulation: the chance of a 50% loss within 2,000 trades when risking 2% per trade is 59% at zero edge, from volatility drag alone. A two-point change in win rate, 92% to 90% at 1/10, flips the median final wealth at 1% risked from 1.26x to 0.81x. Results use independent trades, and real trades cluster, so true ruin risk is higher. Win-rate standard error is 5 points at 100 trades, 2.5 at 400 and 1.6 at 1,000.

## Datasets buy a measurement edge, not foresight

The disappointing answer is that $100 a month buys what many others already have, and the published signals built on it have decayed. Published predictors earn 58% less after publication ([McLean and Pontiff](https://www.gwern.net/doc/economics/2016-mclean.pdf)). Evidence on alternative data suggests the money goes to whoever gets it first and can process it, with individuals often on the other side ([Katona et al.](https://resolve.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/on-the-capital-market-consequences-of-big-data-evidence-from-outer-space/2F5F99D68D1F8940F61578F198D6C005)). What data can realistically buy is the ability to stop believing false results. A small trader's real advantages, low impact and small capacity, pay most in less liquid stocks, not in the bot's 63 large names. So decide the universe before buying anything.

### Needed infrastructure

Prices checked 2026-11-01. None of these is an edge by itself.

| # | Dataset | Cost | Why | Caveat |
|---|---|---|---|---|
| 1 | Alpaca SIP daily bars | $0 if entitled | Real consolidated volume and closes. Stops elect on the consolidated print | Paper-only wording is unresolved (see the reconciliation table) |
| 2 | [Sharadar full bundle](https://sharadar.com/llms.txt) | $69/mo or $499/yr | Delisted names, S&P 500 history, as-reported fundamentals, Form 4, 13F | [Terms](https://sharadar.com/terms) are silent on own-account automated trading. Email them and keep the reply |
| 2 alt | [Norgate Platinum](https://norgatedata.com/stockmarketpackages.php) | $346.50/6mo or $630/yr | [EULA](https://norgatedata.com/subscribe/eula.php) is clearest: personal trading, research and backtesting | Prices and membership only. Check OS requirements for EC2 |
| 3 | [SEC EDGAR](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | $0 | Acceptance timestamps, true earnings timing, Form 4, filing text | Parsing work. Chui already implements the access |
| 4 | [Tiingo free tier](https://www.tiingo.com/about/pricing) | $0 | Vendor reconciliation | |
| 5 | [Cboe VIX](https://www.cboe.com/tradable_products/vix/vix_historical_data/), [FRED/ALFRED](https://fred.stlouisfed.org/docs/api/fred/realtime_period.html) | $0 | Real VIX replaces the `VIX_THRESHOLD` proxy, which is actually SPY realized vol. ALFRED gives data vintages | [ICE spreads on FRED are limited to 3 years](https://fred.stlouisfed.org/data/BAMLC1A0C13Y), so snapshot them |
| 6 | Forward snapshots | $0 | Earnings calendar, FINRA short interest, ICE spreads. The only way to build true point-in-time history for sources that overwrite | Needs 1-2+ years before use |

Alpaca cannot fix survivorship. Staff say there is no historical-assets endpoint ([forum](https://forum.alpaca.markets/t/delisted-tickers/18227)). A secondary source says most vendors, including Norgate and Sharadar, lack delisting returns, so run sensitivity at 0%, -30% and -55% ([Frontier Ledger](https://frontierledger.ai/strategy-backtesting-evaluation/survivorship-bias-free-equity-universes-data-vendors-compared), low authority). The account being paper makes these research costs, and if you choose the index you need none of them.

**WRDS is off limits for the bot.** The terms say "Users may not use data downloaded from the WRDS database for any non-academic or commercial endeavor" ([WRDS](https://wrds-www.wharton.upenn.edu/users/tou/)), and Princeton's guide says data is "for academic purposes at Princeton University only" ([guide](https://libguides.princeton.edu/econ-finance/majorfinancial)). My reading, not legal advice, is that tuning or feeding a personal bot from CRSP or Compustat breaches this even without resale. A real thesis or course paper is allowed. Moving its conclusions into a personal bot is a grey zone, so ask the data librarian in writing, and keep extracts out of this repo.

### Signals worth testing, ranked by evidence per dollar (JUDGEMENT)

| # | Test | Cost | Evidence | Why to expect less |
|---|---|---:|---|---|
| 1 | Filing-text changes as a negative entry filter | $0 | Long-short up to 188 bps/mo alpha, 1995-2014 ([Lazy Prices](https://www.nber.org/papers/w25084)) | No post-2014 test found. Broad universe, long-short |
| 2 | Earnings blackout on against off, with EDGAR dates | $0 | The filter's benefit is unproven, and the premium is disputed | One regime; gap risk is real |
| 3 | Opportunistic Form 4 buying | Included in Sharadar | 82 bps/mo, 1986-2007 ([Cohen et al.](https://www.nber.org/papers/w16454)) | Ends 2007, not large-cap specific, and insider evidence is weaker in large firms ([summary](https://www.interactivebrokers.com/campus/traders-insight/securities/stocks/what-corporate-insider-buying-can-tell-investors-evidence-from-academic-research/)) |
| 4 | Option skew as a negative filter | About $40 once ([ThetaData](https://www.thetadata.net/pricing)) | Smirk 10.9% a year ([Xing et al.](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/what-does-the-individual-option-volatility-smirk-tell-us-about-future-equity-returns/ECFD16BA9ACBDC8D577D1BD866FBEA72)) | [Muravyev et al.](https://ideas.repec.org/a/eee/jfinec/v172y2025ics0304405x25001618.html) attribute much of it to borrow fees, which matter little here |
| 5 | LLM reading of filings | API cost | Value-weighted Sharpe 0.95 after 10 bp ([Kim et al.](https://arxiv.org/html/2407.17866v2)) | Unreplicated. Model cutoff creates look-ahead, so only forward tests are clean |

**Skip for now:** credit-card, satellite and web-panel data (costly, with value going to early institutional users); Reddit and WallStreetBets feeds (predictability "eliminated post-GME", [Bradley et al.](https://econpapers.repec.org/RePEc:oup:rfinst:v:37:y:2024:i:5:p:1409-1459.)); estimates feeds for drift; index-change data as a signal; Databento, ORATS and Alpaca's $99 plan until a tested strategy needs them.

## Must-fix: CRWD's stored prices are wrong for three years

MEASURED, read-only on `data/market_data.db`. This is likely a split-stitching error: rows fetched at different times carry different split adjustments.

| Date | `market_data.db` close / volume | `market_data_10y.db` close / volume | Move in live DB |
|---|---|---|---:|
| 2023-06-26 | 35.45 / 352,704 | 35.45 / 352,704 | |
| 2023-06-27 | 144.30 / 145,369 | 36.08 / 581,476 | +307% |
| 2026-06-26 | 700.04 / 89,941 | 175.01 / 359,764 | |
| 2026-06-29 | 185.65 / 727,348 | 185.65 / 727,348 | -73.5% |

**Evidence for a split (MEASURED).** The ratio is 4.00 in price and also 4.00 in volume on 2026-06-26. Yahoo's adjusted series (175.27 on that date) and a fresh Alpaca fetch on October 31 (175.01) are both smooth, so the refetch came back clean and the vendor's current data is not the source. 753 CRWD rows are in the affected span, 2023-06-27 to 2026-06-26. These were the only moves above 30% in that database apart from ORCL's +36% on 2025-09-10, which also appears in the 10y database. Nothing in the earlier audit's held-out tables came from this file, since its runs used Yahoo and the October refetch, both clean. Any run pointed at `market_data.db` across those dates is suspect.

**Stated unknowns:**

- The 4-for-1 split is inferred from the data and was not confirmed from a corporate-action source.
- The exact sequence that created the error was not reconstructed. The 7-day tail refetch should have rewritten 2026-06-24 to 06-26 and did not. The break sits almost exactly 3 years before the split, close to the default `LOOKBACK_YEARS` of 3, which hints at a backfill boundary (my inference, untested).
- Live impact is unknown. Any indicator window crossing either date saw a false surge or crash. Neither the EC2 database nor logged signals were inspected. The local database ends 2026-09-04.

**Fix, in order (nothing has been changed by this report):**

1. Refetch CRWD fully. Note that `force_full` does not actually wipe rows despite its docstring, though `INSERT OR REPLACE` overwrites overlaps.
2. Scan every symbol for day-over-day jumps matching a split ratio.
3. Check the EC2 database.
4. Review CRWD signals since 2023.
5. Investigate why the tail refetch failed before trusting the repair.

The longer-term cure is raw prices with separate adjustment factors, so a new split cannot leave stitched history. The same family of problem appeared earlier when `adjustment=split` doubled HON and produced a false $10,000 gain. `validate_data` would pass this error today, because it only counts rows and only for `Config.symbols()`. The same data checks also found thin dates (2021-04-19, 2021-10-25, 2022-03-08, with about 31-34 symbols against about 75), cause unknown.

## Reddit, Substack and papers agree on what fails, not what works

### What community sources say (COMMUNITY: unverified self-reports)

**Access limits.** Reddit blocked direct reading. Text came from the public Arctic Shift archive, from a keyword sample of about 740 posts. The permalinks below were built from archived IDs and not opened on Reddit, and scores may be stale. This is not a list of top posts. r/options, r/mltraders and others could not be read usefully. Survivorship is strong: failures stop posting. I found no Reddit claim backed by an audited, multi-year, crash-spanning record.

| Source and claim (self-report) | What is notable | Rating against evidence (JUDGEMENT) |
|---|---|---|
| ["$5k to $200k" with ML](https://www.reddit.com/r/algotrading/comments/e28gno/) | Post body is missing from the archive, and a commenter asks for proof | Anecdote; conflicts with base rates |
| [FX mean reversion, one year, "about 60%"](https://www.reddit.com/r/algotrading/comments/18r17fk/) | Results differ "tangibly" between brokers | Anecdote |
| [40+ simple strategies, "up 45% this year"](https://www.reddit.com/r/algotrading/comments/1hpyqcb/) | Low parameters and multi-market out-of-sample testing. Relies on a commercial generator | Method plausible; claim unverified |
| [CFD portfolio, Myfxbook, 2+ years](https://www.reddit.com/r/algotrading/comments/1ump7zm/) | A bug risked 2-3% instead of 0.25%, and 1-minute backtests did not match live until tick data | Useful as a failure report |
| [Nine years of indicator strategies](https://www.reddit.com/r/algotrading/comments/10k14w5/) | "strategies based on technical indicators just don't work consistently" | Aligned with corrected studies |
| [Four years of building, then a losing live year](https://www.reddit.com/r/algotrading/comments/1556pt4/) | A 7-year backtest did not save it | Aligned |
| [About 55 pre-registered variants](https://www.reddit.com/r/algotrading/comments/1xkssyv/) | Flip test and random-entry test. "Rising markets fool backtests", "Costs decide everything" | The most useful method in the sample. Self-reported and demo-stage |
| [Leveraged ETF real-money tracker](https://www.reddit.com/r/LETFs/comments/1xkk3pi/) | Three $10,000 portfolios against an FXAIX control since 2024. HFEA "continues to lag overall" | Closest to a public experiment. No statements, under 3 years, no severe crash |
| [Rob Carver, year 12](https://qoppac.blogspot.com/2026/04/annual-performance-update-year-12.html) (blog) | Diversified slow trend futures: Sharpe 0.80 over 12 years, worst year -16.3%, all-in cost 0.88% of capital. Whole-portfolio 6.4% against 23.7% for his 80:20 benchmark that year | The only long detailed record found. Self-published, unaudited, and he sells books. A realistic upper reference |
| [Algomatic Substack](https://algomatictrading.substack.com/p/strategy-performance-tracker-strategy) | RSI(2) variant "live 2+ years", €399/year subscription | Marketing; figures unreadable |
| [Robot Wealth](https://www.interactivebrokers.com/campus/?p=202446) | Combine modest noisy edges; warns of the "backtest cycle of doom" | No performance figures; sells courses |
| [Moontower](https://moontower.substack.com/p/the-book-for-retail-option-traders) | "Edge is the fee the market is willing to pay to offload the risk it doesn't want" | Opinion, in a book foreword |

Substack coverage was thin. I did not reach specific content from Alpha Architect, QuantStart or Quantocracy on this question, so absence is not a negative finding.

**Recurring advice (commenter opinion):** fewer parameters, incubate for at least six months and monitor live against backtest, and "Win rate is vanity, position sizing is sanity."

### What research papers and platforms say (PUBLISHED, not self-report)

- **Backtest Sharpe barely predicts.** In 888 Quantopian algorithms, R-squared was below 0.025, and more backtesting meant a larger gap. Volatility (0.67) and drawdown (0.34) carried over far better ([Wiecki et al.](https://c.mql5.com/forextsd/forum/208/All%20that%20Glitters%20Is%20Not%20Gold%20-%20Comparing%20Backtest%20and%20Out-of-Sample%20Performance%20on%20a%20Large%20Cohort%20o.pdf), [CXO](https://www.cxoadvisory.com/big-ideas/in-sample-vs-out-of-sample-performance-of-888-trading-strategies)). Caveat: the authors were at Quantopian and the out-of-sample window was short.
- **Platforms show poor medians.** Collective2 in 2009: median 30-day -1.9% against the S&P 500's +3.4%, one short window ([CXO](https://www.cxoadvisory.com/?p=4128)). Quantopian returned investor money in 2020 ([QuantRocket](https://www.quantrocket.com/blog/quantopian-shutting-down/), a competitor). Numerai self-reports success in 2024 ([Numerai](https://blog.numer.ai/jpmorgan-secures-500m-capacity/)), so "crowdsourcing cannot work" is too strong.
- **Retail 0DTE lost over $70 million, over $50 million of it costs** ([Beckmeyer et al., via WealthManagement](https://www.wealthmanagement.com/equities/retail-investors-are-in-love-with-same-day-options)).
- **Community knowledge is most reliable on what fails,** because failures can be checked against base rates and documented events. Its claims about what works are the least reliable part.

### What has produced good win rates, and what that is worth

High win rates come from a known construction: small wins and larger, rarer losses. The usual ways to buy one are a tight target with a wide stop, mean reversion, and short options. It is arithmetic and shows no skill.

| System | Win rate | Evidence type | Payoff and tail | Reading |
|---|---:|---|---|---|
| Random entries, 1/20, our 63 stocks | 96.9% | MEASURED | 7.8% CAGR against 19.1% holding | The placebo. No skill at all |
| Random, trend and 12-1 entries at 1/20 | 96.9 / 97.0 / 96.9% | MEASURED | Same cell, almost same win rate | Win rate does not separate good signals from none |
| Random entries at 5/5, 10/10, 20/5 | 56.8 / 62.9 / 32.0% | MEASURED | Theory without drift says 50 / 50 / 20. The excess is drift | Back near or below theory once drift is removed (47.8% at 5/5) |
| [RSI(2) on S&P, 2016-2026](https://backtrex.com/en/backtests/connors-rsi-2-sp-500) | 71.2% over 73 trades | Vendor backtest | +1.22% / -2.10%, CAGR +1.7% against +13.5%, no slippage mentioned | Rarely in the market. Heavily lags holding |
| [30 days live, RSI on winners](https://www.reddit.com/r/algotrading/comments/1qfw5pl/) | 81.6% | COMMUNITY | Extrapolated to "240%" | 30 days cannot separate this from drift |
| [Short SPY puts, 30-delta](https://tastylive.com/shows/market-measures/episodes/short-puts-converting-to-covered-calls-11-08-2016) | 92% | Seller's media study, snippet | Tail not addressed | Marketing; URL matched by topic, verify before quoting |
| [EUR/USD, no stop](https://www.reddit.com/r/algotrading/comments/vq7bxu/) | 95%+ over 90+ trades | COMMUNITY backtest | No stop, small sample | Top reply flags all three |
| [DOGE perp at 40-50x](https://www.reddit.com/r/Daytrading/comments/1x417av/) | 86% | COMMUNITY replay | +$198 / -$808, and three liquidations cost more than all targets | Author's own warning |
| [Gold Donchian trend](https://www.reddit.com/r/algotrading/comments/1unk44b/) (contrast) | 31% | COMMUNITY backtest | +$126 / -$33 over 18 months | Low win rate can have positive expectancy |
| ["Beat the Market"](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content) (contrast) | 43% daily hit | PUBLISHED BACKTEST | Sharpe 1.33 | Same point; unreplicated |
| [LLM headline signal](https://arxiv.org/pdf/2304.07619) | 93.3% initial reaction; 58% tradable drift | PUBLISHED BACKTEST | The 93% is not tradable | Check which hit rate a claim means |

**Documented blowups show the tail (not self-reports):**

- LJM Preservation and Growth, a $772 million fund selling leveraged puts, fell about 80% over two days in February 2018 ([SteadyOptions](https://steadyoptions.com/articles/the-spectacular-fall-of-ljm-preservation-and-growth-r336), [Financial Planning](https://www.financial-planning.com/news/cambridge-settles-ljm-preservation-growth-fund-case-for-3-5m); that article also quotes a 98% figure I could not reconcile).
- OptionSellers.com: about 300 accounts were liquidated, with $35.3 million of deficits owed by clients ([FA Magazine](https://www.fa-mag.com/news/wiped-out-fund-investors-seek-to-recoup-losses-from-broker-42210.html?section=)).
- The shared pattern, as I read it, is leverage plus short convexity plus concentration.

**How to read any win rate:** compare it with `S / (T + S)`, then with `(S + c) / (T + S)`. If the realised rate is not clearly above that, it contains no information. Then ask for payoff ratio, worst loss and whether the sample holds a crash.

## The math should target net growth under a strict trial budget

Everything labelled own arithmetic was computed by the researchers and appears in no cited source. Thresholds are conventions or judgement.

| Issue | Replace with | Formula or rule (plain text) |
|---|---|---|
| Objective | Lower confidence bound on net log growth, under stressed costs and hard risk limits | `LCB = mean(log(1 + r_net)) x 252 - 2 x SE`, at double measured slippage. Use Sharpe to test significance and log growth to choose size |
| Win rate as a score | Diagnostic only | Break-even `p = L / (W + L)` |
| Fitting cell by cell | Test against a matched benchmark | Matched time exit, same-universe equal weight, random entries, flip test |
| Too many trials | A ledger of every run | Minimum backtest length is bounded above by `2 x ln(N) / SR^2` years ([Bailey et al.](https://carmamaths.org/jon/backtest.pdf)) |
| Overstated Sharpe | Deflated Sharpe, PBO, shrinkage | [DSR](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf), [PBO via CSCV](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf). Shrink: `E[SR] = obs x tau^2 / (tau^2 + SE^2)` |
| Multiple comparisons | Reality check or SPA | Studentised and recentred ([Hsu and Kuan](https://c.mql5.com/forextsd/forum/211/Re-Examining%20the%20Profitability%20of%20Technical%20Analysis%20with%20Whitets%20Reality%20Check%20and%20Hansen9s%20SPA%20Tes.pdf)) |
| Parameter choice | Middle of a broad plateau | SE of a Sharpe difference is about `sqrt(2 x (1 - rho) / years)`. At rho 0.9, 0.18 on 6 years and 0.10 on 20. A sharp peak is a rejection (logical, not tested) |
| Position size | Minimum of four limits | `w = min(name_cap, R_stop / stop_distance, R_gap / G, b / sigma)`. Add a sector check: `sum(w x G_sector)` under `R_sector`, against broker positions plus open orders. Use a larger G when earnings fall in the hold |
| Kelly | Upper bound and warning, not an input | `f* = mu / sigma^2`. `g = (2k - k^2) x SR^2 / 2`. Keeps 44% of growth at k = 0.25, 75% at 0.5, 0% at 2 |
| Signal blending | Equal weights of capped cross-sectional z-scores | Estimated weights add bias and variance ([Claeskens et al.](https://lirias.kuleuven.be/retrieve/373254)) |
| Churn | Buy/hold band | Enter top 10% of score, exit below top 20-30%. Rebalance when weight drifts over 25% of target (JUDGEMENT; test 2-3 coarse widths) |
| Drawdown rule | Smooth exposure scaling with a reset, tested | `exposure = clip(1 - DD / DD_max, 0.3, 1)` (Hypothesis) |

**Trials against years** (own arithmetic, independent trials, skill-less expected maximum Sharpe). Hidden trials are easy to underestimate because the bars rise slowly.

| Trials N | MinBTL for Sharpe 1 (years) | Bar on 6 years | Bar on 20 years |
|---:|---:|---:|---:|
| 5 | 1.4 | 0.49 | 0.27 |
| 20 | 3.6 | 0.78 | 0.43 |
| 45 | 5.0 | 0.91 | 0.50 |
| 100 | 6.4 | 1.03 | 0.57 |
| 500 | 9.3 | 1.25 | 0.68 |

Four consequences follow.

- **Parameter budget (JUDGEMENT).** On about 20 years of data: at most 10-20 lifetime trials, 3-5 free parameters, 2-3 coarse values each, and not all crossed. Fix the rest by convention: 12-1 month momentum, monthly rebalance, equal signal weights. The bot's roughly 63 parameters cannot all come from a backtest. Delete any that cannot be defended without one.
- **Shrinkage on the old headline.** Sharpe 1.13 over 6 years has an SE of 0.52. Priors of tau 0.3 and 0.5 give 0.28 and 0.54 (own arithmetic; tau is judgement). That fits the empirical decay: median Sharpe fell 73% from backtest to live ([Suhonen et al., via Alpha Architect](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/)).
- **Do not use plug-in Kelly.** Expected growth from an estimated mean is `(SR^2 - SE^2) / 2`, which is negative when SE exceeds SR. At true SR 0.3 over 6 years it is -4.2% (own derivation, IID). Single-name Kelly at alpha 5% and idiosyncratic vol 30% gives 55%, half Kelly 28%, about the concentration the bot reached. Errors in means dominate; [MacLean et al.](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf) cite 20:2:1 against variances and covariances.
- **Drawdown math says the 10% breaker was doomed.** Simulated at 15% vol, Sharpe 1.0 still has a mean 10-year maximum drawdown of 23%, and Sharpe 0.5 has 31% with 3.6 years under water, with no gaps or fat tails, so real outcomes are worse (own Monte Carlo). CPPI has the same absorbing failure near its floor, and at multiplier 3 a -33% gap breaks the floor. Tail hedging by buying puts has a persistent cost ([AQR](https://www.aqr.com/-/media/AQR/Documents/Journal-Articles/Journal-of-Systematic-Investing-Vol-1-Issue-1--Tail-Risk-Hedging-AQR.pdf), which sells trend, so conflicted). Smaller positions are the practical hedge at this size (JUDGEMENT).

## Conflicts between the notes and the earlier report, and which figure applies

| Topic | The figures | Which applies to what |
|---|---|---|
| Benchmark | SPY 12.61% against French 14.23% | Both correct, for different windows and indices. See the benchmark check |
| Stops | Earlier: exits "protect the account", since a fixed 20-day hold would have lost an estimated $22,852. New: barrier cells lose about 2-5 points a year to a matched exit | No real contradiction, and `g = mu - c / E[tau]` explains both. When entries have negative drift, as live entries did (lagging SPY 2.60% at 20 days), leaving sooner loses less. When entries have positive drift, it costs return. Exits limit damage from bad entries and do not make an edge. The earlier estimate covers one regime with no capital limit. The new tests use a hindsight list and fixed barriers, not trailing stops or Han's monthly reset. So the stop question stays Hypothesis, and any test needs a matched control |
| IEX effect on stops | Earlier: IEX lows sit above consolidated lows on about 38% of stock-days, and the headline drops from 15.3% to 12.75% with drawdown -12.2% to -17.85%. New: IEX against Yahoo "does not change conclusions" | Both hold. Grid averages over 83,076 entries are robust (5/5 gross 40.1 against 41.1 bp). A single concentrated path with risk rules is sensitive. Use consolidated data for anything that will drive the live engine |
| Alpaca SIP cost | Free against $99 a month | History at least 15 minutes old is free ([FAQ](https://docs.alpaca.markets/docs/market-data-faq)). Real-time, latest and snapshot SIP, and OPRA, need $99 a month ([docs](https://docs.alpaca.markets/docs/about-market-data-api)). Daily research needs no subscription. An intraday sleeve scanning a universe would: $1,188 a year, 1.19% of equity |
| Does the free key serve SIP? | The new data note says not tested. The earlier forensics pulled SIP daily and 1-minute bars with the free key | Technically yes, for the dates pulled. Entitlement stays open: [paper-only wording](https://docs.alpaca.markets/docs/paper-trading) says "only entitled to receive and make use of IEX market data". Read the agreement before signals depend on it. Depth before 2020 is not confirmed |
| Feed history | About 2020-07, "since 2016", "7+ years" | About 2020-07 applies to `feed=iex` in practice. MEASURED: local databases and an October refetch from 2018-01-01 hold one stray SPY bar on 2018-11-01, then continuous bars from 2020-07-27. "Since 2016" is Alpaca's [plan table](https://docs.alpaca.markets/docs/about-market-data-api). "7+ years" is its [marketing page](https://alpaca.markets/data). Neither was verified for depth. The 2011-2020 test used Yahoo |
| IEX volume share | 3-4%, 3.8%, 4.7%, 7.8%, and 2.4% of AAPL trades | Definitions differ: overall, intraday, exchange-only and one stock's trade count on one day. All self-reported or single-point. Use "under 10% of volume" and do not build volume signals on IEX |
| Vendor | Earlier: Norgate plus a free membership list, and skip paying on the composite. New: Sharadar first, and rerun the composite first | Sharadar is the cheaper bundle and Norgate has the clearer licence, so licence reply decides. Buy only if you continue past the index decision. Once data exists, run the composite once as a harness calibration. It is not a rescue attempt |
| Name cap | Earlier: 5-10%. New: 3-5% at entry | Use 3-5% at 25-50 names. All are judgement. Gap math favours the lower range |
| Candidate signal | Earlier S1: ranked 12-1 momentum. New: profitability ranks above momentum | Test both as pre-registered candidates. Momentum has higher turnover and an IR near zero since 2016 |
| Trial-adjusted Sharpe | Earlier: alpha DSR 0.72-0.81. New: 0.80, 0.45, 0.17 on Sharpe 1.13 | Use the earlier one, since it rests on recorded runs. The new one is an illustration with guessed inputs on a superseded Sharpe. Both fail 0.95 |
| Post-publication decay | 58% ([McLean and Pontiff](https://www.gwern.net/doc/economics/2016-mclean.pdf)), about half (Falck), 12% (Chen and Zimmermann, via JKP) | Different methods. Plan on at least half, as judgement |
| Chen and Velikov | 8 bps (working paper) against 4 bps (JFQA) | Use JFQA for the headline |
| LLM results | 150% at 10 bp, to Dec 2023 (v5) against over 100% at 10 bp, to May 2024 (v6) | Use v6 |
| Taiwan day traders | About 5% profitable against about 20% | Use 5%, read from the working paper. The 20% is an unverified search snippet |
| Reversal costs | -1.28%/mo net against 30-50 bps/week in large caps ([de Groot et al.](https://ideas.repec.org/a/eee/jbfina/v36y2012i2p371-382.html)) | My reading: a broad value-weighted decile sort against a large-cap design. Unresolved. Use the bot's measured costs |
| Means against variances | 20:2:1 against 10-11x | Sources disagree. Direction agrees; do not quote a multiple |
| Put-write | 10.13% vs 9.85% (1986-2015), 6.59% vs 7.09% (2006-15), 8.30% vs 13.53% (recent 10y, tracker) | Different windows, and the last is lower quality. Sponsor-linked, and skew flatters Sharpe |

## Decide first: the index option stays on the table

| Option | What it is | When it fits (JUDGEMENT) |
|---|---|---|
| A. Index only | 80-100% in a total-market or S&P 500 ETF, with no bot on real money. Keep the repo as a learning project | **My default for any real money.** Near-zero cost and operating burden. Accepts drawdowns of -25% to -50% |
| B. Index plus a small satellite | 10-20% in a quality, low-vol or managed-futures ETF, chosen in advance | If you want a tilt without running a stock book. Expected gain is small and unprovable |
| C. Rebuild as paper research | The ordered list below, with the bot earning any live slot | If the goal is skill and learning. Expect it to fail to clear the index, which is a valid outcome |

This is a decision about what the bot is for. The evidence does not support building it to beat the index, though it does support building it as a clean research instrument. A trend rule on the core remains a drawdown or behavioural choice and is not a return source. In the earlier audit's comparison, SPY's 200-day filter gave up 3 to 5.4 points of CAGR.

## What to add, in order

Status: **Supported** means a measured failure or primary source backs the action. **Engineering** means design judgement. **Hypothesis** means test before believing. None of these is a known improvement to returns. Schema names are proposals and have not been implemented.

| # | Add or do | Why | Status | Cost |
|---:|---|---|---|---:|
| 1 | Stop the unidentified buyer: new paper account and keys. One writer, unowned-activity halt, pre-trade gate, confirm what EC2 runs (earlier O1-O4) | Every result is uninterpretable otherwise | Supported | $0 |
| 2 | Repair CRWD, scan all splits, check EC2 | Live data is wrong today | Supported | $0 |
| 3 | Data-quality gate in `validate_data`: exchange calendar, partial-universe days, staleness, jumps unexplained by a corporate action, OHLC validity. Block entries on failed symbols. Log earnings fail-open | It would pass the CRWD error now, and download errors fail silently | Supported | $0 |
| 4 | Hard caps against broker positions plus open orders. Replace the absorbing 10% breaker. Delete pyramid code. Keep the rest of R1-R5 | 32.3% name and 61.5% pair breaches. The defect is measured | Supported as control. Levels are judgement | $0 |
| 5 | Benchmark module: total return, exact strategy dates, stated dividend treatment, plus equal-drawdown SPY and cash | This report's check; earlier record fixes (O5) | Supported | $0 |
| 6 | Trial ledger, append-only, seeded from git and audit outputs, with the composite counted | Budget is meaningless without it | Supported in principle | $0 |
| 7 | Validation harness: matched time exit, same-universe equal weight, random-entry placebo, flip test, stressed costs, LCB, DSR, PBO, SPA | Our failed runs show how easily a false edge appears (p = 0.002 turned into p above 0.2 with a better control) | Supported | $0 |
| 8 | Raw bars plus `corp_actions`, adjustment at read time. Record feed and `ingested_at`. Fix `pipeline.py` line 45 `end` for SIP. Fills and share counts on raw | Stitching and HON errors | Supported | $0 |
| 9 | Shortfall ledger per order: arrival quote, model fill, fill, missed quantity | Fill quality is the input to every frequency decision | Engineering | $0 |
| 10 | Security master, dated sector classification, `universe_as_of(date)`, delisting handling with 0%, -30%, -55% sensitivity | Static list is the most fixable flaw | Supported | $499/yr or $630/yr. Only under option C |
| 11 | `observations` store with `available_at`, ported from Chui, one `as_of` reader, and a test that plants a future row | Prevents look-ahead by construction | Engineering | $0 |
| 12 | EDGAR for past earnings dates. Fail closed on missing dates | yfinance nearest-date, fail-open. Vendor dates can be wrong by a session | Fail-closed Supported. Rule itself Hypothesis | $0 |
| 13 | Daily forward snapshots: earnings calendar, FINRA, ICE spreads | Sources overwrite themselves | Engineering | $0 |
| 14 | Licence register. Keep vendor data and WRDS extracts out of git. Review the tracked `data/market_data.db` | Redistribution bans | Supported by the terms | $0 |
| 15 | Only then: sizing rule, hold-band rebalancer, candidate signals, through the experiments below | Everything before this makes those tests believable | Hypothesis | $0 |

**Chui Twin connection, only as far as the notes support:** reuse its `available_at` discipline and its `adapters/edgar.py` and `adapters/fred.py`. Chui's loss to consensus over 6 quarters of one company has too few observations to prove much, and does not support a forecasting edge. Its edge against prices is untested. It has 17 twins, only two of them hand-built, and consensus figures for just one company, so it cannot yet justify buying estimates. Do not wire its GDELT, TSA or sitemap inputs into this bot, as they have no return evidence here.

## How this changes the earlier rebuild plan

| Earlier item | Change |
|---|---|
| First decision (index versus repair) | Unchanged and reinforced. Options A to C above |
| O1-O5 operations | Unchanged, still first. CRWD joins them as a same-priority data fix |
| O6 consolidated data | Now specific: free history technically works, entitlement unresolved, and `end` needs fixing |
| R1 caps | Move to 3-5% at entry over 25-50 names (judgement), from 5-10% |
| R3 and R4 breaker | Stronger case. Drawdown math shows a 10% limit at equity vol is expected to trip. Add smooth scaling as a test arm |
| R6 gap sizing | Now a formula with a four-way minimum |
| R7 earnings | Unchanged in direction. EDGAR dates first, then test blackout on against off |
| R8 stops | Same three arms, but add a matched time exit and a random-entry control. **Drop any search over target and stop levels** |
| S1 candidate | Profitability tilt tested alongside 12-1 momentum, with a hold band. ETF preferred first |
| S3, S5, S6, S7 | Unchanged, all Hypothesis. MR as short-volatility-like risk stays a concern, from a snippet-level source |
| S4 remove target and 45-day hold | New evidence supports the direction, but only on a hindsight list. Still Hypothesis |
| S8 entry timing | Unchanged. Measure in micro-live |
| V2-V3 | Add SPA, flip test, matched exit and LCB. Use a 10-20 lifetime trial budget |
| V4 | Sharadar first, Norgate if the licence is unclear. Run the composite once for calibration |
| V6-V7 forward | Unchanged. Do not gate on forward returns |
| New | No intraday build. A SPY/QQQ paper sleeve is the last optional test, and stocks-in-play ORB is out |

## Experiments, with pass marks set in advance

**All pass marks and parameter limits below are JUDGEMENT.** No published standard sets them, except where a source is named. DSR 0.95 is the level in the paper's worked example, and t above 3 follows [Harvey, Liu and Zhu](https://nber.org/papers/w20592). Clean data is scarce: 2011-2020 has been seen, so it is a check and not an unseen test. Truly clean data comes only from forward trading. Each experiment runs once on a point-in-time universe with delisted names, net of double measured costs. Sensitivity runs on delisting assumptions are not counted as trials. Total below: 16 trials, inside the budget.

| # | Experiment | Trials | Pass mark | If it fails |
|---:|---|---:|---|---|
| E1 | Data gate: CRWD repaired, all-symbol split scan clean, SIP against IEX difference reported | 0 | Zero unexplained jumps above a split ratio. Thin dates explained | Stop. Nothing below is believable |
| E2 | Composite, frozen, on point-in-time data: harness calibration | 1 | To stay alive: beats same-universe equal weight, random-entry placebo median and SPY total return, with DSR on recorded trials at 0.95 or more | Retire. Do not retune |
| E3 | Long-only profitability, 50+ names, annual rebalance, hold band, against SPY total return and the QUAL-type ETF | 2 | LCB of net log growth at least equal to SPY's. Max drawdown no worse than SPY's by more than 5 points. Turnover under 5% a month one-sided | Use the ETF or the index. Significance against the index is not expected, so this mainly tests whether DIY beats buying it |
| E4 | Ranked 12-1 momentum, 50+ names, monthly, two band widths | 2 | Beats E3 and equal weight on LCB, PBO under 0.2, DSR 0.95 or more, survives a neighbouring band width | Drop momentum. ETF at most |
| E5 | Exits on the E3 or E4 winner: no stop with exposure scaling; 3-4 x ATR; month-reset stop | 3 | SPA p under 0.05 against the matched time exit, or drawdown at least 3 points shallower with CAGR cost under 1 point | No per-name stop except a catastrophic safeguard, which must itself be tested in paper |
| E6 | Breadth and weights: 25 against 50 names, capped equal against inverse vol | 3 | Largest single-name stress loss at most 1% of equity. Net LCB not below base by more than 2 SE | Keep capped equal weight at 25 |
| E7 | Earnings blackout on against off, EDGAR dates | 2 | Blackout must lift LCB, or cut worst single-name loss by a third without lowering LCB by more than 2 SE | Remove blackout only with gap-aware sizing in place |
| E8 | Filing-text change as a negative filter, one preset definition | 1 | Excluded names trail retained names at t above 3, net, on point-in-time data | Drop. Do not add an LLM reader |
| E9 | Frequency: weekly check with hold band, two tranches, compared to monthly on the winner | 2 | Net LCB higher at double costs, turnover no more than 1.5x | Keep monthly |
| E10 | Optional, last: one preset SPY/QQQ intraday rule in paper, SIP data, quote-based fills, flat overnight | Counted separately, forward only | At least 400 logged trades, net edge above 0 at double costs plus an added 1-2 bp a side, t above 3. Then micro-live | Stop intraday work |
| E11 | Falsification on every surviving signal: flip test and random-entry test. The method comes from a [community post](https://www.reddit.com/r/algotrading/comments/1xkssyv/), and the logic stands independently | 0 | The flipped signal must not also earn. The real signal must beat the 95th percentile of random entries | Reject the signal as drift |
| E12 | Forward paper gates (earlier V6): 60 clean sessions, 95% signal parity, 100+ logged entries and exits, vol and drawdown in the backtest range. Then micro-live, 100-300 fills, with a pre-written stop rule | 0 | Operational, not return based. At true Sharpe 0.5, rejecting zero takes 11-16 years | Fix the implementation or stop |

If nothing passes E2 to E9, the result is option A, and that is a finding worth having.

## What paper fills cannot show

The account is paper. Per [Alpaca's documentation](https://docs.alpaca.markets/docs/paper-trading), paper orders fill against the NBBO with no check of quote size, and no market impact, latency slippage, price improvement, regulatory fees or dividends. [Staff also say](https://forum.alpaca.markets/t/recently-seeing-partial-fills-on-market-opg-order-s-p500-stocks/13906) OPG orders do not fill at the auction price. So paper cannot show:

- Real spread paid at the open, or whether stops fill near their level outside gaps.
- Real markouts and wholesaler price improvement. Same-time retail orders differ across brokers ([Schwarz et al.](https://econpapers.repec.org/RePEc:bla:jfinan:v:80:y:2025:i:5:p:2507-2541)).
- Auction fills, or how partial fills behave. Earlier work found random partials shaped the record.
- Dividends, which understate returns on paper, and all taxes, including wash-sale deferrals.
- Whether heavy order flow gets classed as "non-retail" ([fee schedule](https://files.alpaca.markets/disclosures/library/BrokFeeSched.pdf)), since the threshold is not stated.

The earlier 7-8 bp per side and any future paper profit are therefore not evidence about live cost. Bias direction is mixed. Paper can falsify an implementation, but it cannot prove viability. Only micro-live can measure execution.

## Conclusion

The owner came with a reasonable intuition that a small repeatable edge, taken many times with fixed exits, should compound. The evidence shows where that fails: an exit rule cannot manufacture drift, repetition multiplies expectancy of either sign, and the win rate that makes such a system feel right can be bought for nothing, even with random entries. The positive lesson is that the project's scarcest input is believable tests, and it has more upside than any signal. A repaired data store and a harness that rejects its own best-looking cell have value even if every candidate fails. Our own failed runs showed one false p of 0.002 disappearing under a better benchmark, which is the kind of mistake that a retail strategy normally ships with.

So the rebuild should be judged by whether it can tell the owner "no" reliably and cheaply. Expect that answer often. The index then stops being the option left over after failure and becomes the benchmark the bot has to earn its way past, on a budget of a few honest trials, with paper results read as software checks until micro-live says otherwise.
