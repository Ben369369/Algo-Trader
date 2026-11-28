# Practitioner and community evidence: what retail and independent algo traders report works and fails

Research date: 2026-11-01. All community material is unverified self-report with strong survivorship and selection bias. Nothing labelled "anecdote" is measured performance.

## Reddit: what do people claim worked live, what failed, and what is the recurring advice?

### Takeaway
Across the threads I could read, I found no Reddit claim backed by an audited, multi-year, crash-spanning record. The most-upvoted "live" posts are short (days to about a year), and the recurring advice is about validation, costs and sizing rather than any specific strategy.

### Cited Findings

**Access and method (read this before using anything below)**
- www.reddit.com returned HTTP 403 and old.reddit.com redirected to a login page, which I did not use. The search tool also refuses reddit.com as a domain.
- Post and comment text came from the public Arctic Shift archive (`arctic-shift.photon-reddit.com/api`). The Reddit permalinks below are built from archived post IDs, and I did not open them on Reddit itself. Scores are as archived and may be stale.
- This is a title-keyword sample (phrases such as "live results", "win rate", "blew up"; at most 100 posts per query; about 740 unique posts). Ranking by score covers my matches only, so it is NOT the true all-time top list of any subreddit.
- Coverage: r/algotrading (good), r/LETFs, r/Daytrading and r/thetagang (partial). r/quant returned mostly irrelevant titles. r/options timed out and no posts were usable, and r/mltraders was rate-limited. r/quantfinance, r/SecurityAnalysis and r/swingtrading were not read in any useful way.
- Year-end results threads did not surface from the keyword search.

**Live claims, all anecdote unless noted**
- "Turned $5k into $200k" with ML, 2019, score 653: the post body is not in the archive. A top commenter summarises it as a "multi-exchange liquidity-taking strategy" using short-term order-book predictions, and another asks "is there any way you can prove that you made 200k?" No proof seen. — [r/algotrading e28gno, 2019-11-26](https://www.reddit.com/r/algotrading/comments/e28gno/)
- FX mean reversion, 100% automated, one year live: the author's comment reports about 400 round-trip trades and "about 60%" return, and says results differ "tangibly" between brokers. One year, no statement seen in the excerpt. — [r/algotrading 18r17fk, 2023-12-26](https://www.reddit.com/r/algotrading/comments/18r17fk/)
- Portfolio approach: 40+ machine-generated uncorrelated strategies with "stupidly simple" low-parameter signals, and multi-market out-of-sample testing called "the GOAT of robustness tests". Claims algo trading since 2021 and "up 45% this year". Unverified, and the commenter relies on a commercial generator (StrategyQuant X). — [r/algotrading 1hpyqcb, 2024-12-30](https://www.reddit.com/r/algotrading/comments/1hpyqcb/)
- CFD portfolio with public Myfxbook, 2+ years, 23.6% mid-2026: the useful content is the failure detail. A code bug fired 2-3% risk instead of 0.25% ($3,000-4,000 versus $500-600 per trade), and backtests run on 1-minute data did not match live until the author moved to tick data. Myfxbook verifies account activity, but I did not inspect this account. — [r/algotrading 1ump7zm, 2026-07-03](https://www.reddit.com/r/algotrading/comments/1ump7zm/)
- 1DTE SPX butterflies with Kelly sizing: "I routinely bet more than 5% on a trade sometimes even 35%". Very short description, no multi-year record seen. — [r/algotrading 12dkxi7, 2023-04-06](https://www.reddit.com/r/algotrading/comments/12dkxi7/)
- Bug-found exit raised a roughly 1.1 profit factor strategy to profitable, live since January 2026 by the author's account. The top comment warns "Watch out for lookahead bias". — [r/algotrading 1v06g8t, 2026-07-18](https://www.reddit.com/r/algotrading/comments/1v06g8t/)

**The closest thing to a real-money public experiment**
- u/Gehrman_JoinsTheHunt has posted regular updates since March 2024 on three $10,000 leveraged ETF portfolios (HFEA UPRO/TMF 55/45, 9Sig, and SSO 200-day rotation from "Leverage for the Long Run") against a $10,000 FXAIX control, stating "all data... represents actual, live investments with real money" with no added contributions. The November 2026 update says HFEA "continues to lag overall". No statements seen, small capital, and the period is under three years with no severe crash. Balances are not in the archived text (probably in images). — [r/LETFs 1xkk3pi, 2026-10-31](https://www.reddit.com/r/LETFs/comments/1xkk3pi/); [start post 1bivl9k, 2024-03-19](https://www.reddit.com/r/LETFs/comments/1bivl9k/)

**Recurring failure stories**
- Nine years, hundreds of indicator strategies with walk-forward testing on crypto and FX: "strategies based on technical indicators just don't work consistently", and many "worked for a couple of months". — [r/algotrading 10k14w5, 2023-01-24](https://www.reddit.com/r/algotrading/comments/10k14w5/)
- Four years of development, a 7-year backtest, then an unprofitable live year. — [r/algotrading 1556pt4, 2023-07-20](https://www.reddit.com/r/algotrading/comments/1556pt4/)
- About 55 pre-registered variants, 2005 onward, with real costs, a "flip test" (trade every signal backwards) and a random-entry test. The bot's original entry "was picking direction at random"; a trend system on indices made money with random long entries too ("Rising markets fool backtests"); "Costs decide everything"; one momentum idea survived but was too small after costs to go live. Self-reported and demo-stage, but the method is the most useful item in the sample. — [r/algotrading 1xkssyv, 2026-10-31](https://www.reddit.com/r/algotrading/comments/1xkssyv/)
- Losses clustered more than expected after optimising win rate; a top reply says fixed-fraction and Kelly sizing "assume trade outcomes are IID". — [r/algotrading 1sdv0jw, 2026-04-06](https://www.reddit.com/r/algotrading/comments/1sdv0jw/)
- Daily-bar mean reversion critique: "the signals are very delayed, and you cannot get the stocks with the signaled prices", and another reply says the setup "does not outperform buy & hold" after short-term tax. — [r/algotrading 1rjvxjy, 2026-03-03](https://www.reddit.com/r/algotrading/comments/1rjvxjy/)

**Recurring advice (commenter opinion)**
- Fewer parameters and simplicity after overfit forward-test failures. — [1hpyqcb](https://www.reddit.com/r/algotrading/comments/1hpyqcb/)
- Incubate "for at least 6 months" and then monitor live against backtest statistics. — [18r17fk](https://www.reddit.com/r/algotrading/comments/18r17fk/)
- "Win rate is vanity, position sizing is sanity." — [1sdv0jw](https://www.reddit.com/r/algotrading/comments/1sdv0jw/)
- Survivorship in the forum is acknowledged by its own users: "At least 90% of the posts I've seen have been coming from people that are still trying to make it." — [r/algotrading 1vwqazs, 2026-08-23](https://www.reddit.com/r/algotrading/comments/1vwqazs/)

### Inferences
- Upvotes appear to reward dramatic equity claims and honest failure write-ups about equally; score is not evidence of performance.
- The flip test and random-entry test are cheap and could be applied to this project's signals as a falsification step. They attack drift-driven false positives directly, which matters for any long-only equity backtest.
- Differences between brokers and between minute and tick data recur as the live-versus-backtest gap. Execution realism looks like the most common self-reported cause among those who diagnosed one.

### Gaps
- No broker statements could be inspected for any Reddit claim.
- True top-of-all-time lists, year-end results threads and most of r/options, r/quantfinance, r/mltraders and r/SecurityAnalysis could not be read.
- Survivors who stopped posting and deleted posts cannot be counted, so no base rate can be derived from Reddit.

## High win rate systems: claims, payoff asymmetry and whether the record survives a crash

### Takeaway
High win rates are consistently bought with small wins and larger, rarer losses, and the documented disasters come from short-option books with leverage. Win rate alone carries little information; payoff ratio, worst loss and whether the sample includes a crash are what matter.

### Cited Findings

| System | Claimed win rate | Avg win vs avg loss | Tail / crash record | Evidence grade |
|---|---|---|---|---|
| RSI(2) on S&P, vendor backtest, Oct 2016-Oct 2026 | 71.23% over 73 trades | +1.22% / -2.10%, breakeven WR about 63% | Max DD -21.5%; CAGR +1.7% vs buy and hold +13.5%; no slippage mentioned | Vendor backtest ([Backtrex](https://backtrex.com/en/backtests/connors-rsi-2-sp-500), run 2026-10-02) |
| RSI(2) on Nasdaq-100, same vendor | 75.38% over 65 trades | About +1.58% / -3.11% | Max DD -25% | Vendor backtest, search snippet ([Backtrex](https://backtrex.com/en/backtests/connors-rsi-2-nasdaq-100)) |
| RSI(2) <10, exit >80, SPY since 1993 | Not stated in excerpt | Not stated | 9% CAGR, invested about 28% of the time, 34% peak DD | Quantified Strategies repost, snippet ([pulse.bot](https://www.pulse.bot/stock-trading/news/larry-connors-rsi-strategy-still-performing-well-10e9917d-7a64-4f63-89af-177f2f68a18a/)) |
| Oversold RSI on trailing winners, 30 days live | 81.6% | "only take 3% from each trade" | 16.8% in 30 days extrapolated to "240%"; a commenter asks about 2022 | Anecdote ([1qfw5pl, 2026-01-17](https://www.reddit.com/r/algotrading/comments/1qfw5pl/)) |
| Short SPY puts, 30-delta, managed at 50% | 92%, with about 8% assigned | Not in snippet | Not addressed in snippet | Broker-media study from a seller of the approach, snippet ([tastylive 2016](https://tastylive.com/shows/market-measures/episodes/short-puts-converting-to-covered-calls-11-08-2016); URL matched by topic, please verify) |
| Short SPY puts vs short calls vs long puts | 85% / 71% / 32% | Not in snippet | Not addressed in snippet | Same, snippet ([tastylive 2016](https://www.tastylive.com/shows/market-measures/episodes/long-puts-vs-short-puts-vs-short-calls-12-08-2016)) |
| 0DTE SPX opening strategy | Not extracted | A commenter quotes a trade "risking $1,405 to make just $95"; the author calls it an extreme sample | Implied breakeven about 93.7% on that trade (my arithmetic) | Anecdote ([1nc1p7q, 2025-09-08](https://www.reddit.com/r/algotrading/comments/1nc1p7q/)) |
| Scalping FX and indices, one month | 68.8%, 200+ trades | Not given; +$12,949, capital not given | One month only | Anecdote ([1svogsr, 2026-04-25](https://www.reddit.com/r/algotrading/comments/1svogsr/)) |
| 5-minute EUR/USD regression, no stop | 95%+ over 90+ trades | 15-point take-profit, no stop | Backtest only; top reply: ">95% win rate. >No stop loss. >Very small sample size." | Backtest ([vq7bxu, 2022-07-02](https://www.reddit.com/r/algotrading/comments/vq7bxu/)) |
| DOGE perp replay at 40-50x | 86% (25W/4L) | +$198 / -$808; zero stops; three liquidations cost more than all take-profits | Author calls it "the most dangerous stat I've ever had" | Simulated replay ([1x417av, 2026-10-12](https://www.reddit.com/r/Daytrading/comments/1x417av/)) |
| Contrast: gold Donchian trend | 31% over 1,136 trades | +$126 / -$33 | 21.41% DD, 18-month backtest only | Backtest ([1unk44b, 2026-07-04](https://www.reddit.com/r/algotrading/comments/1unk44b/)) |

**Documented blowups**
- LJM Preservation and Growth: a $772 million alternative mutual fund selling leveraged naked puts on S&P futures, with a prospectus objective of "capital appreciation and capital preservation". The VIX went from 17 to 37 on Feb 5, 2018; the fund fell a further 54.6% on Feb 6, about 80% over two days. Morningstar's Gretchen Rupp said it "may be the biggest two-day drop for a mutual fund ever". The author's own simulation puts the unlevered strategy at about -10 to -15% on Feb 5. The host page also promotes an unrelated unverified options service. — [SteadyOptions](https://steadyoptions.com/articles/the-spectacular-fall-of-ljm-preservation-and-growth-r336)
- LJM aftermath: Cambridge Investment Research agreed to pay $3.5 million in a FINRA settlement (March 2021) over inadequate due diligence and supervision, neither admitting nor denying; holders on Feb 6, 2018 lost 80%, while the article also says the spike "wiped out 98%" of assets citing Reuters. These two figures measure different things or conflict, and I could not reconcile them. — [Financial Planning](https://www.financial-planning.com/news/cambridge-settles-ljm-preservation-growth-fund-case-for-3-5m)
- OptionSellers.com: about 300 client accounts liquidated by INTL FCStone after an overconcentration in naked natural gas calls and crude puts, with deficits totalling $35.3 million that customer agreements required holders to reimburse. Clients could lose more than 100%. Twelve investors sought more than $7 million through FINRA arbitration. — [FA Magazine, 2018-12-05](https://www.fa-mag.com/news/wiped-out-fund-investors-seek-to-recoup-losses-from-broker-42210.html?section=)
- Cordier blamed a "rogue wave" in natural gas, per search snippet. — [Silver Law](https://www.silverlaw.com/blog/optionsellers-com-suffers-losses-after-natural-gas-declines/)
- Retail selling-puts failure: selling monthly OTM puts on stocks at 52-week lows, repeatedly assigned, not cutting losses; author BlownCamaro. Anecdote. — [r/thetagang ulpfjc, 2022-05-09](https://www.reddit.com/r/thetagang/comments/ulpfjc/)
- Grid and martingale: Myfxbook's own forum says the "vast majority" are "destined to blow up accounts", with warning signs of short account life and equity curves that only rise. Search snippet; direct fetch returned 403. — [Myfxbook forum](https://myfxbook.com/community/new-traders/fallacy-martingalegrid-systems/3130769,1)
- Quantum Emperor EA: 70% drawdown in June 2024 per a review from a VPS vendor, snippet only. — [NewYorkCityServers](https://newyorkcityservers.com/blog/quantum-emperor-review)
- A 2026 Reddit post says Quantum-series EA users "just got liquidated" if they ran without a stop. Unverified. — [1ul8dnd, 2026-07-02](https://www.reddit.com/r/algotrading/comments/1ul8dnd/)

**Community synthesis and comparators**
- "A 90% win rate is basically the fingerprint of mean reversion (and selling options)"; the same poster reports a system winning about 63% of trades that lost money because the average loser was 2.5x the winner. — [r/Daytrading 1ujgqay, 2026-06-30](https://www.reddit.com/r/Daytrading/comments/1ujgqay/)
- A 45-DTE straddle backtest blog notes that top win-rate variants also had some of the largest single losses "as you'd expect for strategies not using loss exits". Snippet; exact post on the blog not confirmed. — [DTR Trading](https://dtr-trading.blogspot.com/2015/10/spx-straddle-45-dte-results-summary.html?m=1)
- Cboe PUT index (systematic put writing), snippets from a search digest whose per-source mapping I could not confirm (the fetch redirected): 2006-2015 worst drawdown -32.7% vs S&P -50.9%; 29.5-year compound return 10.13% vs 9.85%; skew -2.09 vs -0.79, which makes Sharpe flatter the strategy. — [PlanSponsor, snippet](https://plansponsor.com/?p=63824)
- Recent PUT lag: tracker shows 8.30% vs 13.53% annualised over ten years, and drawdown of about 25-37% depending on source and window. — [PortfoliosLab, snippet](https://portfolioslab.com/symbol/%5EPUT)
- Mean reversion as short volatility: a QuantInsti webinar snippet describes Ernest Chan saying mean reversion has "similar characteristics as short volatility strategies", doing well in calm markets with tail risk in crises. The webinar page I fetched did not contain that wording, so treat it as snippet-only. — [QuantInsti](https://blog.quantinsti.com/mean-reversion-webinar-ernest-chan-15-september-2020)
- HFEA is not high-win-rate but shows the regime failure: tracker lists -67.66% for 2022 (a similar mix -57.50%), as stocks and long bonds fell together. Tracker data, mixes vary. — [PortfoliosLab](https://portfolioslab.com/portfolio/afx8py78h6plozj8mbeo6ju3)

### Inferences
- Arithmetic check on Backtrex: 0.7123 x 1.22 - 0.2877 x 2.10 = about +0.26% per trade, consistent with its roughly +18% over 73 trades. A 71% win rate here produced a small absolute return and heavily lagged buy and hold (it was also rarely in the market). This is directly relevant to any MR sleeve judged by win rate.
- The same check on the 31% gold system gives about +$16 per trade x 1,136, or about $18.5k, matching the claimed +$18.9k, so the numbers are internally consistent. That says nothing about out-of-sample validity.
- The blowups share a pattern: leverage plus short convexity plus concentration. The SteadyOptions simulation suggests leverage was the difference between a bad day and ruin, but that is one author's simulation, not a measured counterfactual.
- Selection on trailing winners (1qfw5pl) combined with an oversold entry in a rising market would be expected to look strong; 30 days cannot separate that from drift.

### Gaps
- I found no credible wheel-strategy win rate with a full crash-spanning record.
- No rigorous study links high-win-rate Myfxbook accounts to later blowups.
- No independent RSI(2) live record was found. Published tests are vendor backtests, and thresholds vary.
- Feb 2018 and March 2020 outcomes for retail credit spread traders could not be measured; only anecdotes exist.
- OptionSellers' "~$150mil" loss appears only in a paywalled [Substack title](https://theshortbear.substack.com/p/blowing-up-selling-options), unsourced. LJM's pre-2018 record was not retrieved.

## Substack and blogs: what do seasoned practitioners recommend, and what is their live record?

### Takeaway
Rob Carver is the only practitioner in this search with a detailed, long, self-published live record, and it shows about Sharpe 0.8 raw over 12 years from diversified slow trend futures, with a -16% year included. Most others publish research or sell courses and subscriptions, with no live record I could verify.

### Cited Findings
- Carver, year 12 review (6 Apr 2025 to 5 Apr 2026): futures net +23.7% (prior year -16.3%, "worst ever year trading futures"). Raw monthly mean 13.8%, stdev 17.3%, Sharpe 0.80 with rf=0, versus SG CTA 0.54 and AHL 0.52; correlation with SG CTA 0.68. All-in cost 0.88% of capital (slippage 0.55%, commissions 0.33%); his execution algo saved about 78bp. He says slowest trend models did best in most categories. His annual vol-adjusted table shows -15.4% (2025), -7.6% (2023), +33.8% (2020). Self-published and unaudited, and he sells books; he also notes Sharpe would be lower after deducting the risk-free rate. — [Carver, 2026-04-15](https://qoppac.blogspot.com/2026/04/annual-performance-update-year-12.html)
- Carver's whole-portfolio return was 6.4% versus 23.7% for his Vanguard 80:20 benchmark that year, a reminder that a strong futures year does not automatically beat passive at the portfolio level (the post says futures contributed nearly all of the 6.4%, which implies futures are only part of his capital). — [same post](https://qoppac.blogspot.com/2026/04/annual-performance-update-year-12.html)
- Carver's 2026 research on pooling across instruments: 5-year IS / 1-year OOS median SR 0.557 for asset-class pooling vs 0.046 for no pooling (before costs, per his note). Supports pooling parameters rather than fitting per-instrument. — [Carver, 2026-07-03](https://qoppac.blogspot.com/)
- Kris Longmore / Robot Wealth: 2023 interview snippet lists timing the volatility risk premium, crypto trend and momentum, equity pairs and FX alpha trades. Stresses combining modest noisy edges, and warns of the "backtest cycle of doom". No performance figures found; sells courses and a community. — [IBKR Campus, snippet](https://www.interactivebrokers.com/campus/?p=202446); [Robot Wealth](https://robotwealth.com/about/)
- Moontower / Kris Abdelmessih foreword to Mack and Sinclair's Retail Options Trading: "Edge is the fee the market is willing to pay to offload the risk it doesn't want." Warns against hedges that trigger often and against judging risk mainly by probability ("Evaluate based on consequence"). Foreword to a book, so promotional context. — [Moontower, 2024-10-30](https://moontower.substack.com/p/the-book-for-retail-option-traders)
- Euan Sinclair, secondhand AI podcast digests: retail should avoid 0DTE because of low premiums and costs; selling volatility pays because convexity carries a premium, but "catastrophic claims" are part of the business. Treat as paraphrase. — [Recapio 0DTE digest](https://recapio.com/digest/0dte-the-trap-with-euan-sinclair-the-sharpe-two-podcast-ep-1-by-sharpe-two); [Recapio retail vs institutional digest](https://recapio.com/digest/euan-sinclair-on-retail-vs-institutional-trading-the-outlier-podcast-by-outlier-trading)
- Concretum / Zarattini, Aziz, Barbon "Beat the Market": 2007 to early 2024 SPY intraday momentum, reported 19.6% annualised net, Sharpe 1.33, total 1,985%. Assumes $0.0035 commission plus $0.001 per share slippage; CXO notes a leverage option up to 4x. Authors are tied to a trading firm and a trading education business. I found no independent replication or live record. — [Concretum](https://concretumgroup.com/beat-the-market-an-effective-intraday-momentum-strategy-for-sp500-etf-spy/); [CXO Advisory](https://www.cxoadvisory.com/momentum-investing/complex-intraday-time-series-momentum-strategy-applied-to-spy/)
- Newfound Research: rebalance timing luck often exceeds 100bp annualised; tranching across overlapping portfolios reduces whipsaw and timing risk; more frequent rebalancing captures more signal but adds whipsaw and cost. Search digest. — [Newfound Research](https://blog.thinknewfound.com/2013/08/the-luck-of-the-rebalance-timing/); [author page](https://blog.thinknewfound.com/author/choffstein/page/2)
- Algomatic Trading Substack: claims a public tracker including losers and says Strategy 6 (its RSI(2) variant) has been traded live "for 2+ years". The figures are not readable in the text; it sells a €399/year subscription and says "One winning trade from Strategy #6 pays for the entire year". Marketing. — [Algomatic, 2026-02-14](https://algomatictrading.substack.com/p/strategy-performance-tracker-strategy)
- Ernest Chan: only a webinar listing about how his fund navigated crises; I found no performance record. — [QuantInsti](https://blog.quantinsti.com/mean-reversion-webinar-ernest-chan-15-september-2020)

### Inferences
- Practitioners with the most to lose reputationally converge on a dull message: find a compensated risk or structural reason, diversify, size for survival, and measure costs.
- Carver's 0.88% annual cost and roughly 0.8 Sharpe are a realistic upper-end benchmark for a skilled solo systematic trader. Retail claims of Sharpe above 2 or triple-digit annual returns should be treated as probable short-sample artefacts.
- Carver's negative years show that even a sound system can lose 15% in a year, which sets expectations for how long evaluation has to run.

### Gaps
- I did not reach specific content from Alpha Architect, QuantStart, Adventures in Quant, Systematic Long Short or Quantocracy, or Flirting with Models beyond an episode listing. Do not treat absence as a negative finding.
- Connors' own published critics: only forum comments were found, e.g. a [ProRealCode thread](https://www.prorealcode.com/prorealtime-trading-strategies/rsi-2p-larry-connors/?pnum=5) (forum opinion, snippet).
- No live record found for Robot Wealth, Concretum, Chan's fund, or Sinclair.
- Carver's pre-2015 and rule-level figures, and live-versus-backtest comparison, are not in the post I read; a [2023 review](https://qoppac.blogspot.com/2023/05/trading-and-investing-performance-year.html) covers the latter, unread.

## Verified track-record sources: what do they show about survival and decay?

### Takeaway
Platforms with third-party records show poor median results and heavy attrition where data exists, but rigorous survival statistics barely exist. The strongest finding is Quantopian's: backtest Sharpe explained almost none of out-of-sample Sharpe across 888 algorithms.

### Cited Findings
- Quantopian paper (Wiecki, Campbell, Lent, Stauth): 888 US equity algorithms with at least 6 months OOS. Backtest Sharpe offers "little value in predicting out of sample performance" (abstract: R-squared below 0.025; the superscript is dropped in extraction), and "the more backtesting a quant has done for a strategy, the larger the discrepancy". Nonlinear ML on backtest features reached R-squared 0.17 on hold-out. Note that OOS was short and simulated, and that the "deployment" period is not real-money. — [Paper PDF](https://c.mql5.com/forextsd/forum/208/All%20that%20Glitters%20Is%20Not%20Gold%20-%20Comparing%20Backtest%20and%20Out-of-Sample%20Performance%20on%20a%20Large%20Cohort%20o.pdf)
- Volatility was much more predictable than return: R-squared 0.67 for annual volatility and 0.34 for max drawdown. — [CXO Advisory, 2016-06-02](https://www.cxoadvisory.com/big-ideas/in-sample-vs-out-of-sample-performance-of-888-trading-strategies)
- A Quantpedia summary gives R-squared < 0.25; the abstract's 0.025 is the primary figure, so the summary looks like a typo. — [Quantpedia](https://quantpedia.com/quantopians-academic-paper-about-in-vs-out-of-sample-performance-of-trading-alg/)
- Quantopian timeline: ended live trading in 2017, paper trading in 2019, returned investor money in February 2020 after underperformance, ended contests in May 2020, announced closure in November 2020. QuantRocket (a competitor, so not neutral) concludes crowdsourcing alpha is hard and that hiding code invites overfitting. No fund return figures given. — [QuantRocket](https://www.quantrocket.com/blog/quantopian-shutting-down/)
- Collective2, 2009, the only aggregate I found: 193 active stock systems had median 30-day return -1.9% versus S&P 500 +3.4%; about 18% matched or beat the S&P; mean system age 11 months, median 6; returns hypothetical and before fees; younger systems did worse. One short window, 17 years old. — [CXO Advisory, 2009-07-31](https://www.cxoadvisory.com/?p=4128)
- QuantConnect Alpha Streams v1 ceased in February 2022 for a 2.0 redesign. Broad argued that exposing too much asset information produced selection bias. — [QuantConnect forum](https://www.quantconnect.com/forum/discussion/13441/alpha-streams-refactoring-2-0/)
- Alpha Streams reported an 80-90% submission rejection rate. — [QuantConnect forum](https://www.quantconnect.com/forum/discussion/6737/9-ways-to-get-your-alpha-rejected/)
- Numerai, a counterexample to "crowdsourcing never works": self-reports 2024 at +25.45% net, Sharpe 2.75, one down month, AUM $60M to $450M over three years, JPMorgan capacity up to $500M. Self-reported, one year highlighted, drawdown not stated. — [Numerai, 2025-08-26](https://blog.numer.ai/jpmorgan-secures-500m-capacity/)
- Retail CFD/FX loss disclosures: 49 EU/UK brokers, average 71.0%, median 71.7%, range 51-81%. Broker-reported, methods vary; site has affiliate links. — [BrokerRank, 2026](https://brokerrank.net/research/retail-loss-rates)

### Inferences
- Backtest Sharpe is a weak selector, but volatility and drawdown carry over better. This supports using backtests mainly to size and characterise risk, and live or truly unseen data to judge return. The result comes from one platform's short, simulated cohort, and is not necessarily general.
- Numerai's reported success alongside Quantopian's failure means "crowdsourcing cannot work" is too strong. I did not research why their designs produced different outcomes, so no causal lesson should be drawn from this pair.
- Myfxbook and Collective2 verify activity, not representativeness. A verified account can still be one of many launched, and failures disappear from view.

### Gaps
- I found no study of Myfxbook account survival, and no recent Collective2 survival or decay study.
- Kaggle-style results (for example Jane Street, Two Sigma competitions) were not researched in time.
- Numerai's multi-year net series, including a reported 2023 loss, could not be confirmed from a primary source. Reported AUM figures vary by source.

## Which community claims line up with academic evidence, and how should each be rated?

### Takeaway
Community claims about overfitting, costs and tail risk match the academic record well. Claims of high-return retail day trading, scalping, and 0DTE buying conflict with it. Only long-horizon diversified trend and broad premium collection have reasonably supported logic, and neither has a retail record I could verify.

### Cited Findings
- Brazil: of 19,646 first-time mini-Ibovespa day traders 2013-2015, those trading over 300 days were 97% loss-making; only 0.4-0.5% beat a bank teller's starting salary; no evidence of learning. — [Quantpedia summary of Chague et al.](https://quantpedia.com/retail-day-trading-is-an-uphill-battle/); [paper listing](https://econpapers.repec.org/paper/spawpaper/2019wpecon47.htm)
- Taiwan: about 20% of day traders profit net of fees, 1992-2006, per a search-digest snippet attributing Barber et al. The Quantpedia page I fetched does not mention Taiwan, and the snippet's exact source page was not identified, so verify before citing. Persistence figures were not confirmed. — [Search result set included the Chague paper listing](https://econpapers.repec.org/RePEc:spa:wpaper:2019wpecon47)
- 0DTE: Beckmeyer, Branger and Gayda report retail lost over $70 million in a little over two years, over $50 million of it transaction costs; daily losses rose to $358,000 after May 2022; and "retail investors' selling decisions are profitable" while buying carries most losses. One review cites $125M, which conflicts; the paper's abstract figure is preferred. — [WealthManagement](https://www.wealthmanagement.com/equities/retail-investors-are-in-love-with-same-day-options); [Bloomberg 2023-04-21](https://www.bloomberg.com/news/articles/2023-04-21/day-traders-lose-358-000-per-day-gambling-on-zero-day-options); [Neudata](https://www.neudata.co/literature-reviews/zero-day-to-expiry-options-a-losing-bet-for-retail-traders)
- Publication decay: McLean and Pontiff, 97 predictors: returns 26% lower out-of-sample and 58% lower post-publication. — [Typeset](https://typeset.io/papers/does-academic-research-destroy-stock-return-predictability-3rinmhqstl)
- Later work: decay of 72% using post-2005 data. — [JFQA 2022, snippet](https://core-prod.cambridgecore.org/core/services/aop-cambridge-core/content/view/945133D5A3ECEEAF466AEE91551FD225/S0022109022000874a.pdf/zeroing-in-on-the-expected-returns-of-anomalies.pdf)
- Across 39 markets, only the US shows a reliable post-publication decline in long-short returns. — [Jacobs and Mueller, JFE 2020, snippet](https://econpapers.repec.org/RePEc:eee:jfinec:v:135:y:2020:i:1:p:213-230)
- Close-to-close mean reversion had large drawdowns in the 2020 quant selloff, in a modelled study (not live), search snippet. — ["Quant Bust 2020", arXiv](https://arxiv.org/pdf/2006.05632)

**Claim ratings.** "Verified live record" means third-party or audited evidence; none of the retail items qualify.

| Claim | Rating | Academic or evidence fit | Basis |
|---|---|---|---|
| Backtests overstate; more tuning widens the gap | Well supported (not a performance claim) | Aligned | Wiecki et al. (888 algos); McLean and Pontiff |
| Costs decide short-horizon results | Well supported | Aligned | Beckmeyer et al.; Carver's measured costs; 1xkssyv (anecdote) |
| High win rate does not imply edge; tails dominate | Well supported | Aligned | LJM, OptionSellers; PUT skew |
| Most retail day traders and CFD accounts lose | Well supported | Aligned | Chague et al.; broker disclosures (self-reported) |
| Diversified slow trend futures can work for a solo trader | Plausible, closest to a live record | Aligned | Carver self-published 12 years, unaudited; correlates 0.68 with SG CTA |
| Premium selling earns a real but tail-exposed premium | Plausible | Aligned in concept | PUT index; Sinclair (secondhand); blowups when levered |
| "Selling is safe at 85-92% win rate" | Marketing or misleading | Conflicts on risk | tastylive snippets from a seller; LJM |
| RSI(2) and short-term dip buying has an edge | Plausible, backtest only | Mixed | Vendor backtests; weak versus buy and hold in the one test read fully; no independent live record |
| Combine many simple uncorrelated strategies | Plausible | Aligned loosely | Robot Wealth; 1hpyqcb (anecdote); Carver pooling results |
| Intraday SPY momentum Sharpe 1.33 | Plausible, needs replication | Unknown | Working paper with interested authors; cost and leverage assumptions matter |
| ML or HFT retail bots turning small sums into large ones | Anecdote | Conflicts with base rates | e28gno, unproven |
| 81.6% win rate, 240% annualised | Anecdote or marketing | Conflicts | 30 days |
| Grid, martingale and "verified" EAs | Marketing; blowup-prone | Conflicts | Forum snippets and reviews; no study |
| Crowdsourced alpha cannot work | Disputed | Mixed | Quantopian failed; Numerai self-reports success |
| HFEA leveraged stock and bond | Plausible but regime-exposed | Mixed | -57% to -68% in 2022 in trackers; a small real-money test ongoing |

### Inferences
- The community's most reliable knowledge concerns what fails, because failures are checkable against base rates and documented events. Its claims about what works are the least reliable.
- Published or widely repeated edges should be haircut. A rough prior from McLean and Pontiff is to halve backtested returns before costs, though it comes from long-short anomalies and may not transfer to single-strategy retail systems.
- Beckmeyer's "selling profitable, buying loses" does not rescue short-premium systems if the sample lacks a major tail event; I did not confirm the sample's crash coverage.

### Gaps
- Bryzgalova, Pavlova and Sikorskaya's options loss figures were not retrieved directly. A roughly $4 billion figure in one snippet could not be tied to the paper.
- Taiwan persistence numbers were not confirmed, and no primary paper was read for Barber et al.
- No study was found measuring whether retail algo traders specifically outperform retail discretionary traders.
- Several academic items above were read as abstracts or summaries, not full papers.
