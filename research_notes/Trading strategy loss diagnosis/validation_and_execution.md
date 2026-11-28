# Why Backtests Fail Live: Validation and Execution Protocol for a Small Daily-Bar Alpaca Bot

Research date: 2026-10-31. Alpaca doc versions read (page "last updated" stamps): Paper Trading 2026-07-07; Orders at Alpaca 2026-08-10; Working with /orders 2026-08-18; Market Data FAQ 2026-09-21; About Market Data API 2026-10-06; POST /v2/orders reference 2026-05-27; "How to Fix 30 Common Errors" guide 2026-03-04. Re-check them before relying on them, because features change.

Evidence labels used below:
- **[Primary]**: I read the paper's or document's text.
- **[Abstract]**: I saw only the abstract or a search excerpt.
- **[Secondary]**: a summary by a third party.
- **[Forum]**: Alpaca community forum, staff or user as stated.
- **[My arithmetic]**: my calculation from cited inputs, not a published figure.

Alpaca doc pages were read through a summarizing fetch tool. Spot-check any wording that will be load-bearing.

## Overfitting and multiple testing: what haircut, what procedure?

### Takeaway
Plan on a 50-75% Sharpe haircut, which takes the backtested 1.13 to about 0.3-0.55. Treat the composite as unvalidated until the trial count is recorded and the strategy passes on data it has never seen. The cleanest unseen data available is pre-2020 history on a point-in-time universe, plus everything after July 2026. An internal holdout carved from 2020-26 cannot do this job, because that data has already been seen.

### Cited Findings
**Haircut evidence**
- Suhonen, Lennkh & Perez (JPM 2017) studied 215 bank alternative-beta strategies. Median Sharpe fell 73% from backtest to live (1.20 to 0.31). 30% of strategies had negative live Sharpe. The most complex strategies had a haircut more than 30% larger than simple ones, after fixed effects. [Secondary] — [Alpha Architect](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/); [CXO Advisory](https://www.cxoadvisory.com/big-ideas/live-performance-of-alternative-beta-products/)
- Conflict on the same study: Bailey's site reports a 72% median, falling to 62% when restricted to a 3-year pre/post window. [Secondary] — [Mathematical Investor](https://mathinvestor.org/2017/08/backtest-overfitting-in-smart-beta-investments/)
- Wiecki et al. (Quantopian, 2016) studied 888 algorithms screened from 7,152, with out-of-sample June 2015-Feb 2016. Backtest Sharpe had almost no predictive power (R² about 0.01-0.02). Volatility (R² 0.67) and max drawdown (R² 0.34) were far more predictable. A nonlinear model on several features reached about 0.17. More backtesting days went with a larger IS/OOS gap. One Quantpedia excerpt says R² < 0.25, which appears to be a typo for 0.025. [Secondary] — [CXO Advisory](https://www.cxoadvisory.com/big-ideas/in-sample-vs-out-of-sample-performance-of-888-trading-strategies); [Quantpedia](https://quantpedia.com/quantopians-academic-paper-about-in-vs-out-of-sample-performance-of-trading-alg/)
- Harvey & Liu ("Backtesting", JPM 2015) call a flat 50% haircut a "serious mistake". The multiple-testing haircut is nonlinear: heavy on marginal Sharpes, light on very high ones. A summary reports that gross Sharpe below 0.4 is almost always cut more than 50%, and above 1.0 by at most 25%. [Abstract/Secondary] — [Duke PDF](https://people.duke.edu/~charvey/Research/Published_Papers/P120_Backtesting.PDF); [CXO Advisory](https://www.cxoadvisory.com/big-ideas/navigating-the-data-snooping-icebergs/)
- Harvey, Liu & Zhu (RFS 2016): a newly discovered factor needs t > 3.0, based on 316 factors. [Abstract] — [NBER w20592](https://nber.org/papers/w20592)

**Formal tools**
- MinBTL (Pseudo-Mathematics paper, Theorem 3.1): years needed < 2 ln(N) / E[max Sharpe]². With 5 years of data, "no more than 45 independent model configurations should be tried", or an in-sample Sharpe of 1 with an expected OOS Sharpe of zero is almost guaranteed. MinBTL is "necessary, non-sufficient". [Primary] — [Bailey, Borwein, Lopez de Prado & Zhu](https://carmamaths.org/jon/backtest.pdf)
- The same paper says the hold-out method "does not take into account the number of trials attempted before selecting a model", so it "cannot assess the representativeness of a backtest". [Primary] — [same](https://carmamaths.org/jon/backtest.pdf)
- PBO paper: hold-out is "unsatisfactory" because the researcher has probably already used the hold-out data, and even if not, knows how markets behaved in that period. CSCV instead takes only the time series of all trial returns and swaps all IS/OOS partitions to produce a distribution of OOS performance. [Primary] — [Bailey et al., PBO](https://carmamaths.org/jon/backtest2.pdf)
- Deflated Sharpe: a backtest whose search extent is uncontrolled is "worthless". DSR is a Probabilistic Sharpe Ratio whose threshold is the expected maximum Sharpe across N independent trials. It uses V[trial Sharpes], sample length, skew and kurtosis, and the paper's worked example judges at 95% confidence. [Primary, but equations garbled in text extraction] — [Bailey & Lopez de Prado](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf). The form I use below was cross-checked against a third-party implementation for the expected-max term only — [endgame](https://endgame-ml.readthedocs.io/en/latest/_modules/endgame/utils/sharpe.html): DSR = Phi[(SR - SR0)·sqrt(T-1) / sqrt(1 - skew·SR + (kurt-1)/4·SR²)], SR0 = sqrt(V[SR])·[(1-g)·Z⁻¹(1-1/N) + g·Z⁻¹(1-1/(N·e))]. Verify against the PDF before coding it.
- If trials are correlated, derive effective N by dimension reduction such as PCA. [Primary] — [Pseudo-Mathematics](https://carmamaths.org/jon/backtest.pdf)

**Method comparison**
- Arian, Norouzi & Seco (Knowledge-Based Systems 2024): CPCV beat K-fold, purged K-fold and walk-forward on PBO and DSR. Walk-forward was weakest at preventing false discoveries. The environment was synthetic (Heston, Merton, drift-burst, regime switching). [Abstract/Secondary] — [record](https://bohrium.dp.tech/paper/arxiv/324dfd175c19894198c6e870b5d6427eec1a3ff441baa75b0dbd5e856e73e5f8); [DOI](https://doi.org/10.1016/j.knosys.2024.112477)

### Inferences
- **Applied to Sharpe 1.13** [My arithmetic]: 50% gives 0.56, 62% gives 0.43, 73% gives 0.31. At roughly 10% volatility (implied by the composite's stats, not measured) that is about 3-6% annual excess return, not 14% CAGR. Harvey & Liu's lighter treatment of Sharpes above 1 does not rescue this. Their adjustment assumes the Sharpe itself is honest, while this one also sits on a selected universe and has unmodelled costs.
- **Sampling error alone is large** [My arithmetic from the Lo-style approximation SE about 1/sqrt(years) with daily data]: SE is about 0.41 over 6 years, so a rough 95% interval is 0.33-1.93 before any selection adjustment.
- **MinBTL for 6 years** [My arithmetic from Eq. 3.1]: skill-less search reaches an expected best IS Sharpe of 1.0 at about 80 independent trials, and 1.13 at about 200. This is a generous bound for this bot, for two reasons. The null is zero-mean, and a long-biased strategy in a 2020-26 equity market does not have a zero-mean null. So test **active return against a same-universe benchmark**, not raw Sharpe.
- **Illustrative DSR** for SR 1.13, 6 years, assuming skew -0.5 and kurtosis 6 [My arithmetic; assumed inputs]:

| Effective N | sd(trial SR) = 0.25 | sd = 0.5 | sd = 1.0 |
|---|---|---|---|
| 5 | 0.977 | 0.90 | 0.44 |
| 10 | 0.961 | 0.79 | 0.14 |
| 20 | 0.942 | 0.67 | 0.03 |
| 50 | 0.911 | 0.49 | <0.01 |
| 100 | 0.884 | 0.37 | <0.01 |

  Result is decided by two numbers nobody has recorded yet, effective N and the dispersion of trial Sharpes. Reconstruct them from git history and the audit scripts (`audit_sensitivity.py` and similar), and count discarded variants too. The memory note implies "many variants", so this has to be counted rather than assumed.
- **Holdout from 2020-26 is contaminated.** The overhaul and the audits have already looked at all of it. Three cleaner sources remain:
  - 2016 to mid-2020 from Alpaca's own delayed SIP history, if entitled (see the Alpaca section). It is free and unseen in time, though with the same selected names it tests the time period only, not the universe.
  - Pre-2016 data on a point-in-time universe from a paid vendor, including 2008. This is the strongest test.
  - Data from the July 2026 freeze onward.
- **Procedure ranking for this bot:**
  1. Trial ledger.
  2. CSCV/PBO on the matrix of all trials.
  3. DSR on the selected variant.
  4. Purged CPCV, with embargo at least equal to max holding period, for any refit parameters.
  5. Pre-2020 point-in-time test.
  6. Forward run.
  Walk-forward is still useful as a realism check, but it yields one path. Because the CPCV evidence is synthetic, treat "CPCV is best" as provisional.
- **Fewer parameters is the most evidence-backed design choice** (Suhonen's complexity result). Treat any further variant as adding to N.

### Gaps
- I did not read the Suhonen or Wiecki full texts here. Figures are from consistent summaries.
- **Parameter plateaus:** I found no peer-reviewed evidence quantifying their benefit. Treat them as a practitioner heuristic. A reasonable rule (mine): the Sharpe of each parameter ±20% stays within about 25% of the centre value, and neighbours count as trials rather than as independent confirmation.
- No published PBO pass/fail threshold was verified. Using PBO < 0.2 would be my own choice, not a sourced standard.
- Hudson & Thames was not consulted.

## Survivorship and selection bias: how much, and how to fix it cheaply?

### Takeaway
Fund-based estimates (about 0.4%/yr over 5 years, about 1%/yr over 15+ years) are a lower bound in spirit, because a hand-picked list of today's large caps conditions on future success, not merely on not dying. Practitioner stock-level figures run from 1 to 5+ points per year but are weakly sourced, so measure the effect on your own strategy instead of assuming it. Point-in-time membership is free; delisted prices are the part you pay for.

### Cited Findings
- Carhart, Carpenter, Lynch & Musto (RFS 2002), mutual funds, end-of-sample conditioning: bias is 0.07% for 1-year samples and 0.37%/yr for 5-year samples. For 15+ years, "1% is probably a good approximation". Bias grows with sample length and is concave. Nonsurvivors lag survivors by about 4%/yr. [Primary] — [Carhart et al.](https://pages.stern.nyu.edu/~alynch/pdfs/rfs02cclm.pdf)
- Elton, Gruber & Blake (RFS 1996) tracked all funds existing at end-1976. The abstract confirms the method but gives no number. [Abstract] — [IDEAS](https://ideas.repec.org/a/oup/rfinst/v9y1996i4p1097-1120.html). Wikipedia, footnoting the paper, gives 0.9% per annum, measured as average alpha of surviving funds minus average alpha of all funds, and larger among small funds. [Secondary] — [Wikipedia](https://en.wikipedia.org/wiki/Survivorship_bias). See Gaps.
- Brown, Goetzmann, Ibbotson & Ross (RFS 1992) established by simulation that survivorship distorts performance and persistence studies. [Abstract] — [EconPapers on the later rejoinder](https://econpapers.repec.org/RePEc:tpr:restat:v:79:y:1997:i:2:p:167-170); citation confirmed in [Carhart et al. references](https://pages.stern.nyu.edu/~alynch/pdfs/rfs02cclm.pdf)
- Stock-level, weak sources: a trend-following study showed CAGR falling from 11.7% to 6.1%-8% with delisted names (3.7-5.6 points/yr; vendor-linked case study) — [Price Action Lab](https://priceactionlab.substack.com/p/survivorship-bias-in-backtesting). Rule of thumb of 1-2%/yr, source unverified — [Susan Potter](https://www.susanpotter.net/quant/backtest-bias-taxonomy/). 100-300 bps — [pfolio](https://www.pfolio.io/academy/survivorship-bias).
- Bessembinder (JFE 2018): the top 4% of listed companies explain the entire US market's net lifetime gain, and others collectively matched T-bills. Returns are heavily positively skewed. Most stocks underperformed T-bills on a buy-and-hold basis (57.4% in one summary, conflicting figures elsewhere). [Secondary] — [ASU summary](https://news.wpcarey.asu.edu/20180917-do-stocks-outperform-treasury-bills); [paper](https://wpcarey.asu.edu/sites/default/files/2021-10/do-stocks-outperform-treasury-bills.pdf)

**Cheap point-in-time data**
- [fja05680/sp500](https://github.com/fja05680/sp500) (MIT): daily membership since 1996. Baseline from Clenow's *Trading Evolved*, later changes hand-compiled from Wikipedia's "Selected Changes". Some early names are suspected missing, so the README suggests starting 2001. Symbols are not linked across renames. Yahoo lacks delisted names, so the README points to Norgate or eoddata for prices. Recency needs checking in commit history. [Primary]
- Also [hanshof/sp500_constituents](https://github.com/hanshof/sp500_constituents), [index-constitution](https://pypi.org/project/index-constitution/) (MIT; point-in-time lookup and audit trail), and [Robot Wealth's Wikipedia back-construction](https://robotwealth.com/how-to-get-historical-spx-constituents-data-for-free/). [Abstract]
- Paid: [EODHD](https://eodhd.com/financial-apis-blog/sp-500-historical-constituents-data) sells constituents from January 2000 (price not seen). [Abstract]
- Norgate US Stocks: only Platinum ($346.50 for 6 months, $630 for 12; back to 1990) and Diamond ($433.13 / $787.50; back to 1950) include delisted securities and historical index constituents. Silver and Gold do not. A free trial page is linked and a Python package exists. The page is undated, so confirm before buying. [Primary] — [Norgate packages](https://norgatedata.com/stockmarketpackages.php); [usage example](https://concretumgroup.com/historical-constituents-of-an-equity-index-in-python-norgate-data/)

### Inferences
- **A 63-name list chosen today is look-ahead selection, not just survivorship.** It holds companies that became or stayed large. This is likely worse than the fund figures suggest, and in a skewed return distribution (Bessembinder) it can select exactly the outliers that produce the returns.
- **Both sleeves are exposed differently:**
  - Mean reversion: dips in stocks known to have survived and grown were, by construction, more likely to recover. Dip-buying should be among the most inflated strategy types.
  - Momentum: it concentrates in the eventual winners that the list was picked for.
- **Decisive cheap test** (needs no new data): compare the strategy to equal-weight buy-and-hold of the same 63 names with the same rebalancing, plus a random-entry Monte Carlo with the same trade count and holding periods. If the bot does not beat those, the 14% CAGR is universe beta, not signal.
- **Full fix:** use membership as of each signal date, include names after they leave the index, and take delisting returns where available. Rerun the unchanged strategy once and report the delta. Do not retune on it.
- **Index-membership caveat:** S&P 500 point-in-time removes look-ahead selection but not membership-change timing effects or data errors, and the free lists are hand-maintained.

### Gaps
- **Elton, Gruber & Blake's 0.9%/yr is supported only by secondary sources.** The full text is paywalled and I did not read its tables. Wikipedia gives 0.9%, while one paper attributes 1.4%/yr to it ([arXiv](https://arxiv.org/pdf/2603.19380)). A separate excerpt gives 1.4%/yr for ten-year survival conditioning, apparently another study, which may be the source of the mix-up. Cite 0.9% as "as reported by secondary sources".
- No rigorous published estimate found for inflation from a hand-picked current large-cap stock list. Mutual-fund numbers are analogies.
- Sharadar's current price was not checked. Whether Alpaca serves history for delisted symbols was not verified.

## Costs at the open: open auction, first minute, or close? Overnight drift?

### Takeaway
The current slot, a market order just after 9:30, is the least liquid point of the day. The bot also pays a timing risk: it signals on the prior close and enters only after the overnight move, which is where academic work locates momentum profits. For large caps at small size the real question is not impact. It is spread and volatility at the open, and the overnight/intraday return split. Measure the split on your own trades first.

### Cited Findings
- SEC staff: "the opening 15 minutes of regular trading hours typically are the least liquid portion of the trading day, with wider spreads, less quoted depth, and higher volatility". LULD percentage bands are doubled until 9:45, so market-order protection is looser then. This is 2015 control-period data. [Primary] — [SEC research note](https://www.sec.gov/marketstructure/research/equity_market_volatility.pdf)
- Berkman, Koch, Tuttle & Zhang (JFQA 2012), 3,000 largest US stocks 1996-2008: positive overnight returns reverse intraday, driven by a high opening price. The effect is concentrated in stocks with recent retail attention and hard-to-value names. Extra implicit cost for retail buyers of high-attention stocks near the open "frequently exceed the effective half spread". [Abstract] — [Cambridge](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/paying-attention-overnight-returns-and-the-hidden-cost-of-buying-at-the-open/F9AAD159B512C651F09D5D52011D88E0). A blog summary says the pattern weakened after decimalization and post-2005 algos. [Secondary] — [CXO Advisory](https://www.cxoadvisory.com/calendar-effects/the-lure-of-trading-at-the-open/)
- Lou, Polk & Skouras (JFE 2019): across 14 strategies, profits are either entirely overnight (momentum and reversal variants) or entirely intraday, usually with opposite signs across the two components. Institutions tend to trade intraday and against momentum. The 2018 draft reported overnight-momentum alpha of 3.47%/month and intraday -3.02%/month, so use the published text before quoting those. [Abstract] — [LSE](https://researchonline.lse.ac.uk/id/eprint/87481); [draft](https://personal.lse.ac.uk/polk/research/TugOfWar.pdf)
- Auction liquidity: NYSE close is nearly 10% of daily volume in NYSE-listed S&P 500 names — [NYSE](https://nyse.com/data-insights/update-on-nyse-closing-auction-depth-of-book). NYSE opening auction is about 1-1.2% of NYSE-listed Russell 1000 volume — [NYSE](https://www.nyse.com/data-insights/buyers-and-sellers-meeting-earlier-in-the-nyse-opening-auction). Older all-listing figures: close 5.5%, open 1.25% — [Greenwich](https://www.greenwich.com/node/60291). [Abstract; different universes and dates]
- Institutional implementation shortfall benchmark: mean about 12-13 bps on $1.7 trillion of live trades in 21 markets over 19 years (versions differ: 11.89 vs 13). This reflects large institutional sizes, not a small bot. [Abstract] — [Frazzini, Israel & Moskowitz](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3229719)

### Inferences
- **Why overnight drift matters for next-open execution:** signal at close T, entry at open T+1. Any continuation overnight is missed, and the entry may be at a price raised by opening pressure. If the backtest fills at the bar's open with no slippage, it may also be using an open price it could not get (see the IEX section below). The bot's momentum sleeve is the one most exposed under Lou et al. The mean-reversion sleeve may behave differently, so split results by sleeve.
- **Diagnostic to run first:** for every historical trade, decompose return into close-to-open before entry (missed), open-to-close on the entry day, and subsequent close-to-close. Then rerun the unchanged rules with entry at same-day ~15:50 price, next open, open+30 minutes, and next close. If results swing widely, the "edge" is an execution-timing artifact. These count as trials too.
- **Entry options:**

| Option | Alpaca feasibility (see next section) | Pros | Cons |
|---|---|---|---|
| Market order 9:30:xx (current) | Yes, bracket OK | Simple | Widest spreads, highest vol, unknown slippage |
| DAY market bracket before primary cutoff (9:28 for Nasdaq) | Docs imply auction protection; bracket combination unconfirmed | Auction price, keeps bracket | Must test live; paper cannot simulate |
| OPG (MOO) then attach OCO after fill | Yes, two steps | Single clearing price; matches an official-open benchmark | No protective leg until fill; small auction share; rare no-fill or partial |
| Marketable limit at 9:45-10:00 | Yes, bracket OK | Tighter spreads (inferred from SEC note); limit gives a collar | Backtest must change; may miss fills; overnight move still missed |
| CLS or marketable limit near close | CLS cutoff 3:50 ET; bracket not allowed with CLS | Deep auction; can capture overnight | Signal must use ~15:45 data, so the backtest must be rebuilt to avoid look-ahead |
| TWAP/VWAP slicing | DIY | Reduces timing noise | At small size impact is negligible, so little benefit and more complexity. No evidence found specific to small accounts |

- **Cost sensitivity** [My arithmetic]: annual drag is about one-way bps × 2 × round trips of capital per year. At 10 bps one-way: 2% at 10x turnover, 4% at 20x, 8% at 40x. Compute the bot's actual turnover and stress at 5/10/15/25 bps.
- **Close execution is attractive on theory but is a new strategy**, so it requires its own validation rather than being treated as a cost fix.

### Gaps
- **No recent, peer-reviewed US large-cap number found for first-minute spread vs. the opening auction vs. midday,** after two dedicated searches. Older NYSE-era academic excerpts show a higher spread at the open, with magnitude varying from "large" to "slightly higher in the first 10 minutes" ([Signal-NYSE paper](http://www.la.utexas.edu/hinich/files/Economics/Signal-NYSE.pdf), search excerpt only). An education site claims spreads are 2-5x wider in the first and last 15 minutes, with no verifiable source ([Equicurious](https://equicurious.com/learn/investing-basics/market-mechanics/bid-ask-spreads-and-liquidity-in-us-equities)), so do not use that number. A direct, cheap replacement is the bot's own record: log NBBO at submission, and compute from SIP minute bars or quotes.
- No direct comparison of MOO vs. market-at-open vs. VWAP implementation shortfall for retail-sized orders was found. Frazzini et al. may contain some breakdown; I did not check the full text.
- Whether Berkman's and Lou's effects persist in 2020-26 large caps is unverified. Measure on your data.

## Alpaca specifics: routing, paper fills, IEX vs SIP, OPG/CLS, brackets, stops, client order IDs, keys, multiple accounts

### Takeaway
Paper fills are a NBBO-touch simulation with no auctions, no impact, no latency slippage, no price improvement and no dividends. They validate software, not execution quality, and the direction of bias differs by component. IEX data should not drive signals when SIP history is available for free with a 15-minute delay, though this needs confirming for a Paper Only account. Stops do not protect against overnight gaps. Brackets cannot use OPG or CLS.

### Cited Findings
**Live routing**
- Alpaca's Q2 2026 Rule 606 report, June 2026, S&P 500 stocks: 100% non-directed; market orders were 56.08% of orders. Market orders went to Citadel 42.2%, Virtu 24.6%, GTS 17.5%, Jane Street 15.7%. Net payment to Alpaca for market orders was about 132-167 cents per hundred shares (values taken from PDF text extraction). "Alpaca Securities receives revenue from third-party liquidity providers based on the order flow execution". [Primary] — [606 report](https://files.alpaca.markets/disclosures/library/SEC+606a1+-+2026Q2.pdf)
- Opening handling: "Market and limit order orders are protected on the primary exchange opening print", subject to each exchange's cutoff. Orders may route to market makers who send them to the auction. For Nasdaq names, market orders received before 9:28 fill at the Nasdaq Official Opening Price, and orders from 9:28:01 to 9:29:59 do not. [Primary] — [Orders at Alpaca](https://docs.alpaca.markets/docs/orders-at-alpaca)

**Paper fills (verified against docs; your description was substantially right, with additions)**
- "all orders submitted in paper trading will be matched against the best available current market price (NBBO)". Order quantity "is not checked against the NBBO quantities". Partial fills occur at random "10% of the time". [Primary] — [Paper Trading](https://docs.alpaca.markets/docs/paper-trading)
- Paper does not account for: market impact, information leakage, "Price slippage due to latency", queue position, "Price improvement received", regulatory fees, dividends. Borrow fees are also absent. "performance may differ". [Primary] — [same](https://docs.alpaca.markets/docs/paper-trading)
- MOO/MOC in paper: "paper trading doesn't simulate MOO and MOC order prices"; orders fill at the current bid/ask. Better simulation was "on our roadmap" as of 2021, and the current docs do not mention auctions. A 2024 staff reply repeats that auction-price fills are "only true for live account order execution". [Forum, staff] — [2021 thread](https://forum.alpaca.markets/t/accurate-opg-and-cls-prices-for-paper-trading/3762); [2024 thread](https://forum.alpaca.markets/t/opg-orders-not-filled-at-open-price-live-trading/14672)
- Paper OPG detail, staff 2024: paper OPG orders are "simulated exactly like market orders submitted at open", "except they are cancelled 30 seconds after the open", "they will get random partial fills like other orders", and they "do not fill at the open or close price as one would see in actual live trading". [Forum, staff] — [thread](https://forum.alpaca.markets/t/recently-seeing-partial-fills-on-market-opg-order-s-p500-stocks/13906)
- Conflict on timing: a support post says real-time NBBO with no delay or batching, while a user reports paper fill delays of 50-260 seconds. Another thread reports a fill 10%+ above market, and I read only its title. Staff also say paper ignores halts and corporate-action adjustment of open orders. [Forum] — [delay thread](https://forum.alpaca.markets/t/paper-trading-fill-delays-of-50-260-seconds-limit-orders-filled-minutes-after-price-crossed/18223); [10% thread](https://forum.alpaca.markets/t/paper-trade-buy-filling-10-higher-than-the-current-stock-price/17910)

**IEX vs SIP**
- Free plan live data is IEX only; SIP requires Algo Trader Plus. Historical SIP without a subscription works if `end` is at least 15 minutes old. AAPL on 2023-09-29: about 12,630 IEX trades vs about 535,000 SIP trades, about 2.4% [My arithmetic]. Bars are aggregated from trades, and no-trade bars are not emitted. [Primary] — [Market Data FAQ](https://docs.alpaca.markets/docs/market-data-faq)
- Plans: Basic has IEX-only real-time data, historical data since 2016 limited to the "Latest 15 minutes" restriction, and 200 historical calls/min. Algo Trader Plus has all exchanges, no historical restriction, and 10,000 calls/min. The page doesn't say which account types can use SIP. [Primary] — [About Market Data API](https://docs.alpaca.markets/docs/about-market-data-api)
- Paper Only accounts: "you are only entitled to receive and make use of IEX market data". [Primary] — [Paper Trading](https://docs.alpaca.markets/docs/paper-trading). This sits in tension with the FAQ's delayed-SIP statement, so check it with a `feed=sip` request. The entitlement wording may also bind contractually even if the API responds.
- IEX share is higher than the 2-3% premise, and depends on the denominator. It reports 6% of exchange volume excluding off-exchange, and record months of 3.4% (Nov) and 3.6% (Dec 2025). [Primary, interview] — [Markets Media](https://www.marketsmedia.com/outlook-2026-bryan-harkins-iex-group/). A search excerpt gives about 4% overall and nearly 8% exchange-only for Q2 2026, and Cboe noted an IEX decline in June 2026 — [Cboe](https://www.cboe.com/insights/posts/market-metrics-that-matter-u-s-cash-equities-june-volume-briefing). I could not pin the Q2 2026 figure to a primary page, so treat it as unverified.
- "Open" is not unique: staff say OPG fills at the primary-exchange auction, while data vendors' open is typically the first valid trade. Examples from one thread: UBER $66.56 auction vs $66.78 quoted open (about 0.33%), ORCL $138.52 vs $138.35 (about 0.12%) [percentages are my arithmetic]. [Forum, staff] — [thread](https://forum.alpaca.markets/t/opg-orders-not-filled-at-open-price-live-trading/14672)

**TIF**
- Equity TIFs: day, gtc, opg, cls, ioc, fok. [Primary] — [POST /v2/orders](https://docs.alpaca.markets/reference/postorder)
- OPG submitted after 9:28 and before 19:00 ET is rejected; after 19:00 it queues for the next open. CLS submitted after 15:50 and before 19:00 is rejected. Unfilled OPG/CLS orders cancel. [Primary] — [Orders at Alpaca](https://docs.alpaca.markets/docs/orders-at-alpaca)
- Live OPG: "there can be a chance that an OPG order won't fill or will get a `partial_fill` but that is rare" (May 2024). [Forum, staff] — [thread](https://forum.alpaca.markets/t/recently-seeing-partial-fills-on-market-opg-order-s-p500-stocks/13906)

**Brackets (all [Primary] — [Orders at Alpaca](https://docs.alpaca.markets/docs/orders-at-alpaca))**
- Entry is market or limit; TIF "must be day or gtc", so OPG and CLS are excluded. Extended hours are not supported.
- "The second and third orders won't be active until the first order is completely filled."
- Canceling any leg cancels the remaining open orders in the group. If the take-profit partially fills, the stop adjusts to the remaining quantity. Only one exit should execute, but in fast markets both may fill before cancellation.
- Stop must be at least $0.01 beyond the "base price" (for market-entry brackets, the current market price per this page's rule).
- Legs are DNR/DNC, so prices are not adjusted for dividends or corporate actions.
- OTO replacement is unsupported per the page; bracket replacement of `limit_price`/`stop_price` is stated as supported. OCO is exit-only. GTC orders auto-cancel after 90 days (job runs on `expires_at` at 4:15 pm ET).

**Stops**
- Stops become market orders on trigger and can fill far from the stop price. Stop-limits can remain unfilled in a gap: "will remain active as a limit order until it is executable or cancelled". "Stop orders and trailing stops are elected on the consolidated print." "Sell stop orders are not converted into stop limit orders." Stop orders are not extended-hours eligible, since only limit orders are, and trailing stops don't trigger outside regular hours. [Primary] — [same](https://docs.alpaca.markets/docs/orders-at-alpaca)

**Client order IDs and timeouts**
- `client_order_id`: "A unique identifier for the order. Automatically generated if not sent. (<= 128 characters)". The page does not describe duplicate handling. [Primary] — [POST /v2/orders](https://docs.alpaca.markets/reference/postorder)
- Duplicate handling: Alpaca's error guide says HTTP 422 "client_order_id must be unique" (code 40010001) likely means "a duplicate `client_order_id` was used for another active order". [Primary] — [Alpaca error guide](https://alpaca.markets/learn/how-to-fix-common-trading-api-errors-at-alpaca)
- Developer reports go further, and I saw these as search excerpts only:
  - The real code observed was 42210000, so match on message text rather than code.
  - A canceled order still held its ID, which would mean uniqueness is broader than "active".
  - alpaca-py re-POSTed on a 504, and the resulting duplicate 422 proved the first order had landed, so it must not be treated as a rejection. Resolve it by lookup.
  [Unverified, third-party] — [learn-ai PR 3689](https://github.com/tim1016/learn-ai/pull/3689); [PR 3693](https://github.com/tim1016/learn-ai/pull/3693); [issue 2304](https://github.com/tim1016/learn-ai/issues/2304); [issue 2367](https://github.com/tim1016/learn-ai/issues/2367)
- Official examples fetch orders by client ID, which contradicts a third-party library saying no such endpoint exists. Trust the official examples. "Unique `client_order_ids` for different strategies is a good way of running parallel algos across the same account." After a timeout: "You should not attempt to resend the order or mark the timed-out order as canceled"; contact support to verify routing. [Primary] — [Working with /orders](https://docs.alpaca.markets/docs/working-with-orders); conflict: [py-alpaca-api](https://py-alpaca-api.readthedocs.io/en/latest/api/py_alpaca_api/trading/orders/index.html)

**Keys and multiple paper accounts**
- Docs: dashboards let you create and delete paper accounts (account menu, "Open New Paper Account"). Each paper account has its own key, separate from live: "Don't forget to generate new API keys for any newly created account." [Primary] — [Paper Trading](https://docs.alpaca.markets/docs/paper-trading)
- Secret shown once on regeneration: [Forum](https://forum.alpaca.markets/t/how-to-get-the-apca-api-key-id-and-then-apca-api-secret-key/4055). Regeneration invalidates the old pair atomically: **third-party runbook only** — [Raxx](https://raxx-internal-docs.pages.dev/ops/runbooks/rotation/alpaca-paper-keys.html). Staff said in March 2024 that on a reset "an entirely new account is created", "The old account isn't really deleted", and "you can still access the orders etc from an old account by using the old API keys" — [Forum](https://forum.alpaca.markets/t/http-status-forbidden-from-paper-api-server/13878). Current docs describe creating and deleting accounts rather than resetting. An unresolved report describes new keys connecting to a deleted account — [Forum](https://forum.alpaca.markets/t/api-attempts-to-connect-me-to-deleted-paper-account-with-keys-from-a-new-paper-account/18448).

### Inferences
- **Does paper overstate or understate? Component by component:**

| Component | Effect of paper vs live | Size for a small large-cap bot |
|---|---|---|
| No market impact / no NBBO size check | Overstates | Probably small |
| No latency slippage at the open | Overstates | Possibly material in the first minute (unmeasured) |
| No price improvement (fills at the touch) | **Understates**, since live wholesaler routing may improve | Unmeasured; may partly offset the wide open-touch cost |
| No auctions (OPG fills at quote, not auction) | Either way | Up to tens of bps per thread examples |
| Ignores halts | Overstates | Rare |
| No dividends | **Understates** return | About yield × time invested |
| No regulatory fees | Overstates | Tiny on buys and small on sells |
| Random partials, delayed fills | Noise; may create behaviours live would not show | Good robustness test |

  **Net:** the sign is genuinely ambiguous. Since this account is paper, recorded losses cannot be attributed to real market slippage or impact. They reflect signals, the touch cost at the open, simulation behaviour and operational or rogue-process errors. Conversely, a paper profit does not show that execution is viable. Only micro-live trading can measure real slippage.
- **Free 2016-2020 test window:** if delayed SIP is usable, Basic-plan history since 2016 extends past the ~2020-07 cap the project has seen on the IEX feed. That could yield about four more unseen years at no cost, though not free of universe selection. Verify coverage first.
- **Signal data:** generate daily signals from SIP bars pulled after the 15-minute delay, not from IEX, provided the entitlement test passes. IEX-only bars can have different open, high, low and close than consolidated data. Broker stops elect on the consolidated print, so a backtest using IEX highs and lows likely **understates stop-outs** and mis-times exits, because extremes may occur off IEX. Also retire volume-based filters on IEX volume, and keep the bar source identical between backtest and live.
- **Backtest open vs. attainable fill:** benchmark fills against the primary auction price (SIP/official open), not IEX's first print.
- **Stops and gaps:** a stop placed for overnight holding acts only in regular hours, so a gap fills at or after the open at the post-gap market. Size positions on gap risk, not on stop distance.
- **Bracket pitfalls to test in paper, using its 10% random partials:**
  - Unprotected partial position: legs inactive until complete fill.
  - Entry that partially fills and then is canceled or expires (undocumented).
  - DAY bracket legs at the close: legs presumably die with the DAY TIF, leaving an overnight position unprotected. This is my inference from TIF rules, so verify it. Overnight holds need GTC, or the exit logic must re-arm.
  - Rejection when the open gaps through the planned stop relative to the base price. Compute stop and take-profit from the arrival quote, not the prior close.
  - Both exits filling, producing an unintended short. Reconcile immediately.
  - Corporate-action drift because of DNR/DNC, and the 90-day GTC expiry.
- **Moving to the auction while keeping the bracket:** a DAY market bracket submitted before the cutoff (or after 19:00, queued) may receive the auction print and keep the legs, per the docs' opening-protection language. No staff confirmation was found, so test it with small live size, since paper cannot show it.
- **Isolation:** a client ID prefix organizes orders but does not isolate them, because positions and buying power are shared across an account. Use one paper account per strategy or experiment, with a separate key in a separate secret. On startup, assert `GET /v2/account` returns the expected account number.
- **Rogue process:** the memory note's "UUID market brackets" fit auto-generated IDs (docs: generated if not sent), so a process not setting IDs is the likely source, though this is not proof of identity. A new paper account plus new keys is the cleanest isolation, since old keys should not reach it. Then verify by calling the old key against both accounts and expecting 401. Do not rely on regeneration alone until this has been verified, since Alpaca's official docs don't state the invalidation behaviour.

### Gaps
- Scope of `client_order_id` uniqueness is unresolved: Alpaca's guide says "active" orders, while third-party reports include canceled orders. No doc gives a retention period or a lifetime guarantee. Run a paper test of reuse after fill and after cancel, and use IDs that are never reused. Paper behaviour may not prove live behaviour.
- Official statement of key regeneration semantics, and any cap on the number of paper accounts: not found after two searches. Any stated limit (such as "three accounts") is unverified.
- NYSE/Arca/Cboe opening cutoffs: only the Nasdaq example was confirmed. Whether the 9:28 rule extends to all listings is unverified.
- Whether free historical SIP is accessible from a Paper-Only key: conflicting doc language (history depth is since 2016 per the plans table). Test with `feed=sip`, and read the data agreement if signals will depend on it.
- Market-order collars: docs don't mention them. Fractional/bracket interaction was not checked.

## Operational failures: multi-process conflicts, reconciliation, kill switches, pre-trade checks

### Takeaway
Knight lost $460M in 45 minutes because of a stale deployment, ignored alerts and no automated capital stop. A small bot needs the same control classes, scaled down: one writer per account, the broker as source of truth, deterministic order IDs, hard pre-trade limits, and an automatic halt on any unrecognized activity.

### Cited Findings
- **Knight (Aug 1, 2012):** a technician did not copy new code to one of eight servers. No second technician reviewed the deployment, and no written procedure required it. A flag repurposed from old "Power Peg" code activated that dead code on the eighth server. 212 parent orders produced millions of child orders and 4 million executions in 154 stocks, more than 397 million shares in about 45 minutes. Net long about $3.5B, net short about $3.15B, loss about $460M. 97 automated "Power Peg disabled" emails before the open were not designed as alerts and generally were not reviewed. [Primary] — [SEC Order 34-70694](https://www.sec.gov/litigation/admin/2013/34-70694.pdf)
- **Missing controls in Knight:** position limits ignored open orders; no firm-wide capital thresholds linked to automatic order blocks; the monitoring tool relied entirely on humans with no alerts; no protocol for accessing unused production code. Knight also had no supervisory incident-response procedures. It uninstalled the new code from the seven correct servers, which "worsened the problem" by exposing them to the same Power Peg path, while the system kept sending orders. [Primary] — [same](https://www.sec.gov/litigation/admin/2013/34-70694.pdf). Penalty $12M. [Primary] — [SEC release](https://www.sec.gov/news/press-release/2013-222)
- **Rule 15c3-5** requires automated controls: reject orders exceeding pre-set credit/capital limits; reject erroneous orders by price or size, per-order or over short periods; catch duplicative orders; enforce regulatory prerequisites and restricted lists; restrict access to pre-approved persons and accounts; deliver post-trade reports promptly; keep controls under direct and exclusive control; annual review with CEO certification. It binds broker-dealers, not retail users. [Primary] — [17 CFR 240.15c3-5](https://www.law.cornell.edu/cfr/text/17/240.15c3-5)
- Alpaca: open buy orders reduce buying power until executed or canceled. [Primary] — [Orders at Alpaca](https://docs.alpaca.markets/docs/orders-at-alpaca). Websocket order updates are available. After a timeout, do not resend. [Primary] — [Working with /orders](https://docs.alpaca.markets/docs/working-with-orders)

### Inferences (my adaptation, not sourced standards)
- **Single writer.** One account, one trading process, one key. Enforce with an OS or DB lease plus a heartbeat that includes host and release hash. On startup, list open orders and positions, and refuse to trade if anything is unexplained. The rogue legacy process and the local-plus-EC2 setup are precisely the Knight "eighth server" pattern.
- **Broker as truth.** Local state is a cache. Reconcile positions, open orders and activities before each cycle and after each order event. Any mismatch stops new entries.
- **Provenance check.** All orders use a `tb2-<strategy>-<date>-<symbol>-<side>-<seq>` deterministic ID. A fill, order or position lacking an owned prefix raises a critical alert and halts entries. This is the direct analogue of Knight's unread emails: make the alert actionable.
- **Idempotency.** Generate the ID before sending. On timeout, look up by client ID, and never blind-resend. Confirm duplicate rejection through a paper test.
- **Pre-trade gate outside strategy code** (hard failure, not a warning): notional per order; shares per order; position % of equity; gross and net exposure, including open orders (Knight's specific failure); orders per minute and per day; price sanity against a fresh quote; max spread; stale data age; trading-day and time window; symbol whitelist; expected account ID; earnings blackout.
- **Kill switch.** One command or file flag cancels all orders and optionally closes positions. Auto-trigger on: order rate breach, reject storm, unrecognized activity, reconciliation mismatch, stale heartbeat, or an intraday loss limit. Rotating keys is the last-resort control. Practice the procedure, and do not improvise during an incident (Knight's remediation made things worse).
- **Deployment discipline.** Immutable release IDs, a post-deploy verification on every host, delete dead code rather than leaving it callable, never repurpose flags, require a checklist (second reviewer equivalent), and log the release ID on each order.

### Gaps
- No peer-reviewed or regulatory source specifically on retail-bot process conflicts was found. The items above are engineering judgement anchored to Knight and 15c3-5.

## Earnings risk: gap size, and avoid or hold?

### Takeaway
Recent S&P 500 earnings moves are large: mean about 4.6% and median about 3.3%, close-to-close, 2020-26, with about a third of reports at 5% or more and about 10% at 10% or more. These come from non-peer-reviewed studies on today's members. The academic earnings premium is real on average but is a cross-sectional long/short result, partly compensation for risk and costly to harvest. A practitioner estimate of about 36 bps per report (an upper bound) is small next to those moves, and it was significantly negative in 2025. Stops give no gap protection. Default to a pre-announcement entry blackout, and treat holding as an explicit, tested choice.

### Cited Findings
**Size of moves (non-peer-reviewed; both universes are today's S&P 500 members, so survivorship applies)**
- Equibles Research, 12,353 releases from April 2020 to Oct 23, 2026, close-to-close on the reaction day:
  - Mean 4.6%, median 3.3%. Moves of 5% or more: 33.4%; 10% or more: 9.6%; 20% or more: 1.3%. About 3.0x a normal day.
  - 48.9% of reports were followed by a fall. Average gain 4.7%, average fall 4.4%.
  - Rising through time: mean 3.4% in 2021, 5.3% in 2026 to date; share at 10% or more rose from 4.4% to 13.3%.
  - Sector means since 2020: Technology 6.3%, Communication Services 6.3%, Utilities 2.2%.
  - After-close releases: mean 5.1%; before-open: 4.1%.
  - Next-day continuation after moves of 5% or more: 51.4%, averaging 0.06%, so essentially none.
  - No market-cap breakdown. Example eight-report means: Microsoft 7.0%, Alphabet 4.1%, Visa and Mastercard 2.3%. [Primary, single unnamed-author study] — [Equibles](https://equibles.com/research/how-much-do-stocks-move-after-earnings-evidence-from-12-353-s-p-500-reports)
- Options-implied average move of 5.4% for S&P 500 stocks in the current quarter, credited to Goldman Sachs, posted Oct 15, 2026. [Secondary] — [ISABELNET](https://www.isabelnet.com/sp-500-stocks-average-earnings-day-moves/)
- Conflict: a separate study on 36,369 reports (Sept 2006-Aug 2026) gives 2.90% vs 1.38% on ordinary days, with a two-session window. The author doesn't clearly say whether these are absolute values, and the long window and method differ from Equibles'. — [What Works in Trading](https://whatworksintrading.substack.com/p/every-earnings-reaction-in-the-current)

**Premium**
- The same study: mean +36.22 bps per report above SPY (t = 11.18), about 1.4%/yr per name before costs. The author treats this as an upper bound because of survivorship. It was positive in 18 of the first 19 full years, -34.72 bps (t = -2.15) in 2025, and +21.31 bps (t = 1.03) in 2026 to date. Reported up-moves are larger than down-moves. [Primary, blog] — [same](https://whatworksintrading.substack.com/p/every-earnings-reaction-in-the-current)
- Frazzini & Lamont: "stock prices rise around scheduled earnings announcement dates". The premium is related to volume surges and to small-investor attention buying. Monthly strategies earn 7-18%/yr by a search excerpt of the working paper; the abstract page I read does not state a magnitude. [Abstract] — [NBER w13090](https://www.nber.org/papers/w13090); [PDF](https://www.nber.org/system/files/working_papers/w13090/w13090.pdf)
- Barber, De George, Lehavy & Trueman (JFE 2013), global: gross raw long/short about 0.67%/month, about 0.95%/month controlling for size, book-to-market and momentum (2011 draft summary). Significantly positive in nine of 20 countries individually. About 100%/month turnover may consume most of the return. [Secondary] — [Alpha Architect](https://alphaarchitect.com/introducing-the-global-earnings-announcement-premium/); [draft](https://faculty.wharton.upenn.edu/wp-content/uploads/2012/04/Draft20111215p_edited.pdf)
- Savor & Wilson (JF 2016): firms scheduled to report earn an annualized abnormal return of 9.9%, and the authors argue it reflects priced earnings-announcement risk. [Abstract] — [record](https://www.econbiz.de/Record/earnings-announcements-and-systematic-risk-wilson-mungo/10011426694)
- Dubinsky, Johannes, Kaeck & Seeger (RFS 2019): anticipated price uncertainty at earnings is "quantitatively large", varies through time, and predicts future volatility. Implied volatility falls discontinuously after the announcement. Magnitudes were not visible to me. [Abstract] — [IDEAS](https://ideas.repec.org/a/oup/rfinst/v32y2019i2p646-687..html)
- Implied moves have tended to exceed realized moves in practitioner samples, with containment in the range of 70-75%. [Secondary, weak] — [optionsmovement](https://optionsmovement.com/blog/earnings-implied-move-vs-actual); [Barchart definition](https://www.barchart.com/stocks/quotes/$SPX/expected-move)
- Stop behaviour: see Alpaca section. Regular-hours-only stops become market orders at the gapped price, and stop-limits may not fill at all. [Primary] — [Orders at Alpaca](https://docs.alpaca.markets/docs/orders-at-alpaca)

### Inferences
- A positive mean with large dispersion is compatible with a bad outcome for a concentrated book. With few positions, an earnings gap is the largest single-trade risk, and it sits outside the bracket's stop distance. Backtests that assume stop fills at the stop price understate this. Fill stops at min(stop, open) on gap days.
- **Scale** [My arithmetic]: a 36 bps upper-bound premium is about 8% of a 4.6% mean absolute move. About a third of reports move at least 5%, so with a 5% stop, a gap can land beyond the stop on a meaningful share of held reports. With 10% of equity in a name, a 10% gap costs 1% of equity, and 2024-26 data shows about one report in eight moving that much.
- **No short-term drift to wait for:** the Equibles 51.4% continuation result gives no support for assuming a dip after earnings keeps going or reverses at a one-day horizon. It says nothing about multi-week drift.
- **Sector-aware sizing:** Technology names move about three times as much as Utilities, so a uniform blackout or stop misprices risk across the 63 names.
- **Test design:** compute for the bot's trades, by sleeve: entry-to-exit return for trades held through earnings vs not; gap distribution on announcement days vs normal days; contribution to worst decile. Use the same rule across both sleeves and count it as a trial. Mean reversion after an earnings drop may be a different phenomenon from a technical dip, because of post-earnings drift, so test it separately.
- **Default rule:** no new entries N sessions before an announcement (window to be set by test). Keep existing winners only if tested and if position size is set by gap loss. Earnings date accuracy needs its own verification. A wrong calendar silently disables the control, so log missing dates as failures.

### Gaps
- **No peer-reviewed or market-cap-specific earnings move figure was found.** The figures above are single-source, non-peer-reviewed, and use today's members. Also no large-cap figure for the share of annual variance on earnings days. Gap-at-open vs close-to-close is not separated either, and that is the number that matters for stops. The bot's SQLite history plus earnings dates can compute it for the 63 names (subject to the selection bias above).
- Direct evidence of "avoid vs hold" for stop-managed long-only swing strategies was not found.
- I could not confirm whether the premium is stronger or weaker specifically in large caps.

## Paper-to-live readiness: criteria, sample size, shadow accounts, implementation shortfall

### Takeaway
A few months of forward results cannot statistically validate a Sharpe ratio, so do not gate on returns. Gate on operational cleanliness, tracking against the backtest engine, and measured slippage, which converge far faster. Then scale in through micro-live, because paper cannot measure real execution.

### Cited Findings
- Minimum Track Record Length (Bailey & Lopez de Prado, Journal of Risk) gives the observations needed for a Sharpe to exceed a threshold at given confidence, growing with negative skew and fat tails. [Abstract] — [Journal of Risk](https://www.risk.net/journal-risk/2223785/sharpe-ratio-efficient-frontier); [Portfolio Optimizer](https://portfoliooptimizer.io/blog/the-probabilistic-sharpe-ratio-bias-adjustment-confidence-intervals-hypothesis-testing-and-minimum-track-record-length/)
- Lo (2002) gives the IID-normal confidence band and warns about serial correlation. [Secondary] — [tradingstrategy.ai](https://tradingstrategy.ai/glossary/probabilistic-sharpe-ratio)
- Volatility and drawdown predict out-of-sample far better than Sharpe does (R² 0.67 and 0.34). [Secondary] — [CXO Advisory](https://www.cxoadvisory.com/big-ideas/in-sample-vs-out-of-sample-performance-of-888-trading-strategies)
- Perold (JPM 1988) defines implementation shortfall as the gap between a paper portfolio filled instantly at decision prices and the real one, including opportunity cost of delay and missed trades. Standard decomposition: explicit + delay + market impact/realized + opportunity. [Secondary; Perold's original not read; labels vary by source] — [Quantitative Brokers](https://www.quantitativebrokers.com/blog/a-brief-history-of-implementation-shortfall); [O'Connell](https://ryanoconnellfinance.com/implementation-shortfall/); [AcadiFi](https://acadifi.com/community/implementation-shortfall-decomposition-delay-trading-opportunity-cost)

### Inferences
- **Sample size for returns** [My arithmetic; normal, daily, 95% one-sided, MinTRL form]:

| True annual Sharpe | Years to reject SR ≤ 0 | Years to reject SR ≤ 0.3 |
|---|---|---|
| 0.30 | about 30 | n/a |
| 0.50 | about 11 | about 68 |
| 0.75 | about 5 | about 13 |
| 1.00 | about 2.7 | about 5.5 |
| 1.13 | about 2.1 | about 3.9 |

  Fat tails make these longer. SE of annualized Sharpe is about 2.0 at 3 months and about 1.0 at 1 year. Forward Sharpe in months is nearly uninformative.
- **Sample size for per-trade edge** [My arithmetic; t = 2]: a per-trade mean/SD of 0.1 needs about 400 trades, 0.2 needs about 100. Paired slippage is faster: detecting a 5 bps mean with 30 bps per-trade SD needs about 280 fills (80% power), and with 50 bps SD about 780.
- **Readiness gates (my proposal; no published standard found):**
  1. Frozen code and parameters; trial ledger, DSR/PBO, and PIT rerun finished and reported. The strategy beats same-universe buy-and-hold and random-entry.
  2. At least 60 consecutive sessions with zero unexplained orders or positions, zero duplicate orders, zero breaker false-negative incidents, and all reconciliations clean. Key rotation done; kill switch drilled.
  3. Backtest-replay parity: running the backtest engine over the forward period reproduces at least 95% of signals and entries by symbol and date, with unmatched trades explained.
  4. At least 100 entries and exits logged with arrival NBBO and fill details.
  5. Realized volatility and drawdown within backtest-implied ranges. Any return gate is only a "no obvious failure" check: for example forward active Sharpe not below about -1 (roughly 2 SE at 3-6 months is too wide for anything stricter).
  6. Then micro-live (1-10 shares or minimum notional) for at least 100-300 fills, then scale in steps only if shortfall stays below the level assumed in the stress case. Live capital steps require a pre-written stop rule.
- **Shadow/A-B design:**
  - One paper account per arm, with the same signals and independent keys.
  - Arms should differ in exactly one thing. Examples: entry time 9:30 vs 9:45 limit; hold vs avoid earnings.
  - Randomize per-signal assignment to arms where possible, so that paired comparison removes market effects. If capital allows, run full copies.
  - Paper cannot A/B auctions. Compute the MOO arm's counterfactual from official open prices, and validate it in micro-live.
  - Add a zero-order **shadow ledger**: the engine's would-be trades at model prices, used for the implementation-shortfall benchmark and for breaker recovery.
- **Shortfall ledger per order:** signal timestamp; signal close (decision price P_d); model fill assumed by backtest; submission time; arrival bid/ask/mid from SIP/NBBO; official open; fill price/quantity; venue if available; fees; dividends; cancels and missed quantity.
  - **Definitions (buy; flip sign for sells), in bps of P_d:**
    - Overnight delay = open - P_d
    - Open-to-arrival = arrival mid - open
    - Spread/execution = fill - arrival mid
    - Opportunity = (price at cancel - P_d) × unfilled
    - Explicit = fees
    - Model gap = fill - backtest's assumed fill
  - Report by sleeve and by paper vs micro-live. Paper's spread component is the touch with no PI, so keep paper and live statistics separate. Also log entry-to-exit implementation shortfall per round trip.

### Gaps
- I found no authoritative published practitioner standard for paper-to-live gates. Thresholds above are judgement.
- Perold's original article was not read. Decomposition is the textbook form.

## Drawdown control: circuit breakers vs. exposure reduction; recovery without cash lock-out

### Takeaway
Evidence favours continuous risk scaling for tail control, though not as a free Sharpe boost, and stop-style rules help only under momentum. A go-flat breaker tied to realized equity carries a built-in trap: in cash, equity cannot recover. Use graduated exposure, drive recovery from a shadow curve or market state, include a time limit, and keep operational kill switches separate from performance de-risking.

### Cited Findings
- Grossman & Zhou (Mathematical Finance 1993): the investor keeps wealth W_t above a fraction a of its running maximum M_t. The optimal policy (CRRA utility) invests in risky assets "in proportion to the 'surplus' Wt - aMt". This resembles CPPI, but with a floor that rises with the high-water mark. [Abstract] — [IDEAS](https://ideas.repec.org/a/bla/mathfi/v3y1993i3p241-276.html)
- Klass & Nowicki (2005): the strategy does not keep its long-run growth optimality in discrete time. [Abstract] — [Lund](https://lup.lub.lu.se/record/223851)
- Kaminski & Lo (JFM 2014): under the random walk, simple 0/1 stop-loss rules always lower expected return. Under momentum, stop-loss can add value. A working-paper version found 50-100 bps/month during stop-out periods, 1950-2004 monthly data. [Abstract] — [MIT PDF](https://dspace.mit.edu/bitstream/handle/1721.1/114876/Lo_When%20Do%20Stop-Loss.pdf); [working-paper note](https://dailyspeculations.com/wordpress/?p=14247)
- Moreira & Muir: lowering risk in high-volatility periods produced large alphas for the market and many factors. [Abstract] — [NBER w22208](https://www.nber.org/system/files/working_papers/w22208/w22208.pdf)
- Contradiction: Cederburg, O'Doherty, Wang & Yan (JFE 2020): in-sample spanning alphas exist, but implementable real-time versions generally have lower Sharpe and certainty-equivalent returns than unmanaged portfolios. Across 103 equity portfolios, the managed version won 53 vs. 50 for unmanaged, which is a coin flip. [Abstract] — [paper](https://www.lehigh.edu/~xuy219/research/COWY.pdf); [Alpha Architect](https://alphaarchitect.com/does-portfolio-timing-based-on-volatility-signals-outperform-buy-and-hold/)
- Harvey et al. (JPM 2018): volatility targeting raises Sharpe only for risk assets such as equities and credit, via the leverage effect, but reduces extreme returns across assets. [Abstract] — [Duke Scholars](https://scholars.duke.edu/publication/1370354); [Alpha Architect](https://alphaarchitect.com/volatility-targeting-improves-risk-adjusted-returns/)
- Barroso & Santa-Clara (2015): momentum risk is predictable, and volatility scaling "virtually eliminated" crashes and nearly doubled Sharpe. [Secondary] — [Wikipedia summary of momentum crash](https://en.wikipedia.org/wiki/Momentum_crash); [Alpha Architect](https://alphaarchitect.com/risk-of-momentum-crashes/). Han et al. report stop-losses reduced momentum crash risk. [Abstract] — [paper](https://www.cicfconf.org/sites/default/files/paper_811.pdf)

### Inferences
- **Reconciling the conflict:** expect lower tails and possibly lower returns. Adopt scaling for survivability, and do not book a Sharpe improvement from it.
- **Why lock-out occurs:** breaker on realized equity → cash → equity flat → recovery condition "equity recovers to X" can never fire, except via interest. Grossman-Zhou's surplus rule has a softer form of the same trap: as W_t approaches aM_t, exposure approaches zero, so recovery becomes extremely slow, because M_t stays at the old peak. The theorem's assumptions don't include daily gaps, and its discrete-time optimality is disputed (Klass & Nowicki). So take the shape, proportional de-risking, and not the formula as a literal rule. The trap is my reading of the abstract's policy; the authors don't describe it in the abstract.
- **Recommended rules (values are illustrative and must be calibrated; every value counts as a trial):**
  - **Measure drawdown on the strategy's shadow curve**, the full-size would-be trades, alongside the actual account.
  - **Graduated ladder** instead of a single trip, with hysteresis. For example, based on a -12.3% backtest max DD that should be expected to be exceeded live: at -10% run 75% risk; at -15% run 50%; at -20% run 25%. Do not go to zero for performance reasons. Budget a hard "human review" level at -25%, which halts new entries but auto-expires into review, not indefinite cash.
  - **Recovery, any of:**
    - Shadow curve recovers half of the drawdown from trough.
    - Shadow curve above its 50-day average for N days.
    - Time limit of T sessions, then step up one rung at a time.
    Don't require a new equity high in actual cash.
  - **Step up gradually**, one rung per condition; a re-trip steps back down.
  - **Differentiate:**
    - Volatility scaling is continuous and always on.
    - Performance ladder is automatic, both directions.
    - Operational kill is manual restart with checklist, since it has no statistical trigger for recovery.
    - Single-trade stops are a sleeve-level matter. Kaminski & Lo suggest testing them separately for the momentum vs mean-reversion sleeve, as stops are logically adverse in mean reversion.
  - **Test:** run on the PIT universe and pre-2020 data, comparing with no breaker. Report fraction of time out of market, longest time below full risk, and return given up. A rule that sits at reduced risk for more than about a third of the time needs review (my threshold).
- **Drawdown expectation:** drawdown is relatively predictable OOS but with R² only 0.34. I would plan for 1.5-2x the backtest max DD. That multiplier is my judgement, and I found no source for it.

### Gaps
- No direct empirical study of retail-level portfolio circuit breakers (go flat at -X%) vs. continuous scaling was found. Evidence is by analogy.
- Grossman & Zhou's full text (abstract only) and any Hudson & Thames review were not read.

## Overall protocol: what should be done, in what order?

### Takeaway
Stop tuning. Fix the plumbing, measure the bias, test once on unseen data, and then forward-test by gates. Do not change strategy rules until step 4 reports. The order is chosen so each step's answer can invalidate the next, and the first ones are cheap.

### Cited Findings
Steps rest on the sources cited in the sections above. Most directly: trial accounting ([DSR](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf)), hold-out limits ([PBO](https://carmamaths.org/jon/backtest2.pdf)), complexity haircut ([Alpha Architect](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/)), paper limits ([Alpaca](https://docs.alpaca.markets/docs/paper-trading)), and controls ([SEC Order](https://www.sec.gov/litigation/admin/2013/34-70694.pdf)).

### Inferences (the protocol is my synthesis)
1. **Stabilize, days:** new paper account and new keys; confirm old keys cannot reach it; single-writer lease; ID provenance halt; pre-trade gate; kill switch; broker reconciliation. Until the rogue process is excluded, paper P&L is not interpretable as strategy performance.
2. **Freeze and count, days:** tag the current version as the frozen candidate; build the trial ledger from git and audit outputs; estimate effective N and V[SR].
3. **Honest benchmark, days:** same-universe equal-weight buy-and-hold, SPY, and random-entry Monte Carlo; add DSR and CSCV/PBO on all stored trials; correct stop fills for gaps. Add cost stress of 5-25 bps one-way.
4. **Unseen data, 1-3 weeks:** obtain PIT membership and prices with delisted names (Norgate Platinum is about $350 for 6 months, 1990 onward; confirm the current price); run the frozen strategy, unchanged, on the pre-2020 period and on the PIT 2020-26 period. If the budget is zero, first try Alpaca delayed SIP for 2016-2020 on the existing names. Run it once, then report. If it fails, the correct response is retiring or simplifying with a fresh trial count, not retuning on the same sample.
5. **Data and execution realism:** switch signal bars to SIP if entitled; align backtest and live data; run overnight/intraday decomposition; choose an entry timing from a small pre-declared set.
6. **Forward:** bracket edge-case test suite in paper; run shortfall ledger; A/B arms, one change at a time; readiness gates.
7. **Micro-live:** measure real shortfall, auction fills and price improvement. Compare with paper to calibrate paper's bias. Scale in steps only.
8. **Ongoing:** log each new variant in the ledger; require a recomputed DSR for any change; review breaker and earnings rules as trials; monthly reconciliation of shortfall against model assumptions.

**Planning numbers until step 4 reports:** Sharpe 0.3-0.55 before any universe effect, with a non-trivial chance that signal alpha is zero. The 14% CAGR should not be used for any decision.

### Gaps
- Steps 3-5 depend on the bot's actual turnover, trial list, holding periods and current order code, which this research did not audit.
- Sharadar and EODHD were not priced for comparison with Norgate.
