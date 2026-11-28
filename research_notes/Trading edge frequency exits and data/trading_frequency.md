# What Happens If a $100k Retail Bot Trades More Often? (notes as of 2026-11-01)

Evidence tags: **[LIVE]** real money or real account records. **[BACKTEST]** simulated. **[THEORY]** model or identity. **[MY CALC]** my arithmetic; the script was run for this note and the numbers are reproducible from the formulas shown. **[WEAK]** blog, forum or vendor source. **[UNVERIFIED]** could not be checked against a primary source.

## Overall answer: what if we increase the frequency of trading?

### Takeaway
More trades only help if each new trade carries new, independent information. Gross edge grows at best with the square root of the trade count, while costs grow linearly, so an unchanged signal traded more often loses money faster. For this account, day trading is a poor default. The defensible options are better execution of the same signals, staggered entries and weekly checks with a hold band. A paper-traded SPY/QQQ intraday sleeve is the only intraday test worth running.

### Cited Findings
- The US $25,000 pattern day trader minimum was replaced effective June 4, 2026, so regulation is no longer the main barrier. It rarely bound a $100k account anyway — [FINRA RN 26-10](https://www.finra.org/rules-guidance/notices/26-10)
- Heavier traders in a large US brokerage sample earned 11.4% net against 18.5% for the lightest traders, with little gross difference **[LIVE, 1991-96, human traders]** — [Barber & Odean 2000](https://faculty.haas.berkeley.edu/odean/Papers%20current%20versions/Individual_Investor_Performance_Final.pdf)
- Most anomalies with one-sided monthly turnover below 50% kept significant net spreads when designed to limit costs; few higher-turnover ones did **[BACKTEST with estimated costs]** — [Novy-Marx & Velikov](https://www.nber.org/system/files/working_papers/w20721/w20721.pdf)

### Inferences
- Frequency has one real benefit: faster validation. At t = 2, a per-trade mean/SD of 0.1 needs about 400 trades, which an intraday sleeve reaches in months and a swing system in years **[MY CALC]**. This is a reason to paper trade, not evidence of edge.
- Suggested order of work:
  1. Measure actual slippage and improve execution.
  2. Test weekly signal checks with a buy/hold band, and two tranches, on the existing sleeves.
  3. Run a pre-registered SPY/QQQ intraday sleeve in paper trading, using SIP data and quote-based fills. Promote it only if net edge survives doubled costs.
  4. Do not pursue stocks-in-play opening range breakout (ORB) or anything below about one minute.

### Gaps
- No study found tests a retail *algorithmic* account moving from daily to intraday. All of this is an inference from adjacent evidence.

## Fundamental Law: how breadth raises IR, and why more correlated trades do not multiply edge

### Takeaway
IR = TC x IC x sqrt(BR), where BR counts *independent* bets rather than trades. Slicing one signal into more trades leaves gross IR unchanged and multiplies costs. Correlated bets cap breadth near 1/rho.

### Cited Findings
- **[THEORY]** IR = IC x TC x sqrt(N), with N the number of independent bets and IC the forecast-to-realized correlation — [Polakow & Gebbie, arXiv working paper](https://arxiv.org/pdf/physics/0601166v2)
- **[THEORY]** Clarke, de Silva & Thorley define the transfer coefficient (TC) as the correlation between portfolio weights and the manager's best return estimates. It is 1 with no constraints and lower with them — [II summary](https://institutionalinvestor.com/article/b1513547h0wqbx/the-cost-of-constraint); [FAJ 58(5):48-66 listing](https://ideas.repec.org/a/taf/ufajxx/v58y2002i5p48-66.html)
- Reported TC values run 0.3 to 0.8. One summary gives 0.3 for a long-only, market-cap-neutral portfolio with a 50% turnover limit, and another gives 0.73 for a 50% turnover limit alone **[secondary; figures vary by constraint set]** — [II summary](https://institutionalinvestor.com/article/b1513547h0wqbx/the-cost-of-constraint)
- Many practitioners wrongly set breadth equal to the stock count. Buckle (2004) writes breadth as BR = sum_ij(rho_ij x [P^-1]_ij), using the forecast correlation matrix and the return correlation matrix, under assumptions of normal forecasts and small, equal ICs — [Menchero slides](https://sanfrancisco.qwafafew.org/wp-content/uploads/sites/9/2015/10/FLAM-Slide-Deck-PDF.pdf)
- A two-thirds cut in trading frequency yields only about a one-third cut in turnover and cost, because more of the book changes at each rebalance. Cost does not scale one-for-one with schedule frequency **[BACKTEST]** — [Novy-Marx & Velikov](https://www.nber.org/system/files/working_papers/w20721/w20721.pdf)

### Inferences (all [MY CALC]; simple derivations, not from a paper)
**1. Correlated bets.** With average pairwise correlation rho, BR_eff is about N / (1 + (N-1) x rho), which tends to 1/rho as N grows.

| Bets N | rho 0 | rho 0.05 | rho 0.2 | rho 0.5 | rho 0.9 |
|---|---|---|---|---|---|
| 10 | 10 | 6.9 | 3.6 | 1.8 | 1.1 |
| 50 | 50 | 14.5 | 4.6 | 2.0 | 1.1 |
| 250 | 250 | 18.6 | 4.9 | 2.0 | 1.1 |
| 1000 | 1000 | 19.6 | 5.0 | 2.0 | 1.1 |
| 5000 | 5000 | 19.9 | 5.0 | 2.0 | 1.1 |

At rho = 0.2, going from 50 to 5,000 trades adds almost nothing. A single market factor or a shared intraday signal is the usual source of that correlation.

**2. Slicing one signal.** A forecast has drift mu and vol sigma over horizon T, so IC_T = mu/sigma. Split into m sub-periods, each slice has drift mu/m and vol sigma/sqrt(m), so IC_slice = IC_T / sqrt(m). Then IC_slice x sqrt(m) = IC_T, and gross IR is exactly unchanged. Round-tripping each slice multiplies cost by m. A simulation agreed (daily IC 0.025, 250 days, 10 bp per round trip): gross IR about 0.40 at each slicing level, within sampling noise. Net IR was about -0.35, -3.5 and -15 at m = 1, 5 and 20.

**3. Net IR with cost.** For N independent sequential bets per year on one asset with annual vol sigma_a and round-trip cost k, each bet has SD sigma_a / sqrt(N), so:
- IR_net = IC x sqrt(N) - k x N / sigma_a
- N* = (IC x sigma_a / (2k))^2
- IR_max = IC^2 x sigma_a / (4k)

Benefit grows with sqrt(N) and cost with N, so an optimum always exists. M uncorrelated assets multiply IR by sqrt(M). This generously assumes IC holds at every horizon.

| IC | k = 2 bp: N*/yr, IR_max | k = 10 bp: N*/yr, IR_max | k = 20 bp: N*/yr, IR_max |
|---|---|---|---|
| 0.01 | 56, 0.04 | 2, 0.01 | 1, 0.00 |
| 0.02 | 225, 0.15 | 9, 0.03 | 2, 0.02 |
| 0.05 | 1406, 0.94 | 56, 0.19 | 14, 0.09 |
| 0.10 | 5625, 3.75 | 225, 0.75 | 56, 0.38 |

(sigma_a = 30%, single asset.) Lowering cost from 10 bp to 2 bp raises IR_max fivefold and N* 25-fold. Execution quality is what permits frequency, not the reverse.

**4. Fair case for frequency.** A truly different intraday signal, flat overnight with low market beta, does add breadth at the book level. This is the only form of "more trades" the math supports. TC also falls when a long-only book must express short-horizon signals.

### Gaps
- I did not read Grinold (1989), Clarke et al. (2002) or Buckle (2004) directly; formulas come from the secondary sources above. No free text could be retrieved.

## Cost math: per-trade edge at 1, 5, 20, 100, 500 round trips a week

### Takeaway
Break-even edge per trade equals round-trip cost at any frequency, but annual drag scales linearly with turnover. With $10k per trade and 5 bp per side, drag is 0.5% a year at 1 round trip a week, 10.6% at 20 and 53% at 100. Beyond about 20 a week, costs consume most of the required gross edge unless all-in cost is near SPY-level.

### Cited Findings (fees, dated)
- SEC Section 31: $20.60 per $1M on sales, effective April 4, 2026, until 60 days after the FY2027 appropriation is enacted — [SEC advisory](https://www.sec.gov/rules-regulations/fee-rate-advisories/2026-2); [FINRA notice](https://www.finra.org/rules-guidance/notices/information-notice-20260317)
- FINRA TAF: rate of $0.000195 per share on sells, paused to $0.00 for trades from Oct 1 to Dec 31, 2026, and resuming Jan 1, 2027. Filed Sept 15, 2026 for immediate effectiveness — [SR-FINRA-2026-021](https://www.finra.org/sites/default/files/2026-09/SR-FINRA-2026-021.pdf). I did not check for later SEC suspension, though Alpaca's schedule shows $0 per share.
- TAF per-trade cap of $9.79 **[broker sites only; not binding at this size]** — [Brokerage Review](https://www.brokerage-review.com/account-fee/taf-fee.aspx)
- Alpaca passes through SEC $0.0000206 x trade value on sells, TAF $0 per share, and CAT $0.000003 per share on both sides. Fees aggregate daily per account and round up to the cent — [Alpaca fee schedule, undated PDF, fetched 2026-11-01](https://files.alpaca.markets/disclosures/library/BrokFeeSched.pdf)
- Alpaca charges no commission except on some products and on "order flow determined to be non-retail in nature". Its Elite Smart Router costs $0.0025 per share tiered or $0.0040 all-in at entry level — [same schedule](https://files.alpaca.markets/disclosures/library/BrokFeeSched.pdf)
- Round-trip execution cost across brokers ranged from 0.07% to 0.46% in 85,000 simultaneous market orders, excluding commissions **[LIVE, 5 brokers; a reader questioned the unit, and I could not read the paper's body]** — [Schwarz et al., JF 2025](https://econpapers.repec.org/RePEc:bla:jfinan:v:80:y:2025:i:5:p:2507-2541); [AAII summary](https://www.aaii.com/journal/article/23536-execution-prices-vary-significantly-for-commission-free-trades)
- SPY's proportional spread stabilized near 1.2 bp after 2005 — [Gao et al.](https://assets.super.so/e46b77e7-ee08-445e-b43f-4ffd88ae0a0e/files/ee7dac49-530b-4950-b5d0-e0b5eee08f2e.pdf)
- AQR's live impact averaged just under 9 bp, median about 6 bp **[LIVE, one large manager, secondary summary]** — [Alpha Architect](https://alphaarchitect.com/the-best-research-paper-ever-written-on-trading-costs/)
- FINRA estimates that TAF is about 1% of end-investor transaction costs — [SR-FINRA-2026-021](https://www.finra.org/sites/default/files/2026-09/SR-FINRA-2026-021.pdf)

### Inferences (all [MY CALC])
Assumptions: c = one-way spread plus slippage in bp. Round-trip cost k = 2c + regulatory, about 0.23 bp on a $100 stock (0.41 bp at $10, 0.21 bp at $500, 0.21 bp during the TAF pause). 52 weeks. Position $10k (10% of equity) per round trip. One-way turnover is 5.2x, 26x, 104x, 520x and 2,600x equity.

**Break-even per-trade gross edge (independent of frequency):** 2.2 bp at c = 1, 4.2 at c = 2, 10.2 at c = 5, 20.2 at c = 10, 40.2 at c = 20.

**Annual cost drag, % of equity:**

| c per side | 1 RT/wk | 5 | 20 | 100 | 500 |
|---|---|---|---|---|---|
| 1 bp | 0.12 | 0.58 | 2.31 | 11.6 | 57.9 |
| 2 bp | 0.22 | 1.10 | 4.39 | 22.0 | 110 |
| 5 bp | 0.53 | 2.66 | 10.6 | 53.2 | 266 |
| 10 bp | 1.05 | 5.26 | 21.0 | 105 | 526 |
| 20 bp | 2.09 | 10.5 | 41.8 | 209 | 1046 |

Formula: drag = 52 x N x f x k. At f = 100% of equity per trade, multiply by 10; at $2k per trade, divide by 5. Values above 100% mean the account would not survive; they show scale, not a forecast.

**Gross edge per trade needed for 10% a year net, in bp:**

| c per side | 1 RT/wk | 5 | 20 | 100 | 500 |
|---|---|---|---|---|---|
| 1 bp | 194.5 | 40.7 | 11.8 | 4.1 | 2.6 |
| 2 bp | 196.5 | 42.7 | 13.8 | 6.1 | 4.6 |
| 5 bp | 202.5 | 48.7 | 19.8 | 12.1 | 10.6 |
| 10 bp | 212.5 | 58.7 | 29.8 | 22.1 | 20.6 |
| 20 bp | 232.5 | 78.7 | 49.8 | 42.1 | 40.6 |

**Share of that gross edge paid away in costs:**

| c per side | 1 RT/wk | 5 | 20 | 100 | 500 |
|---|---|---|---|---|---|
| 1 bp | 1% | 5% | 19% | 54% | 85% |
| 2 bp | 2% | 10% | 31% | 69% | 92% |
| 5 bp | 5% | 21% | 52% | 84% | 96% |
| 10 bp | 10% | 34% | 68% | 91% | 98% |
| 20 bp | 17% | 51% | 81% | 95% | 99% |

The required edge falls with frequency, but only to the cost floor. A small estimation or fill error is survivable at the left of the table and fatal at the right.

**Why short horizons are harder: cost relative to the available move.** Assume a stock with 2% daily vol and sigma_h = 2% x sqrt(h / 6.5 hours), giving 447 bp at 5 days, 200 at 1 day, 78 at 1 hour, 55 at 30 minutes, 23 at 5 minutes and 10 at 1 minute. Break-even IC (for a one-sigma signal) is k / sigma_h. Break-even hit rate for a symmetric plus-or-minus sigma_h bracket is 50% + 50% x k / sigma_h.

| c per side | 5 days | 1 day | 1 hour | 30 min | 5 min | 1 min |
|---|---|---|---|---|---|---|
| 1 bp: IC / hit | .005 / 50.2% | .011 / 50.6% | .028 / 51.4% | .040 / 52.0% | .098 / 54.9% | .22 / 61% |
| 5 bp: IC / hit | .023 / 51.1% | .051 / 52.6% | .13 / 56.5% | .18 / 59.2% | .45 / 72.6% | impossible |
| 10 bp: IC / hit | .045 / 52.3% | .10 / 55.1% | .26 / 62.9% | .37 / 68.2% | .89 / 94.7% | impossible |

Cost per unit of risk grows with sqrt(frequency). This is the central scaling problem, and it applies before adverse selection.

**Regulatory fees in dollars, at $10k per trade on a $100 stock:**

| RT/wk | SEC | TAF (from Jan 2027) | CAT | Total, % of equity |
|---|---|---|---|---|
| 1 | $10.71 | $1.01 | $0.03 | 0.01% |
| 5 | $53.56 | $5.07 | $0.16 | 0.06% |
| 20 | $214 | $20.3 | $0.62 | 0.24% |
| 100 | $1,071 | $101 | $3.12 | 1.18% |
| 500 | $5,356 | $507 | $15.6 | 5.88% |

Daily cent rounding adds at most about $8 a year. Regulatory fees are small until 100+ a week, where they alone need 1% or more of gross return. Add $99/month for SIP data, or $1,188 a year, equal to 1.19% of equity before any trade.

**Mapping c to instruments (my judgment, not measured):** about 1 bp for SPY/QQQ; 2-5 bp for large caps; 5-10 bp for mid caps; 20+ bp for volatile stocks in play at the open. Stop-triggered entries sit at the high end of each range. The project's own audit reports turnover of about 9-10x equity a year, so the current bot is near 2 round trips a week on this table's scale, with about 1% drag at 5 bp per side — `research_notes/Trading strategy loss diagnosis/strategy_and_backtest_audit.md`.

### Gaps
- I found no measured Alpaca fill quality by liquidity bucket. The bot's own fills are the right input.
- The threshold for Alpaca's "non-retail" order flow classification is not stated, and this could end commission-free treatment at high frequency.

## Retail day-trader results: what happened to real people?

### Takeaway
The live evidence is consistently bad: almost all retail day traders lose, very few have persistent skill, and experience does not fix it. The data covers humans, largely with higher costs than Alpaca's, so it sets a base rate and does not prove a bot would fail.

### Cited Findings
- **Taiwan [LIVE, complete exchange data, 1992-2006]:** aggregate day trader performance was negative. About 5% were classified as profitable, consistently from 1995 to 2006. More than 75% quit within two years. Unprofitable traders generated 72% of volume. Predictably profitable traders were under 3% of day traders on an average day and about 10% of volume — [Barber, Lee, Liu, Odean & Zhang, working paper](https://faculty.haas.berkeley.edu/odean/papers/day%20traders/day%20trading%20and%20learning%20110217.pdf); published as [RAPS 2020](https://ideas.repec.org/a/oup/rasset/v10y2020i1p61-93..html)
- That paper cites the earlier Barber et al. (2010) result that under 1% of day traders predictably earn profits — [same working paper](https://faculty.haas.berkeley.edu/odean/papers/day%20traders/day%20trading%20and%20learning%20110217.pdf)
- Costs in Taiwan were high: commission capped at 0.1425% per trade and a 0.3% tax on sales — [same working paper](https://faculty.haas.berkeley.edu/odean/papers/day%20traders/day%20trading%20and%20learning%20110217.pdf)
- **Brazil [LIVE, equity index futures, starts 2013-15]:** 97% of those persisting over 300 days lost money, 1.1% earned above minimum wage and 0.5% above a bank teller's starting salary, with no evidence of learning — [Chague, De-Losso & Giovannetti](https://econpapers.repec.org/RePEc:fgv:eesptd:525). The sample period may have been unusually hard and may not generalize — [CXO summary](https://www.cxoadvisory.com/investing-expertise/day-trading-a-bust/)
- **US [LIVE, 66,465 households, 1991-96]:** the most active traders earned 11.4% against 17.9% for the market and 18.5% for the least active. Top quintile turnover averaged 21.49% a month. Gross returns did not differ much, so costs drove the gap. Costs then were about 3% in commission and 1% in spread — [Barber & Odean 2000](https://faculty.haas.berkeley.edu/odean/Papers%20current%20versions/Individual_Investor_Performance_Final.pdf)
- **Robinhood era [LIVE or observational]:** Robinhood users trade more on attention, and intense buying forecasts negative returns — [Barber, Huang, Odean & Schwarz, JF 2022](https://econpapers.repec.org/RePEc:bla:jfinan:v:77:y:2022:i:6:p:3141-3190)
- Robinhood-owned stock buying did not outperform over 3 to 20 days **[news coverage]** — [Bloomberg on Eaton et al.](https://www.bloombergquint.com/markets/robinhood-traders-have-a-troubled-track-record-of-stock-picking)

### Inferences
- Zero commission removes one cost but not the zero-sum problem or the adverse selection. Barber & Odean's gross return result suggests lower costs alone would narrow the gap but not create alpha.
- The studies are not a direct analogue: a rules-based bot avoids some behavioral errors, but it still competes in the same order flow.

### Gaps
- I found no peer-reviewed US dataset of day-trader P&L in the zero-commission era. The Robinhood papers study buying pressure, not account-level day trading results.
- Welch's "wisdom of the Robinhood crowd" could not be confirmed by search, so it is omitted. It may offer a more favorable view of long-horizon Robinhood holdings; check it before calling the evidence one-sided.

## Published intraday strategies: do they hold out of sample?

### Takeaway
Market intraday momentum is the most credible effect, with peer-reviewed support and a mechanism, but its net edge per trade is thin. The practitioner papers report large numbers on commission-centered cost models with no holdout. None of the strategies has an independent, audited live record that I could find. The only critical replications I found are weak sources.

### Cited Findings
| Strategy | Sample and setting | Reported result (all [BACKTEST]) | Costs | Holdout and snooping |
|---|---|---|---|---|
| [Gao, Han, Li & Zhou, JFE 2018](https://assets.super.so/e46b77e7-ee08-445e-b43f-4ffd88ae0a0e/files/ee7dac49-530b-4950-b5d0-e0b5eee08f2e.pdf) | SPY 1993-2013; first half hour predicts last half hour | 6.67% a year, 6.19% vol, Sharpe 1.08 | Pays the ask or bid at 3:30, none at the close auction: 4.46% post-2001; 6.52% against 7.96% gross post-2005 | Recursive out-of-sample regressions within the same sample, not post-publication |
| [Baltussen, Da, Lammers & Martens, JFE 2021](https://www3.nd.edu/~zda/intramom.pdf) | 60+ futures, 1974-2020 | Strong momentum everywhere; reverts over the next days; linked to gamma hedging | Main tests exclude costs; S&P futures net Sharpe positive at one tick | Broad cross-market, long sample; strongest evidence |
| [Zarattini, Aziz & Barbon, "Beat the Market"](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content) | SPY, May 2007 to April 2024; IQFeed; up to 4x | Base rules: 6.2%, Sharpe 0.61, 21% drawdown. Final: 19.6%, Sharpe 1.33, 25% drawdown, 43% daily hit | $0.0035 per share commission plus $0.001 slippage; I-Star impact gives Sharpe 1.17 | The text contains no holdout split or multiple-testing adjustment |
| [Zarattini, Barbon & Aziz, ORB on stocks in play](https://concretumgroup.com/a-profitable-day-trading-strategy-for-the-u-s-equity-market/) | 7,000+ US stocks, 2016-2023, top 20 by relative volume | Over 1,600% net, Sharpe 2.81, alpha 36% | $0.0035 per share commission; 4x cap; [CXO summary](https://www.cxoadvisory.com/individual-investing/intraday-trading-of-overactive-stocks-via-opening-range-breakout/) | Full paper not read |
| [Zarattini & Aziz, VWAP](https://concretumgroup.com/volume-weighted-average-price-vwap-the-holy-grail-for-day-trading-systems/) | QQQ/TQQQ, Jan 2018 to Sept 2023 | 671%, Sharpe 2.1, 9.4% drawdown | "Net of commissions" | Under 6 years |

Details and replications:
- "Beat the Market" slippage came from a real experiment: over 1,000 market orders totalling more than $50M in SPY on a few days in April 2024, with mean slippage about $0.001 against the minute's open **[LIVE test of fills only, randomized direction]** — [paper, section 4.6](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content)
- The authors state an average profit of $0.09 per share at an average SPY price of $247, and $0.18 in the last seven years — [same paper, Q23](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content)
- The authors reject the over-optimization critique because their parameters are not the best ones: Sharpe of 1.35 at the published settings against 1.50 to 1.55 at the optimum — [same paper, Q14](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content)
- The same rules on 33 futures markets, 2007 to Sept 2024: 31 had positive returns, average Sharpe 0.60 **[authors' own]** — [same paper, Q13](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content)
- Two of the three authors list trading-business affiliations (Concretum Research, Peak Capital Trading, Bear Bull Traders), and the authors say they trade a modified version in their own accounts, so this is not an arm's-length test — [same paper, affiliations and Q11](https://alexandria.unisg.ch/server/api/core/bitstreams/a99aba00-f967-49b3-aceb-f544dc386e0b/content)
- **[WEAK, BACKTEST]** Replication of the earlier 5-minute ORB paper ([SSRN 4416622](https://papers.ssrn.com/abstract=4416622)) on five index CFDs, 2015 to June 2026: gross results reproduced (NQ +0.131R), but net of spread and slippage no market was distinguishable from zero and four of five were negative. It notes the paper charges commission only and has no holdout. Limits: CFD costs, and the author sells algorithms — [Krueger, MQL5, Sept 2026](https://www.mql5.com/en/blogs/post/776235)
- **[WEAK, BACKTEST]** A QQQ 30-minute ORB with 2 cents entry and 4 cents exit slippage turned into a net loss; the page says predictive power collapsed after 2021 — [Girlando project](https://portfoliolucagirlando.odoo.com/p16)
- **[WEAK, BACKTEST]** QuantConnect's recreation of stocks-in-play ORB got Sharpe 2.40 in 2016 only, on the top 1,000 liquid names. Its post specifies no cost or slippage model. Sharpe ranged from 1.5 to 2.7 across ATR filters. Users reported poor results in other years and with high-priced stocks, stop timing mismatches in live trading, and Alpaca paper "wash trade" rejections — [QuantConnect](https://www.quantconnect.com/research/18444/opening-range-breakout-for-stocks-in-play/)
- **[WEAK]** A QuantConnect report labeled VWAP_trend on QQQ showed Sharpe -0.6 and a 49% drawdown; I could not confirm it matches the paper's rules — [QuantConnect report](https://www.quantconnect.com/reports/2dd44a5c1394e0ba3de9c7f4d7dc0716)
- Intraday strategies in Chinese commodity futures failed to cover costs, though this does not test the US ETF strategy — [XJTLU listing](https://scholar.xjtlu.edu.cn/en/publications/momentum-and-reversal-strategies-in-chinese-commodity-futures-mar/)

### Inferences
- **Thin margin [MY CALC]:** $0.09 on $247 is about 3.6 bp per round trip, and $0.18 is about 4.5 bp if SPY averaged near $400 in those years (my assumption). The FAQ does not say whether this is net or gross. The paper's cost model is $0.009 per share round trip. An extra 1 bp per side on a $500 SPY is $0.10 per share, more than the $0.09 average and over half of the $0.18 figure. SPY's tight spread makes this plausible but unforgiving.
- **Specification search:** "Beat the Market" moves from Sharpe 0.61 to 1.33 by adding VWAP trailing stops and vol targeting, tested on the same data. That is a sensible design, but it is also an in-sample path. No deflated Sharpe or holdout is reported.
- **Fill realism:** The slippage test used timed market orders on a few days in one month. Stop-triggered orders during fast reversals may be worse. Commission-only assumptions are least safe for ORB on stocks in play. With a stop of 10% of ATR on a $2-ATR stock, the stop is $0.20, so 5 cents of slippage per side is about 50% of 1R on a round trip **[MY CALC]**. Hard-to-borrow locate fees also apply to shorts at Alpaca — [fee schedule](https://files.alpaca.markets/disclosures/library/BrokFeeSched.pdf).
- **Common mechanism:** Gao, Baltussen, "Beat the Market" and VWAP are heavily overlapping expressions of one market-direction effect. Stacking them adds little breadth.
- **Crowding and regime:** Baltussen ties the effect to hedging flows, so it can change with options and leveraged ETF positioning. Effects with a named flow are more credible, but they depend on that flow persisting.

### Gaps
- I found no peer-reviewed independent replication of the Zarattini papers, no audited live track record and no formal post-2021 decay test for Gao-style momentum. I could not read the published ORB paper (SSRN returned 403), so its treatment of slippage and borrow costs is unverified beyond summaries.
- Yearly post-publication figures in the "Beat the Market" FAQ did not extract cleanly from the PDF, so I am not citing them.

## Competitive landscape: who is on the other side at sub-minute speeds?

### Takeaway
At sub-second horizons you face a few firms competing in microseconds, with rents going to the fastest, so a cloud-hosted retail bot cannot win. At minute-plus horizons speed matters less, but the bot still pays the spread and is exposed to adverse selection.

### Cited Findings
- In ES-SPY, correlation breaks down at high frequency (2011 median 0.0923 at 10 ms and 0.0073 at 1 ms). The median arbitrage duration fell from 97 ms in 2005 to 7 ms in 2011, while profit per opportunity stayed flat. ES-SPY alone was worth about $75M a year — [Budish, Cramton & Shim, NBER version](https://conference.nber.org/conf_papers/f69665.pdf); published [QJE 2015](https://econpapers.repec.org/RePEc:oup:qjecon:v:130:y:2015:i:4:p:1547-1621)
- Using LSE exchange messages, races occur about once a minute per FTSE 100 symbol, the modal race lasts 5-10 microseconds, and races are about 20% of volume. The top 6 firms take over 80% of wins and losses. Latency arbitrage is about a 0.5 bp tax on trading and one-third of the effective spread — [Aquilina, Budish & O'Neill](https://www.nber.org/system/files/working_papers/w29011/w29011.pdf)
- Relative latency explains large performance differences among high-frequency firms. HFT revenue concentration stayed high over five years despite entry. New entrants are slower, earn less and exit more. The median firm had Sharpe 1.61 against 11.1 at the 90th percentile; the fastest measured latency was around 60 microseconds **[LIVE, Swedish equities]** — [Baron, Brogaard, Hagstromer & Kirilenko WP](https://www.cb.cityu.edu.hk/ef/doc/GRU/WPS/GRU%232017-018%20Baron%20et%20al.pdf); published [JFQA 2019](https://econpapers.repec.org/RePEc:cup:jfinqa:v:54:y:2019:i:03:p:993-1024_00)
- Off-exchange wholesalers give systematically different prices for the same retail trades through different brokers, and PFOF did not explain that dispersion **[LIVE]** — [Schwarz et al.](https://econpapers.repec.org/RePEc:bla:jfinan:v:80:y:2025:i:5:p:2507-2541)

### Inferences
- A REST order from a cloud server is likely around 10,000 times slower than the 5-10 microsecond modal race **[MY CALC, assuming about 50-100 ms; I did not measure this bot]**. Anything relying on stale quotes, queue position or arbitrage is out of reach.
- The studies use mixed settings (ES-SPY, LSE, Sweden), but the concentration result recurs.
- Retail orders are often filled by wholesalers, so the bot usually isn't racing them directly. Instead, the wholesaler chooses what to fill and at what price, which is why short-horizon markouts are the test to run.
- Practical floor: signals must have a horizon of minutes or more and must not depend on being first.

### Gaps
- I found no public measure of retail algo fill markouts at Alpaca specifically.

## US rules, taxes, Alpaca limits and data (as of 2026-11-01)

### Takeaway
The $25,000 PDT minimum is gone at the rule level and at Alpaca. For a $100k account, the constraints that matter are now intraday margin deficits, wash sales, data quality and API limits.

### Cited Findings
**PDT and margin**
- Approved by the SEC on April 14, 2026, Release 34-105226 — [WilmerHale](https://www.wilmerhale.com/en/insights/client-alerts/20260423-sec-approves-amendments-to-finra-rule-4210-replacing-day-trading-margin-requirements-with-a-modernized-intraday-margin-standard)
- **Primary:** effective June 4, 2026. New standards replace the day trade count rules and "the $25,000 pattern day trader minimum equity requirement" in their entirety. Members needing more time may phase in until October 20, 2027. Real-time monitoring is not required by the rule. Repeated failure to satisfy deficits by the fifth business day triggers a 90-calendar-day restriction, with an exception for deficits up to the lesser of 5% of equity or $1,000 — [FINRA RN 26-10](https://www.finra.org/rules-guidance/notices/26-10)
- Firms either block deficit-creating trades in real time or calculate at end of day and issue a call — [WilmerHale](https://www.wilmerhale.com/en/insights/client-alerts/20260423-sec-approves-amendments-to-finra-rule-4210-replacing-day-trading-margin-requirements-with-a-modernized-intraday-margin-standard)
- **Alpaca:** framework live. PDT flags and day trade counts removed. 4x intraday buying power now needs $2,000 equity rather than $25,000, on leverage-enabled accounts. Deficit-creating orders are rejected pre-trade. Repeatedly missing calls within five business days can mean restriction for up to 90 days — [Alpaca, Apr 27 2026, updated Jun 4 2026](https://alpaca.markets/blog/finra-retires-the-pdt-rule-introducing-alpacas-new-intraday-margin-framework/)
- **Conflict on field removal:** the Alpaca post schedules API field removal for July 6, 2026, while a search summary of an Alpaca changelog says June 3, 2026 **[UNVERIFIED]**. Either way, a search of this project's `.py` files found no PDT or day trade field references, so no code change is implied.
- Older versioned Alpaca docs still describe the old rule, so do not rely on them — [v1.4.2 margin docs](https://docs.alpaca.markets/us/v1.4.2/docs/margin-and-short-selling)

**Reg T and settlement**
- Reg T: 50% initial margin on margin equity securities; short sales 150% of market value — [12 CFR 220.12](https://www.law.cornell.edu/cfr/text/12/220.12)
- T+1 standard settlement since May 28, 2024 — [SEC](https://www.sec.gov/newsroom/press-releases/2024-62); [Investor.gov](https://www.investor.gov/introduction-investing/general-resources/news-alerts/alerts-bulletins/investor-bulletins/new-t1-settlement-cycle-what-investors-need-know-investor-bulletin)

**Taxes**
- Wash sale: a loss on a sale with a substantially identical purchase within 30 days before or after is disallowed; it is added to the replacement basis, which also inherits the holding period — [IRS Pub 550 (2025)](https://www.irs.gov/publications/p550)
- Assets held one year or less give short-term gains taxed as ordinary income. Net capital loss deduction is $3,000 a year, with carryforward — [IRS Topic 409](https://www.irs.gov/taxtopics/tc409)
- Trader status requires seeking profit from daily moves, with substantial, continuous and regular activity. A section 475(f) election removes the wash sale rules and capital loss limit and makes gains ordinary. It is generally due by the prior year's return deadline, and late elections generally aren't allowed — [IRS Topic 429](https://www.irs.gov/taxtopics/tc429)

**Alpaca platform**
- Equities data: Basic is free, IEX real time, 30 WebSocket symbols, 200 calls/min, latest 15 minutes restricted. Algo Trader Plus is $99/month, all US exchanges, unlimited symbols, 10,000 calls/min. Both list history since 2016 — [Alpaca docs, fetched 2026-11-01](https://docs.alpaca.markets/docs/about-market-data-api)
- Free accounts can query historical SIP data if the end time is at least 15 minutes old. Latest and snapshot SIP endpoints need a subscription — [Alpaca FAQ](https://docs.alpaca.markets/docs/market-data-faq)
- Trading API limit: 200 requests a minute per account, not raised by data plans **[staff forum reply, June 2022; current official figure not found]** — [Alpaca forum](https://forum.alpaca.markets/t/trading-api-limitations/9743)
- Potential wash trades are rejected with HTTP 403; bracket, OCO and trailing stop orders are exempt. A position 600% larger than equity restricts the account to closing trades pending review — [Alpaca User Protection](https://docs.alpaca.markets/docs/user-protection)
- IEX reports an overall share of 3.8% and an intraday share of 4.7% for Q2 2026, including off-exchange trading, and a 7.8% exchange-only share for Q1 2026 **[self-reported, fetched 2026-11-01]** — [IEX](https://www.iex.io/news)

**Upcoming**
- SEC's half-penny tick and $0.001 access fee cap are deferred to the first business day of November 2027 **[trade press; SEC order not read]**. Tick-constrained spreads could narrow after that — [TradeInformer, June 12 2026](https://tradeinformer.com/regulations/sec-extends-nms-relief-rule-611-repeal-2027)

### Inferences
- Removing the $25k rule changes little here. The account was already above $25k; the main changes are simpler buying power logic and a lower floor if the account ever fell below $25k. The bigger risk is that easier 4x leverage multiplies cost drag and tail losses.
- **Taxes:** the bot's holds are already under a year, so more trading does not raise the tax rate. It raises wash sale exposure, since re-entering the same ticker within 30 days is routine, and it adds reporting. A disallowed loss still open at year end defers the deduction. Section 475(f) could fix this, but whether a bot's activity qualifies as a trade or business needs a tax professional; for tax year 2027 the deadline would generally fall around April 2027. This is not tax advice.
- **Data needed by strategy:**
  - Swing or daily: current setup is adequate.
  - SPY/QQQ intraday: SIP minute bars at minimum; compare free IEX against SIP before trusting signals. VWAP and opening range levels built on about 4-5% of volume will differ from the consolidated tape.
  - Stocks in play: real-time SIP is required, since 30 symbols cannot scan a universe. Budget $1,188 a year, or 1.19% of equity.
  - Any fill research: historical quotes, because minute bars do not show the spread or what you could actually have got.
- Backtesting SIP but trading on IEX creates a mismatch. Project memory says the IEX feed's history stops around 2020-07, while the docs list data since 2016. Verify which feed each limit applies to.

### Gaps
- Exact Alpaca intraday buying power formula is not published in the post.
- Prices for other vendors (Polygon, IQFeed, Databento) were not verified.
- I did not read the SEC's approval order directly; WilmerHale is the source for approval details.
- Short-sale and cash-account treatment under Alpaca's new framework was not covered in the sources read. Free-riding rules for cash accounts were not checked.

## Middle ground: where can frequency actually help?

### Takeaway
The evidence supports checking signals often while trading rarely. Use bands and tranches, and use short-horizon signals to time trades already planned. It does not clearly favor weekly over monthly rebalancing of slow factors; the net answer depends on signal decay and cost. Short-term reversal in large caps is the one credible higher-turnover option, but it is liquidity provision with crash exposure, and its cost evidence is mixed.

### Cited Findings
- **Buy/hold spreads** are the single most effective simple cost mitigation **[BACKTEST]** — [Novy-Marx & Velikov](https://www.nber.org/system/files/working_papers/w20721/w20721.pdf)
- Monthly-rebalanced mid-turnover strategies had turnover of 14-35% a month and costs of 20-57 bp a month, often above half of gross spread. High-turnover strategies, when built without regard to cost, always exceeded 1% a month. Their estimated costs are higher than some live-based estimates — [same paper](https://www.nber.org/system/files/working_papers/w20721/w20721.pdf)
- Live-trade-based costs are far smaller than those academic linear estimates **[LIVE, AQR only; excludes shorting costs]** — [Frazzini, Israel & Moskowitz](https://papers.ssrn.com/abstract=3229719); [Alpha Architect](https://alphaarchitect.com/the-best-research-paper-ever-written-on-trading-costs/)
- **Sceptical view:** across 120 anomalies, the expected return falls from 66 bp a month gross to 38 net of costs, then 8 bp post-publication in the modern era. Strong ones earn only 10-20 bp. Momentum, value and size net returns ranged from -30 to +25 bp after 2005 — [Chen & Velikov, Fed FEDS 2020-039](https://www.federalreserve.gov/econres/feds/files/2020039pap.pdf)
- **Weekly against monthly, ETF momentum allocation:** monthly outperformed weekly and biweekly in one test, Feb 2006 to Apr 2020, with 226, 145 and 83 trades for weekly, biweekly and monthly **[WEAK, BACKTEST; an ETF momentum allocation, only loosely comparable to the sector sleeve]** — [CXO Advisory](https://cxoadvisory.com/momentum-investing/sacems-at-weekly-and-biweekly-frequencies)
- **Indian stocks, 400 tests, 3 bp per side:** weekly averaged -1.87% CAGR, monthly 7.65% and 6- to 12-month about 13% **[WEAK, unreviewed personal project; different market]** — [project page](https://finance-platform-fawn-ten.vercel.app/projects/we-ran-400-momentum-tests-on-nifty-500-stocks-across-20-years-one-parameter-matters-more-than-everything-else)
- **Signal timing:** anomaly returns are said to arrive in the first weeks after data updates, so slower trading gives some signal up **[secondary]** — [WisdomTree on Ringgenberg et al.](https://www.wisdomtree.com/us/insights/blog/how-investment-anomalies-work)
- **Rebalance timing luck:** long-only factor portfolios often exceed 1% a year in timing luck, rising with reformation frequency and strategy turnover and falling with holdings — [Hoffstein et al. summary, Quantpedia](https://quantpedia.com/the-tranching-dilemma/)
- A concentrated US momentum strategy, rebalanced monthly from 1991 to 2024, had almost 350 bp CAGR gap between best and worst schedule. Luck falls roughly with 1/tranches while average return is unchanged. A $25k portfolio does best with about 2 tranches, since frictions dominate **[BACKTEST; authors overlap with ORB papers]** — [Quantpedia on Zarattini & Pagani](https://quantpedia.com/the-tranching-dilemma/)
- **Predictable calendar rebalancing** is front-run, at a reported cost of about 8 bp a year or $16B **[media account; disputed by L&G]** — [InvestmentNews](https://www.investmentnews.com/retirement-planning/dukes-cam-harvey-pegs-cost-of-portfolio-rebalancing-at-16b/259209); [L&G response](https://am.landg.us.com/insights/insights-blog/a-rebuttal-of-rebalancing-downsides)
- **Short-term reversal:** contrarian profits concentrate in illiquid stocks and are smaller than likely costs — [Avramov, Chordia & Goyal, JF 2006](https://ideas.repec.org/a/bla/jfinan/v61y2006i5p2365-2394.html). In contrast, reversal survives in large caps, reported as 30-50 bp a week net, or 0.29% a week for the 100 largest **[BACKTEST, Quantpedia summary]** — [de Groot, Huij & Zhou, JBF 2012](https://ideas.repec.org/a/eee/jbfina/v36y2012i2p371-382.html); [Quantpedia](https://quantpedia.com/strategies/short-term-reversal-in-stocks)
- Reversal returns are highly tied to VIX (Nagel 2012), consistent with being paid for providing liquidity **[via Quantpedia summary]** — [Quantpedia](https://quantpedia.com/strategy-tags/reversal)
- **Use of intraday signals without new turnover:** "market intraday momentum could be exploited in other manners that limit turnover or additional trading cost, for example, via the timing of already planned trades" — [Baltussen et al.](https://www3.nd.edu/~zda/intramom.pdf)
- Annual-rebalanced factors cost under 10 bp a month, whereas monthly UMD averaged about 48 bp a month in the sample **[BACKTEST, 1963-2012 estimated costs]** — [Novy-Marx & Velikov](https://www.nber.org/system/files/working_papers/w20721/w20721.pdf)

### Inferences
Ranked for this bot:
1. **Same signal, better execution (best):** every 1 bp saved per side is worth about 0.2 points a year at current turnover **[project audit; MY CALC]**. This costs no new edge. Test limit or marketable-limit orders, closing auction use, and avoiding the open.
2. **Timing already-planned trades (promising):** for a day's entries and exits, use the first half-hour signal to choose morning or last half-hour. It adds no round trips. Untested here.
3. **Daily or weekly signal check with a buy/hold band (promising):** gets faster response without rebalancing the full book. Test before adopting; weekly full reforming on ETFs looks worse in the weak evidence above.
4. **Two tranches instead of one (modest):** reduces schedule luck, with small cost at $100k. The cited result is for concentrated monthly momentum.
5. **1-5 day swing via large-cap reversal (test only):** the existing MR v2 sleeve already has this exposure. At 5 days, the break-even IC table is favorable, but the sleeve's returns may correlate with volatility shocks. Adding more increases breadth only if it is not the same bet.
6. **SPY/QQQ intraday sleeve (paper only):** only with SIP data and quote-based fills, net of an added 1-2 bp per side.

### Gaps
- I found no peer-reviewed direct comparison of weekly and monthly sector ETF rotation or weekly and monthly single-stock momentum net of realistic retail costs. The best evidence here is from weak sources.
- Short-term momentum (Medhat & Schmeling) and Da, Liu & Schaumburg were not retrieved.
- The "1-5 day" evidence is mostly reversal research. I found nothing rigorous on generic swing trading.
