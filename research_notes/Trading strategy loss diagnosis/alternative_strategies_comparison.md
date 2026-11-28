# Alternative Systematic Strategies vs the Bot's Composite ($100k, daily-bar, long-only, US equity/ETF, Alpaca paper)

Evidence tags used throughout:
- **[P]** primary text or abstract read directly.
- **[S]** secondary summary or search extract; the paper itself was not opened.
- **[L]** my own calculation on the repo's `data/market_data_10y.db` (2020-07-27 to 2026-07-01, 75 symbols, split/dividend adjusted). In-sample, one regime, no costs unless stated.
- **BT** backtest or simulation. **OOS** out-of-sample, but still simulated. **LIVE** actual money or a live product.

Not personalised investment advice. The account is paper.

## How do the strategy families compare on return, risk, costs, capacity, tax and complexity?

### Takeaway
No long-only family has strong live evidence of beating a cheap S&P 500/total-market index on return after costs and taxes; several have credible evidence of reducing drawdown at a cost in return. The composite's 2020-26 result (lower return than SPY, about half the drawdown) has the same shape, but it is in-sample and its Sharpe edge over SPY is statistically indistinguishable from zero on six years.

### Cited Findings

**Table 1: performance evidence.** "n/f" means I did not find a reliable figure.

| Family | Evidence type and sample | Return | Vol | Sharpe | Max DD | Source and tag |
|---|---|---|---|---|---|---|
| **Bot composite** | BT, in-sample, 2020-26 | 14.0% | n/f here | 1.13 | -12.3% | Project memory (user-supplied) |
| **SPY** same window | Realised, 2020-26 | 16% (16.3% [L]) | 15.6% [L] | ~0.98 | -24.5% (-23.9% month-end [L]) | User figures; [L] |
| **(a) US equities, long run** | Realised, 1900-2025 | 9.8% nominal, 6.6% real | n/f | n/f | n/f | [UBS Yearbook 2026 summary, chart p.7](https://www.ubs.com/content/dam/assets/wm/static/cio/documents/giry2026-summary-public.pdf) [P] |
| **(a) S&P 500** | Realised, 1928-2025 | 10.02% geometric, 11.86% arithmetic | 19.4% (annual-return SD, [L] from table) | n/f | n/f | [Damodaran](https://pages.stern.nyu.edu/~adamodar/New_Home_Page/datafile/histretSP.html) [P] |
| **(a) Forward-looking US large cap** | Forecast, late 2025 | JPM 6.7% (10-15y); Vanguard 5.2% (10y), or "4-5%" (5-10y) | JPM matrix lists 16.47, unlabelled | n/a | n/a | [Morningstar roundup](https://www.morningstar.com/markets/experts-forecast-stock-bond-returns-2026-edition) (page blocked, search extract) [S]; [JPM matrix](https://am.jpmorgan.com/content/dam/jpm-am-aem/global/en/insights/ltcma-2026-us-matrix_usd.pdf) [S]; [Vanguard outlook coverage](https://bucksco.today/2025/12/vanguard-economic-and-market-outlook/) [S] |
| **(b) Faber GTAA, original** | BT, 1972-2005 | 11.7% | n/f | 0.81 | -9.5% | As cited by [Concretum](https://concretumgroup.substack.com/p/global-tactical-asset-allocation) [S] |
| **(b) Faber GTAA, post-publication** | OOS, Jan 2006-Mar 2025 (200-day SMA, 5 assets, monthly) | **6.05%** | n/f | **0.68** | -11.7% | [Concretum](https://concretumgroup.substack.com/p/global-tactical-asset-allocation) [P for these figures]. Third-party simulation, not a live fund |
| **(b) SMA timing on US stocks only** | OOS, 1930-2012, 0.5% one-way cost | n/f | n/f | Net Sharpe about +10% vs buy-and-hold on S&P Composite; only 3 of 8 strategy-index combinations beat buy-and-hold | n/f | [CXO on Zakamulin](https://www.cxoadvisory.com/technical-trading/net-performance-of-sma-and-intrinsic-momentum-timing-strategies) [S, page read] |
| **(b) Time-series momentum, long-short futures, 67 markets** | BT, 1880-2013, net of simulated costs and hypothetical 2/20 | 14.9% gross, 11.2% net; 2000-13: 7.9% net | 9.7% | 0.77 net; 2000-13: 0.62 | n/f | [Hurst, Ooi, Pedersen, Exhibit 1](https://www.TrendFollowing.com/whitepaper/Century_Evidence_Trend_Following.pdf) [P]. Requires shorting and futures, so **not implementable** in this mandate |
| **(b) Dual momentum / GEM** | BT and OOS, 1950-73 and 2012-18 | Original spec "regressed to the median" | n/f | Not distinguishable across 1,226 specifications | Median spec lost 17.4% on average across its 5 worst drawdowns; ensemble 13.2% | [Butler thread](https://threadreaderapp.com/thread/1110908075333038081.html) [P, hypothetical results]. No independent audit of a live GEM record found |
| **(c) Industry momentum** | BT, academic | Strongest at 1 month; fades after 12 months | n/f | n/f | n/f | [Moskowitz and Grinblatt summary](https://quantpedia.com/strategies/sector-momentum-rotational-system) [S] |
| **(c) Faber relative strength** | BT, 1928-2009 | Beat benchmark in about 70% of years | n/f | n/f | Trend hedge reduced vol and DD | [Quantpedia](https://quantpedia.com/strategies/sector-momentum-rotational-system) [S] |
| **(c) Simple top-3-of-9 sector ETFs, 6-month momentum** | [L], 2021-26, no costs, cash at 0% | 9.7%; with absolute filter **5.9%**; equal-weight 9 sectors 14.2%; SPY 15.1% | 15.4% / 13.2% / 13.8% / 15.3% | 0.68 / 0.50 / 1.03 / 1.00 (rf=0) | -12.7% / -17.8% / -15.8% / -23.9% | [L]. A deliberately simple spec, **not** the bot's sleeve |
| **(d) RSI(2) on SPY** | BT, vendor, 2009-17: 62 trades, about 97% winners. BT, 1993-present: about 9% CAGR, 28% time in market | ~9% | n/f | n/f | about -34% | [Connors Research](https://tradingmarkets.com/?p=1593757) [S, vendor]; [Pulse on Quantified Strategies](https://www.pulse.bot/stock-trading/blogs/rsi-2-strategy-explained-larry-connors-2-period-rsi-trading-rules-c24def76-2466-424f-84fa-6cdac590eab2) [S]. Weak sources |
| **(d) Academic reversal** | BT, long-short | Lehmann about 1.2% per week gross, largest in small caps | n/f | n/f | n/f | [Thesis summary](https://open.uct.ac.za/items/5c695c51-cb1a-4040-9379-204c68ab54a9) [S] |
| **(e) Smart-beta indexes, pre vs post ETF launch** | **LIVE vs BT**, US ETFs listed 2000-2018 | +2.77%/yr vs market pre-listing; **-0.44%/yr** CAPM alpha post-listing; gap 3.22%/yr, t=4.63 | n/f | n/f | n/f | [Huang, Song, Xiang, JFQA 2024](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/smart-beta-mirage/35CA1CEA091A485DDA960BB2D9930BC9) [S, abstract extract] |
| **(e) BAB** | BT, US from 1926, long-short and levered | n/f | n/f | 0.78 | n/f | [Alpha Architect](https://alphaarchitect.com/betting-against-beta-new-insights/) [S]; contested by [Novy-Marx and Velikov](https://mysimon.rochester.edu/novy-marx/research/BABAB.pdf) [S] |
| **(e) QMJ** | BT, US and 24 countries, long-short | "Significant risk-adjusted returns" | n/f | n/f | n/f | [Asness, Frazzini, Pedersen](https://research-api.cbs.dk/ws/portalfiles/portal/60211462/lasse_heje_pedersen_et_al_quality_minus_junk_publishersversion.pdf) [S] |
| **(e) Factor ETFs, 10y** | LIVE, mixed dates | MTUM 14.3-17.3%; USMV about 9.75%; S&P 500 12.29% (Apr 2026) | n/f | n/f | n/f | Low quality, snapshots do not reconcile: [Trefis](https://www.trefis.com/data/etfs/MTUM), [PortfoliosLab](https://portfolioslab.com/tools/stock-comparison/USMV/MTUM) [S]. Use only as "dispersion is wide" |
| **(f) Vol-managed market** | OOS, real-time | n/a | n/a | **0.42 vs 0.46** unmanaged; CER 1.56% vs 1.75%/yr | n/f | [Cederburg et al. 2020, p.13](https://www.lehigh.edu/~xuy219/research/COWY.pdf) [P] |
| **(f) Vol-targeted US equity** | BT | n/a | Targeted | 0.40 to about 0.48-0.51 | Tail events reduced | [Harvey et al. 2018 via Bluerating](https://www.bluerating.com/mercati/141117/volatility-targeting-improves-risk-adjusted-returns), [Quantpedia](https://quantpedia.com/the-impact-of-volatility-targeting-on-equities-bonds-commodities-and-currencies) [S] |
| **(g) Risk parity** | LIVE 2022 | RPAR over -22%; All Weather -22%; funds lagged global 60/40 every year since 2019 | n/f | BT 0.70 vs 0.59 from 1987 (source quality low) | About -24% (All Weather, Oct 2022) | [Fortune](https://fortune.com/2024/04/23/lackluster-returns-ray-dalio-investing-strategy-investors-pull-billions/) [S]; [RPAR forensics](https://markhendricks.github.io/finm-portfolio/discussions/11.13.%20Fund%20Forensics%20-%20Risk%20Parity%20%28RPAR%29_copy.html) [S] |
| **(g) 60/40** | Realised, 1926-2020 | n/f | 11% (1880-2013 per Hurst) | 0.38 (1880-2013) | -62% worst (risk parity close to that; factor-based -44%; dynamic trend rule -26%) | [Hurst et al.](https://www.TrendFollowing.com/whitepaper/Century_Evidence_Trend_Following.pdf) [P]; [Samonov and Sorokina via Quant Investing](https://www.quant-investing.com/blog/truths-about-stop-losses-that-nobody-wants-to-believe) [S] |

**Family-level evidence and conflicts**

*Backtest-to-live decay (applies to every row):*
- 215 bank alternative-beta strategies: median Sharpe 1.20 in backtest vs 0.31 live, a 73% decline; 2005-2015 live period. Only 18 of 215 matched their backtest and about 30% were negative live. Sources disagree on 15 vs 17 banks — [Alpha Architect](https://alphaarchitect.com/beware-of-backtest-overfitting/), [CXO](https://www.cxoadvisory.com/big-ideas/live-performance-of-alternative-beta-products/) [S].
- Specialised ETFs lose about 30% risk-adjusted over their first 5 years — [Ben-David et al.](https://sfi.ch/en/publications/competition-for-attention-in-the-etf-space) [S]. The published paper's date is reported as 2023.
- Anomaly replication: Hou, Xue and Zhang report about 35% replicating, vs 98% in another study under looser standards; the gap is methodological — [Factor Zoo summary](https://digital-ai-finance.github.io/Applied-Machine-Learning-in-Empirical-Finance/factor-zoo.html) [S]. Across 72 published strategies, Sharpe ratios fall by about half after publication, and each later publication year adds about 5 points to the decay — [Falck, Rej, Thesmar 2021](https://arxiv.org/pdf/2105.01380) [P].
- Conflict: [Baltussen et al. 2021](https://econpapers.repec.org/RePEc:eee:jfinec:v:142:y:2021:i:3:p:1128-1154) find "limited out-of-sample decay" over 217 years, but for equity-index, bond, currency and commodity factors, not single securities [S].

*(b) Trend:*
- Moskowitz, Ooi and Pedersen find significant TSMOM across 58 futures, 1-12 month persistence with later partial reversal — [abstract](https://econpapers.repec.org/RePEc:eee:jfinec:v:104:y:2012:i:2:p:228-250) [P].
- Conflict: Huang et al. (JFE 2020) find "little evidence" asset by asset, and that performance is virtually the same as a strategy based on historical average returns — [EconPapers](https://econpapers.repec.org/RePEc:eee:jfinec:v:135:y:2020:i:3:p:774-794) [S].
- Hurst et al. show that even at an assumed future Sharpe of 0.4, 20% trend in a 60/40 left returns unchanged, cut vol from 11% to 9% and raised Sharpe from 0.38 to 0.46 (1880-2013, hypothetical) — [paper](https://www.TrendFollowing.com/whitepaper/Century_Evidence_Trend_Following.pdf) [P].
- Zakamulin: outperformance is very uneven and over short-to-medium horizons a moving-average strategy is more likely to underperform than outperform — [paper](https://core.ac.uk/download/225890416.pdf) [S].

*(c) Sector rotation:*
- Supportive: a sector-ETF study says momentum can be captured with reduced turnover and cost — [Quantpedia, citing Andreu et al.](https://quantpedia.com/strategies/sector-momentum-rotational-system) [S].
- Conflict: Du, Denning and Zhao (2014) and Tse (2015) reportedly find no sector-ETF momentum post-2000. I saw this only through a search extract of a thesis and could not open the document (candidates: [one](https://core.ac.uk/download/363989861.pdf), [two](https://core.ac.uk/download/275589701.pdf), [three](https://core.ac.uk/download/326729452.pdf)). Verify before quoting.
- Sectors are correlated: average pairwise monthly correlation 0.51; XLK and XLY to SPY 0.89 and 0.86 [L]. The top-3 sleeve replaced about a third of its names per month [L].

*(d) Mean reversion:*
- Nagel: reversal returns proxy for liquidity provision, are strongly time-varying and predictable with the VIX. Industry-portfolio reversal does **not** yield high returns unconditionally, only when VIX is high — [NBER](https://nber.org/papers/w17653), [EconPapers](https://econpapers.repec.org/RePEc:cpr:ceprdp:8775) [S].
- Medhat and Schmeling: reversal appears in **low**-turnover stocks; **high**-turnover stocks show short-term continuation — [CEPR DP15857](https://repec.cepr.org/repec/cpr/ceprdp/DP15857.pdf) [S].
- Khandani and Lo: a simple contrarian strategy's average daily return fell steadily 1995-2007; leverage needed to hold returns rose about 4.5x from 1998 to 2007; small caps offered the greatest returns before costs — [CXO](https://www.cxoadvisory.com/mutual-hedge-funds/no-fire-exit-at-the-overcrowded-hedge-fund-party) [S].
- Lo and MacKinlay: up to 50% of contrarian profit may come from lead-lag effects rather than overreaction; Conrad et al. (1997) report costs all but eliminate short-run contrarian profit — [IJBS paper](https://www.ijbs.unimas.my/repository/pdf/Vol14No3paper11.pdf) [S].
- Conflict: residual reversal reportedly earns over 8%/yr net — [Robeco](https://robeco.com/en-me/insights/2011/11/short-term-residual-reversal) [S], but Robeco is an interested party, and the strategy is long-short and data-intensive.
- Connors' 1995-2007 results are hypothetical, ignore costs, and apparently lack data-mining correction, OOS tests and subperiod analysis. He also recommends avoiding stops — [CXO review](https://www.cxoadvisory.com/technical-trading/a-few-notes-on-short-term-trading-strategies-that-work/) [S, page read].
- End-of-day reversal is an intraday effect, so unusable on daily bars — [Baltussen, Da, Soebhag](https://www3.nd.edu/~zda/EOD.pdf) [S].

*(e) Factors:*
- Value and momentum correlation averages about -0.49 within asset classes, mostly long-short — [Asness et al. summary](https://www.etf.com/sections/index-investor-corner/swedroe-close-look-value-momentum) [S]; [abstract](https://econpapers.repec.org/RePEc:bla:jfinan:v:68:y:2013:i:3:p:929-985) [S].
- Almost half of the momentum premium is on the long side — [Fact, Fiction and Momentum](https://www.traders.lt/datas/users/20704-fact_fr_momentum.pdf) [S].
- Conflict on momentum after costs: Frazzini, Israel and Moskowitz say size, value and momentum survive at substantial size; Lesmond et al. find none; Patton and Weller find typical funds earn no return to momentum — [Patton and Weller](https://public.econ.duke.edu/~ap172/Patton_Weller_MF_28nov18.pdf) [S].
- Momentum crashes: up to -77% monthly for raw long-short, about -25% to -28% when risk-managed — [summary](https://alphaarchitect.com/avoiding-momentum-crashes/) [S]. Dynamic scaling more than doubled Sharpe in 1927-2013 BT — [Daniel and Moskowitz summary](https://www.etf.com/sections/index-investor-corner/swedroe-downside-momentum) [S]. Those are long-short figures.

*(f) Vol targeting:*
- Vol-managed had higher gross Sharpe in only 53 of 103 strategies, 8 significantly. In-sample spanning alphas are real but not implementable in real time — [Cederburg et al.](https://www.lehigh.edu/~xuy219/research/COWY.pdf) [P abstract and p.13]; [EconPapers](https://econpapers.repec.org/RePEc:eee:jfinec:v:138:y:2020:i:1:p:95-117) [S].
- Conflict: [DeMiguel et al., JF 2024](https://lbsresearch.london.edu/id/eprint/3716) argue a conditional multifactor version holds up; Barroso and Detzel reportedly show costs erode the gains — [Martin-Utrera slides](https://wp.lancs.ac.uk/fofi2022/files/2022/08/FoFI-2022-076-Alberto-Martin-Utrera.pdf) [S].

*Turnover and costs:*
- Anomalies with one-sided monthly turnover under 50% mostly keep significant net spreads when designed to limit costs; few higher-turnover ones do. Buy/hold spreads are the most effective simple mitigation — [Novy-Marx and Velikov](https://www.nber.org/papers/w20721.pdf) [S].
- Costs matter even at index level: Zakamulin assumed 0.5% one-way for stock indexes — [CXO](https://www.cxoadvisory.com/technical-trading/net-performance-of-sma-and-intrinsic-momentum-timing-strategies) [S]. For liquid ETFs today this is likely conservative (my inference).

*Tax and PDT:*
- Assets held one year or less are taxed as ordinary income; longer holds get 0/15/20% rates (2025 thresholds on the page) — [IRS Topic 409](https://www.irs.gov/taxtopics/tc409) [P].
- Wash-sale rules exist in [IRS Publication 550](https://www.irs.gov/publications/p550); I confirmed the section heading only.
- The SEC approved FINRA's elimination of the PDT designation and $25,000 minimum in April 2026, effective June 4, 2026, with phase-in possible through Oct 20, 2027 — [King & Spalding](https://www.kslaw.com/insights/articles/finra-adopts-sweeping-changes-to-margin-requirements-for-day-trading), [Schwab](https://advisorservices.schwab.com/story/sec-approves-scrapping-25000-day-trader-minimum) [S]. Alpaca says the replacement intraday margin framework is live — [Alpaca](https://alpaca.markets/blog/finra-retires-the-pdt-rule-introducing-alpacas-new-intraday-margin-framework/) [S]. Sources split on April 14 vs 15.

**Local check on the 10-month SMA in the bot's own window [L]:**
- SPY buy-and-hold 13.2% vs SMA 6.2% (cash 0%) or 6.8% (cash 2.7%), over the same 63 months.
- Max DD -23.9% vs -21% to -23%. Out of market 13 of 63 months, with 13 switches.
- In this window the rule cost about half the return with almost no month-end drawdown benefit. Six years with sharp V-recoveries is one unfavourable sample; it does not overturn the long-run evidence.

### Inferences

**Table 2: implementation fit (my judgement unless cited above).**

| Family | Turnover | Cost sensitivity | Capacity at $100k | Tax drag (taxable) | Complexity | Worth adopting? |
|---|---|---|---|---|---|---|
| (a) Index | About zero | None | Unlimited | Lowest, deferred | Minimal | **Yes, the default and the benchmark** |
| (b) 10-month SMA / 200-day, monthly | About 2-4 round trips a year (13 switches in 5y [L]) | Low | Unlimited | Moderate; realises short and long gains | Very low | **Optional, only as a drawdown tool.** Expect lower return in bull markets. Do not adopt it to reach 14% |
| (b) Dual momentum | Low | Low | Unlimited | Moderate | Low | No special edge over any reasonable lookback; if used, ensemble lookbacks |
| (b) Futures TSMOM | High | Moderate | Fine | Different regime | High | Out of mandate |
| (c) Sector rotation | About 33% names per month [L] | Moderate | Unlimited | High, short-term | Low | **Not on current evidence.** Equal-weight beat it in my simple test and post-2000 ETF evidence is contested |
| (d) MR on large caps/ETFs | High | **Very high** | Fine | Worst: all short-term | Moderate | **Weakest case.** Keep only as a small, pre-registered experiment |
| (e) Long-only factor ETF | Fund-level | Low to you | Unlimited | Low, ETF wrapper | Low | **Reasonable small tilt** with expected excess near zero to modest; mainly a diversifier against single-factor drought |
| (e) DIY stock momentum | High if under 3 months | High | Fine, 10-30 names | High | Moderate | Only monthly rebalanced and without tight exits; this is closest to the bot's real edge candidate |
| (f) Vol targeting | Moderate | Moderate | Fine | Moderate | Low | **Risk tool, not alpha.** Coarse scaling is defensible; do not count on a Sharpe gain |
| (g) Risk parity | Moderate | Low | Levered ETFs only | Moderate | Moderate | No; needs leverage and failed its 2022 test |
| (g) 60/40 or 70/30 | Annual | None | Unlimited | Low | Minimal | **Yes if low drawdown is the real goal,** but it will not target 14% |

- **Fair comparison to SPY.** Composite Max DD is about half of SPY's. A 50% SPY / 50% cash mix would have had a similar drawdown and returned about 9.5% (assuming 2.7% cash; my arithmetic). So on the backtest the composite shows about 4-5 points of in-sample excess at equal drawdown. That is why it is not trivially dominated, and also why that excess is what needs live validation.
- **Reasons to distrust the excess.** (1) The window starts 2020-07-27, so it excludes the Feb-Mar 2020 crash. (2) The universe is a hard-coded list of present-day large caps in `Config.symbols()` (NVDA, CRWD, etc.), not a point-in-time index membership, which implies survivorship and hindsight bias. (3) Exit parameters are described in `config/settings.py` as "validated by A/B backtest on the 2020-2026 window", so they are tuned in-sample. (4) No trial count has been recorded for a deflated Sharpe.
- **The absolute sector filter:** project memory records it as validated on the composite, whereas it hurt in my simple top-3 test (5.9% vs 9.7%, with cash at 0%, which penalises it somewhat). Specs differ, so this is not a contradiction, but on 5.5 years neither result is strong. Likely mechanism: with sector correlations this high, 6-month absolute signals turn negative late and re-enter after sharp rebounds.
- **Tax example (assumes 24% marginal rate on short-term gains):** a 14% all-short-term return nets about 10.6%; an index with little turnover keeps most gains deferred. The active design therefore needs roughly 3 points more pre-tax just to tie. Not applicable in a paper account or tax-advantaged account. A 45-day max hold makes nearly all momentum gains short-term.
- **PDT no longer matters** for this design: it did not bind at $100k and is now removed. It should not drive any choice.
- **Capacity is not a constraint** at $100k; a retail account's real constraints are costs, tax and estimation error.

### Gaps
- Full-text Sharpe and DD tables for Faber's 2018 JPM revisit, QMJ, BAB, MOP, and Lehmann and Lo-MacKinlay; numerous pages returned 403 or 429, and retries did not help.
- URL attribution caveat: search tools returned summaries without always mapping each claim to a link. These are the least certain mappings, because I could not open the page to confirm: Zakamulin "uneven outperformance" and "80% of intervals" (core.ac.uk), Lo-MacKinlay and Conrad et al. (IJBS, connection refused), momentum crash figures (Alpha Architect, 403). Check before quoting.
- No audited live track record for GEM or RSI(2), and no peer-reviewed OOS study of RSI(2) with multiple-testing correction.
- No consistent same-date 10-year total-return table for factor ETFs. AQR AMOMX live record not found.
- Sector absolute-momentum: no rigorous published test found; only vendor claims and my simple test.
- The 2024-26 replication search was thin; the most useful recent item is Huang, Song and Xiang (2024).
- UBS long-run real return conflict: chart shows 6.6% annualised; [PWL Capital](https://parkyndoyonlarochelle.pwlcapital.com/?p=15032) reports 6.9%, described as an average rather than compound. I use 6.6%. Prospective equity-premium text from the Yearbook was not extracted.

## What does the evidence say about stop-losses and profit targets, and is a 6% stop inside normal noise?

### Takeaway
The evidence conflicts. For stocks in general, stops do not reliably raise returns and sometimes reduce risk (Lei and Li), and popular stops did not add value on the S&P 500 (Clare et al.). Han, Zhou and Zhu find that stops, including tight 5% ones, improved momentum winners in a backtest, using a monthly-reset design that differs from the bot's and with no full net-of-cost result, whereas an independent long-only test found lower drawdown but worse CAGR and Sharpe. A 6% stop, and especially the 2xATR stop actually used for all stock entries, is well inside normal noise for the bot's universe, so it will trigger often; whether that helps depends on design and is not settled. Evidence on profit targets is thin, but momentum's skew argues against capping winners.

### Cited Findings
- **Kaminski and Lo (2014):** a framework showing stop-losses' effect depends on the return process. Under a random walk a simple 0/1 rule lowers expected return; with momentum it can add value; at longer sampling frequencies some policies raise expected return while substantially reducing volatility — [abstract](https://econpapers.repec.org/RePEc:eee:finmar:v:18:y:2014:i:c:p:234-254) [P]; [working-paper summary](https://econpapers.repec.org/RePEc:hhs:sifrwp:0063) [S]. Tested at **asset-class** level: US equities into long-term bonds, 1950-2004, 10% stop, per [Quant Investing](https://www.quant-investing.com/blog/truths-about-stop-losses-that-nobody-wants-to-believe) [S]. The [MIT full text](https://dspace.mit.edu/handle/1721.1/114876) was rate-limited.
- **Han, Zhou and Zhu (Oct 2014 working paper, full text read) [P]:** this is the strongest evidence **against** the "tight stops hurt" view, so it needs care. All from the [working paper](https://forum.valuepickr.com/uploads/short-url/pZjwmAYhGmHwiZhz9LPbZW5yR6r.pdf), Tables 1, 2, 10; BT, 1926-2013, 6-month formation, monthly decile portfolios, excess returns.
  - **Method:** applied stock by stock; level measured from the **last month-end close** (it resets monthly; it is neither entry-based nor trailing); checked with daily open and close prices only; proceeds go to T-bills for the rest of the month; the stock can rejoin next month. Filled at the stop level, or at the open on a gap. July 1962 to June 1992 uses closes only because opens are missing.
  - **Long-short:** worst month -49.79% to -11.36% (EW); -64.97% to -23.28% (VW). EW mean 0.99% to 1.69% a month, monthly Sharpe 0.165 to 0.369.
  - **Winners leg only (the relevant one for long-only), monthly figures:**

  | Winners decile | EW mean | EW Sharpe | EW worst month | VW mean | VW Sharpe | VW worst month |
  |---|---|---|---|---|---|---|
  | No stop | 1.24% | 0.160 | -33.06% | 1.03% | 0.143 | -33.60% |
  | 15% stop | 1.05% | 0.156 | -16.82% | 0.84% | 0.127 | -25.71% |
  | 10% stop | 1.27% | 0.211 | -12.87% | 1.03% | 0.172 | -22.25% |
  | 5% stop | 1.53% | 0.319 | -8.48% | 1.29% | 0.261 | -18.68% |

  - **Subperiods, 10% stop, EW winners, monthly Sharpe:** 1926-62 0.160 to 0.165; 1962-92 0.159 to 0.250; 1992-2011 0.163 to 0.244 (mean 1.36% to 1.60%).
  - The authors say loss reduction appears to come mainly from the losers portfolio. They estimate return rises about 70% while transactions rise only 40%, but do not report full net-of-cost returns from what I read.
  - Summary versions differ (1926-2011: 1.01% to 1.73%, Sharpe 0.371, per [Quant Investing](https://www.quant-investing.com/blog/truths-about-stop-losses-that-nobody-wants-to-believe) [S]). Use the 2013 figures above.
- **Direct conflict on HZZ for long-only:** Alpha Architect's own test reports the simple long-only portfolio did better on CAGR and Sharpe, while 5% and 10% stop versions had lower drawdowns and higher Sortino ratios. It concludes stops can help drawdowns but add trading, expense and lower performance — [Alpha Architect 2016](https://alphaarchitect.com/taming-the-momentum-roller-coaster-fact-or-fiction/) [S, search extract; page itself 403]. CXO adds that frictions for stocks in stop-loss conditions may be very high, that success may depend on fitting a handful of crashes, and that reliable stop execution may not have been available across the sample — [CXO](https://www.cxoadvisory.com/technical-trading/stop-losses-to-avoid-stock-momentum-crashes/) [S].
- **Lei and Li (2009):** NYSE/AMEX, 1970-2005, random buy dates, stops of **5, 10 and 20 daily standard deviations**, 3-12 month holds. Returns statistically indistinguishable from buy-and-hold; trailing stops tended to reduce risk over the full sample; fixed stops only in the 1970s and 1990s. In simulation neither changed returns, and risk reduction was not reliable — [abstract](https://openjournals.libs.uga.edu/fsr/article/view/4933) [P]; [CXO](https://www.cxoadvisory.com/technical-trading/using-trailing-stop-losses-to-reduce-risk) [S, page read].
- **Clare et al. (2013):** S&P 500; popular trailing and purchase-cost stops did not add value; monthly decision rules beat more frequent ones, attributed to overtrading — [City Research Online](https://openaccess.city.ac.uk/id/eprint/17842), [Alpha Architect](https://alphaarchitect.com/trend-following-the-sp-500-some-practical-advice/) [S].
- **Snorrason and Yusupov (2009):** small sample, OMX Stockholm 30, 1998-2009. Trailing 5% cumulative -8.14%; trailing 15% +73.91% (best); fixed 10% +57.10% (best fixed) — [Quant Investing](https://www.quant-investing.com/blog/truths-about-stop-losses-that-nobody-wants-to-believe) [S]. Non-US, one sample, but the shape matches: tight trailing stops were worst.
- **Profit targets:** no peer-reviewed test of take-profit rules on momentum found. Practitioner backtests say partial profit-taking cut return while lowering drawdown — [Enlightened Stock Trading](https://enlightenedstocktrading.com/trend-following-profit-targets-do-they-work) [S, weak].
- **Skew:** 86 stocks accounted for $16tn, half of US market wealth creation, over about 90 years — [Bessembinder summary](https://news.wpcarey.asu.edu/20180917-do-stocks-outperform-treasury-bills) [S]. That is about long horizons, not exit rules.
- **Disposition effect:** retail investors prefer realising winners over losers, and it lowers after-tax returns — [Odean 1998](https://faculty.haas.berkeley.edu/odean/papers/disposition/disposition.html) [S].

**Local noise measurement [L]** (63 stocks, 2020-26). Entry every 5th day at the close regardless of signal; "hit" means the daily low touched the level within the window:

| Stop level | 10 days | 20 days | 45 days |
|---|---|---|---|
| 2 x ATR(14) (median 4.6% of price) | 33.8% | 47.9% | 61.5% |
| 3 x ATR | 18.1% | 31.6% | 47.1% |
| 4 x ATR | 9.3% | 19.9% | 35.0% |
| Fixed 6% | 24.7% | 38.4% | 52.9% |
| Fixed 10% | 9.1% | 18.5% | 32.7% |
| Fixed 15% | 3.0% | 7.5% | 17.2% |

- Median stock: ATR 2.3% of price; daily SD 1.9%; annual vol 30%. A fixed 6% stop is about 2.6 ATR. Only 16% of stocks have 2xATR above 6%.
- SPY: ATR 1.2%; a 6% stop is about 5.2 ATR, and is hit 13.4% of the time within 20 days. Median sector/index ETF: 19.3%.
- Among median-stock 6% breaches, about 20% closed above entry 20 days later. So most breaches did not recover in the window. Stops are not simply noise-triggered mistakes; they are frequent, costly in turnover, and of ambiguous value.

### Inferences
- **Yes, 6% is inside noise for single stocks and outside it for SPY.** In a sample of winners with a strong upward drift, a random entry still touches -6% more than half the time within 45 days. This sample is biased toward survivors, so real-world rates would be no better.
- **6% is tighter than anything Lei and Li tested.** 5 daily SD for a 1.9%-daily-vol stock is about 9.5%, 6% is about 3 SD.
- **Percentage vs ATR:** ATR scales to each stock, which is more defensible than a flat 6% across names ranging from defensive stocks to TSLA. 2xATR is the tightest row in the table. Code check: `strategy/executor.py` lines 148-159 place a 2xATR bracket stop on every stock entry, momentum and mean reversion alike, so this does apply live. The flat 6% is only the default for adopted positions without a stop (`RECOVERED_STOP_PCT`). 3-4 x ATR or 10-15% is the region with lower noise, but lower noise is not the same as higher return (see next point). I have not tested wider stops on this data; **this needs an A/B on out-of-sample data, not a change based on this note.**
- **Trailing stops:** the only reasonably consistent stock-level benefit is modest risk reduction, for wide settings. Tight trailing stops performed worst. The bot's 10% momentum trail is at the tight end for 30% vol stocks.
- **Profit target and max hold on momentum:** a 20% cap and 45-day max hold (`MOM_TAKE_PROFIT_PCT`, `MOM_MAX_HOLD_DAYS`) sit awkwardly with momentum evidence, where persistence runs 1-12 months and the academic spec rebalances monthly. Mechanically they also truncate the right tail that skew evidence says drives returns. This is reasoning from adjacent evidence, not a direct test. The tuning on the same window may simply reflect that window.
- **HZZ is a real counter-argument, not something to dismiss.** Its winners-only results show stops helping, with 5% best, in all three subperiods tested at 10%. Reasons not to transfer it directly to the bot: (1) the stop level resets to each month-end close and a stopped stock can re-enter next month, whereas the bot's stop is fixed from entry and, with a 45-day max hold, is much closer to a one-way exit; (2) the universe is all CRSP stocks with 6-month deciles, not 63 large caps, and the VW results are weaker than the EW ones; (3) fills at the exact stop with no slippage, and no full net-of-cost returns seen; (4) the pattern is not monotonic (15% is worse than no stop on Sharpe, 5% is much better), which is odd; (5) the one independent long-only test I found, Alpha Architect's, gets the opposite on CAGR and Sharpe while agreeing on lower drawdown. The best-supported reading across both is **stops reduce drawdown; the return effect is disputed and likely cost-dependent.** If anything it motivates **testing a month-reset stop on a monthly-rebalanced momentum sleeve**, rather than supporting or condemning the current one. Kaminski-Lo is a different setting again, moving a whole asset class to bonds.
- **MR with a stop** is conceptually self-contradictory if the entry thesis is that lower prices raise expected return; Connors' own rule set says to avoid stops. A time stop is the natural exit.

### Gaps
- Could not read Kaminski-Lo's full text (MIT returned 429 again on retry). The Alpha Architect page returned 403, so its sample, universe and numbers are unknown; I have only the search extract of its conclusions.
- No rigorous long-only large-cap study of ATR vs fixed stops found.
- My noise table is unconditional, not conditioned on the bot's actual signals. It could be rerun on real signal entries.

## What does the evidence say about regime filters, blending sleeves, and sizing at this capital level?

### Takeaway
Regime filters reduce risk more reliably than they add return, and they are prone to whipsaw over short samples. Blending helps most when sleeves really are uncorrelated, which long-only equity sleeves mostly are not. Evidence supports simple equal or vol-parity weights, hard position caps, and well under full Kelly with no leverage.

### Cited Findings
- SMA rules on the S&P gave a roughly 7-10% net Sharpe improvement in long tests, with only 2-3 of 8 combinations beating buy-and-hold — [CXO on Zakamulin](https://www.cxoadvisory.com/technical-trading/net-performance-of-sma-and-intrinsic-momentum-timing-strategies) [S]. In about 80% of exit-to-entry intervals timing rules underperformed buy-and-hold — [Zakamulin via search extract](https://core.ac.uk/download/225890416.pdf) [S].
- A 1926-2020 dynamic trend/vol rule between stocks and bonds had worst decline 26% vs 62% for 60/40 — [Quant Investing on Samonov and Sorokina](https://www.quant-investing.com/blog/truths-about-stop-losses-that-nobody-wants-to-believe) [S].
- Reversal pays when VIX is high — [Nagel](https://nber.org/papers/w17653) [S].
- Ensembling GEM specifications reduced average worst-five drawdowns from 17.4% to 13.2% with an average pairwise correlation of 0.77 — [Butler](https://threadreaderapp.com/thread/1110908075333038081.html) [P, hypothetical].
- 20% trend in 60/40 improved Sharpe 0.38 to 0.46 with returns flat — [Hurst et al.](https://www.TrendFollowing.com/whitepaper/Century_Evidence_Trend_Following.pdf) [P, hypothetical, long-short futures].
- DeMiguel, Garlappi and Uppal: across 14 models and seven datasets, none consistently beat 1/N on Sharpe, CER or turnover. With US-calibrated parameters, the estimation window needed for sample mean-variance to beat 1/N is about 3,000 months for 25 assets and about 6,000 for 50 — [RFS abstract](https://ideas.repec.org/a/oup/rfinst/v22y2009i5p1915-1953.html), [LBS](https://london.edu/faculty-and-research/academic-research/o/optimal-versus-naive-diversification-how-inefficient-is-the-1n-portfolio-strategy-p7805) [S].
- Fractional Kelly can moderate estimation error; full Kelly bets can be very large and risky; overbetting has caused real-world disasters — [MacLean, Thorp, Ziemba](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf) [S, excerpts]. Practitioner drawdown tables for half-Kelly are unsourced and excluded.

### Inferences
- **The 20% realised-vol guard (`VIX_THRESHOLD`) conflicts with the MR sleeve's rationale.** Code check: `entry_budget()` in `strategy/executor.py` (line 121) blocks all stock entries through `execute_best`, for any strategy tag, when SPY 15-day realised vol exceeds 0.20. That shuts MR off exactly when Nagel finds reversal pays best. It may still be sensible for momentum. The literature is on long-short reversal, so this is a reason to test, not proof the guard is wrong.
- **Blending at $100k:** cost of diversification is low since commissions are near zero, but the benefit is smaller than the literature implies. The strong diversification figures (value/momentum at -0.49, trend and stocks at about 0) are long-short. Long-only sleeves all carry equity beta; momentum, MR and sector sleeves in the same large caps will correlate strongly in sell-offs. **Measure realised sleeve correlations in `backtest/engine.py` output rather than assuming.** Three sleeves also triple the parameter surface and the overfitting risk that Suhonen links to complexity (over 30% more haircut for the most complex strategies, [Alpha Architect](https://alphaarchitect.com/beware-of-backtest-overfitting/) [S]).
- **Kelly math (my arithmetic):** f* = excess return / variance. For an index at 5% excess and 16% vol, f* is about 1.95, half-Kelly about 1.0, which argues for unlevered index exposure and nothing more. Uncertainty dominates: a Sharpe estimated at 0.5 with a standard error of 0.4 (six years) spans f* from about 0.6 to over 5.
- **Justified sizing:** equal weight or inverse-vol, no optimiser. A 5-10% single-name cap, which matches the current design: `MAX_POSITION_SIZE` is 10% and `_pyramid` now raises an error, so pyramiding is disabled despite the settings still being present. At most 3-5% in very high-vol names, or scale by inverse ATR. Zero leverage. One portfolio-level drawdown brake rather than many stock-level triggers.
- **Note on the risk budget:** `MAX_RISK_PER_TRADE` is 2% and the stop distance for a median stock is about 4.6%, implying about a 43% position before the cap. So the 10% cap, not the 2% risk rule, sets size for most names, and actual risk to the stop is about 0.5% of equity per position. The stated 2% is not what the book runs (my arithmetic from `strategy/sizer.py` and `budget.permits`; I read only the start of the sizer).

### Gaps
- No direct peer-reviewed study on sleeve blending at retail scale. No Thorp text on half-Kelly under estimation error was read in full.
- DeMiguel multifactor trading-cost netting not retrieved. [Search did not surface it.]

## What do retail traders' and active managers' results show, and how long until skill is distinguishable from noise?

### Takeaway
Base rates are poor at every level: retail traders, day traders, professional funds and backtest-selected algorithms. A Sharpe of 0.5 needs 11-16 years to reject zero, and beating SPY by a small margin may be undetectable within an investing lifetime. One or even three paper-trading years will not settle it.

### Cited Findings
- **Barber and Odean (2000):** among 66,465 households, 1991-96, the most active earned 11.4% vs 17.9% for the market — [Journal of Finance](https://ideas.repec.org/a/bla/jfinan/v55y2000i2p773-806.html) [S abstract].
- **Taiwan:** day traders' aggregate net performance negative in each of 15 years; under 1% can predictably and reliably earn positive net abnormal returns — [Barber et al., JFM 2014](https://ideas.repec.org/a/eee/finmar/v18y2014icp1-24.html); [working paper](https://faculty.haas.berkeley.edu/odean/papers/day%20traders/Day%20Trading%20Skill%20110523.pdf) [S].
- **Brazil:** among those who persisted 300+ days in equity futures day trading, 2013-15, 97% lost and 0.4% earned more than a bank teller; no evidence of learning — [Chague et al.](https://econpapers.repec.org/RePEc:spa:wpaper:2019wpecon47) [S abstract].
- **SPIVA to mid-2025, absolute return:** All Large-Cap funds underperforming S&P 500: 10y 85.98%, 15y 88.29%, 20y 91.03%. All Domestic 20y 93.81%. Risk-adjusted Large-Cap 15y 98.16% — [SPIVA Mid-Year 2025, Reports 1a and 1b](https://d1e00ek4ebabms.cloudfront.net/production/uploaded-files/spiva-us-mid-year-2025-bc7a7f61-4b27-48b0-b20a-856cc87521d0.pdf) [P].
- **SPIVA year-end 2025:** 79% of large-cap underperformed in 2025 — [InvestmentNews](https://investmentnews.com/equities/active-managers-stumble-again-in-2025-as-large-caps-dominate/265541) [S, page read]. 20y to end-2025: All Domestic 95.0%, 97.7% risk-adjusted; 47.3% survived — [Swedroe](https://larryswedroe.substack.com/p/active-managements-persistent-failure-e2e) [S, page read]. Persistence is weak; 29% of top-quartile large-cap funds in 2023 stayed in the top quartile for two more years — [SPIVA persistence](https://www.spglobal.com/spdji/en/spiva/article/us-persistence-scorecard/) [S].
- **Investor gap:** about 1.2 points/yr over the 10 years to 2024, 1.2 for sector equity funds, 1.6 for alternatives, 0.4 for US equity — [Morningstar](https://www.morningstar.com/business/insights/research/mind-the-gap-2025) [S].
- **Quantopian:** 888 algos with at least 6 months OOS; backtest vs OOS Sharpe R² under 0.025; more backtesting by a user went with a larger IS/OOS gap — [Quantpedia](https://quantpedia.com/quantopians-academic-paper-about-in-vs-out-of-sample-performance-of-trading-alg/) [S, page read]; [paper copy](https://c.mql5.com/forextsd/forum/208/All%20that%20Glitters%20Is%20Not%20Gold%20-%20Comparing%20Backtest%20and%20Out-of-Sample%20Performance%20on%20a%20Large%20Cohort%20o.pdf).
- **MinTRL:** Bailey and Lopez de Prado; negative skew and fat tails lengthen required track records — [Journal of Risk](https://www.risk.net/journal-risk/2223785/sharpe-ratio-efficient-frontier), [Portfolio Optimizer](https://portfoliooptimizer.io/blog/the-probabilistic-sharpe-ratio-bias-adjustment-confidence-intervals-hypothesis-testing-and-minimum-track-record-length/) [S]. Source formulas differ slightly in the kurtosis term.
- **Multiple testing:** new factors need t above 3.0 — [Harvey, Liu, Zhu](https://www.nber.org/papers/w20592) [S]. Harvey and Liu reject a flat 50% haircut as a rule: high Sharpes are penalised moderately and marginal ones heavily — [Backtesting](https://www.cmegroup.com/content/dam/cmegroup/education/files/backtesting.pdf) [S].

**Track-record maths (my calculation; t = SR x sqrt(years), normal i.i.d.):**

| True annual Sharpe | Years for t=2 | Years for t=3 | MinTRL, 95% one-sided vs SR=0, daily data, skew 0 / kurtosis 3 |
|---|---|---|---|
| 0.25 | 64 | 144 | - |
| 0.50 | 16 | 36 | 10.8 |
| 0.75 | 7.1 | 16 | 4.8 |
| 1.00 | 4 | 9 | 2.7 |
| 1.13 | 3.1 | 7 | 2.1 (2.2 with skew -0.5, kurtosis 8) |

- Composite: 1.13 x sqrt(6) gives t of about 2.8 before multiple testing, below the t=3 hurdle. Sharpe SE is about 1/sqrt(6) = 0.41, giving a rough 95% interval of 0.33 to 1.93.
- MinTRL treating a fixed hurdle: SR 1.13 vs 0.98 about 120 years; 1.0 vs 0.5 about 10.8 years; 0.75 vs 0.5 about 43 years. The precise test of a Sharpe *difference* depends on correlation to SPY, which would shorten this somewhat.
- Alpha detection: with IR 0.3, t=2 takes 44 years; with IR 0.5, 16 years. P(beating benchmark in one year) is about 62% at IR 0.3, 69% at IR 0.5, and 84% at IR 1.0 (normal approximation).

### Inferences
- Barber-Odean and day-trader evidence is about a different population (discretionary, higher turnover, often leveraged, non-US). It is a base rate about active retail activity, not a test of a daily-bar rules-based bot. Still, Quantopian and Suhonen are directly on point for systematic retail or quasi-systematic work, and those point the same way.
- A paper track record has an additional limitation: no market impact, likely optimistic fills, and the unknown legacy process recorded in project memory (`rogue-legacy-trader.md`) can contaminate attribution. Only trades attributable to the release should count.
- **Practical test design:** you cannot prove skill in a year, but you can **falsify implementation**. Compare live vs backtest over the same dates (slippage, fill rate, signal match), and set a pre-registered stop such as: if tracking vs the backtest exceeds a threshold, halt.

### Gaps
- No robust data found on systematic retail algorithmic traders specifically, beyond the Quantopian cohort. Alpaca-specific outcome data not found.
- SPIVA's year-end 2025 PDF was blocked; 10-20y large-cap figures are mid-2025.

## What is a realistic expected return, how realistic is 14% in a single year, and what would a minimum viable design look like?

### Takeaway
A realistic long-run expectation is about 5-10% nominal for a long-only, equity-heavy design, with the upper end needing historic-average markets. 14% in any one year is a plausible outcome (roughly a one-in-three to one-in-two chance) but is not something a strategy can deliver on demand, and it would be driven mainly by what the market does. The strongest default is an index core, plus at most one simple pre-registered rule, with active sleeves earning their way in.

### Cited Findings
- **Historic base rate [L, from [Damodaran's table](https://pages.stern.nyu.edu/~adamodar/New_Home_Page/datafile/histretSP.html)]:** S&P 500 total return was at least 14% in 51 of 98 calendar years, 1928-2025 (52%), and negative in 26 (26.5%). Last 50 years: 56% and 18%.
- **Forward-looking:** JPM 6.7%, Vanguard 4-5% or 5.2% — see Table 1 sources [S]. Those forecasts are not guarantees; long-run realised is 9.8-10.0% nominal.
- **Backtest haircuts:** 73% median Sharpe decline — [Suhonen et al.](https://alphaarchitect.com/beware-of-backtest-overfitting/) [S]; Smart Beta Mirage gap about 3.2%/yr — [JFQA](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/smart-beta-mirage/35CA1CEA091A485DDA960BB2D9930BC9) [S]; GTAA 11.7% to 6.05% CAGR and Sharpe 0.81 to 0.68 — [Concretum](https://concretumgroup.substack.com/p/global-tactical-asset-allocation) [S].

**Scenario arithmetic (mine; normal approximation, one-year; assumptions shown, 3.5% cash is an unverified assumption):**

| Scenario | Expected return | Vol | P(return >= 14%) |
|---|---|---|---|
| Index, forecast low-mid | 6-7% | 15-16% | 30-33% |
| Index, forecast high | 8% | 16% | 35% |
| Index, historical | 10% | 16% | 40% |
| Composite as backtested (taken at face value) | 14% | 10-12.4% | 50% |
| Composite, Sharpe halved to about 0.57 at 12% vol | about 10% | 12% | 37% |
| Composite, 73% haircut to about 0.31 at 11% vol | about 7% | 11% | 26% |
| 60/40-style or low-vol design | 7-8% | 10% | 24-27% |

### Inferences
- **Realistic range:** composite after haircuts about 7-10% pre-tax and pre-slippage, roughly equal to or below an index's expected return but with lower drawdown if the risk reduction persists. Risk reduction tends to be more durable than alpha, but the -12.3% DD excludes the 2020 crash and comes from a tuned window, so plan for -20% to -30%: long-only equity strategies generally cannot escape a sharp, correlated bear market, and gap risk is not modelled by stops.
- **14% as a one-year target:** note the paradox: a higher probability of hitting 14% comes from *more* risk (full equity exposure, with higher chance of a large loss), not better rules. A lower-vol design like the composite is *less* likely to hit it if its mean is truly lower. A one-year return target is therefore a poor objective function: it pushes toward overfitting and extra risk. Better objectives: (1) implementation fidelity to backtest, (2) excess risk-adjusted performance vs a pre-chosen benchmark over a rolling 3-5+ years, (3) a drawdown limit.
- **Case for indexing plus one simple rule:** near-zero cost and tax, no model risk, no ops burden (relevant given the rogue-process incident and pending EC2 redeploy), a high-quality benchmark that beats 85-91% of funds over 10-20 years, and any improvement is easily measured. The honest counter-case: indexing has -25% to -50% drawdowns (2022 and historic examples), and many investors abandon it at the wrong time (Morningstar gap), so a simple rule can be justified as a behavioural commitment device even if it costs some return.

**Minimum viable evidence-based design (a hypothesis to test, not advice):**
1. **Core 80-100%:** total market or S&P 500 ETF. Benchmark everything against it and against a same-drawdown SPY/cash mix.
2. **One simple rule, optional:** month-end 10-month SMA or an ensemble of 6-12-month lookbacks, applied to at most part of the core. Purpose stated in advance: drawdown control. Accept that it will lag in bull markets, as my 2020-26 check showed.
3. **Optional satellite up to 10-20%:** monthly-rebalanced long-only momentum in liquid large caps or a cheap factor ETF. No fixed take-profit. Stop design is unsettled, so A/B three variants out of sample: no stop plus a portfolio-level brake; a wide entry-based stop (roughly 3-4 x ATR); and a Han-Zhou-Zhu month-reset stop. Equal or inverse-vol weights, with a 5-10% position cap.
4. **Remove or isolate by default:** sector rotation with absolute filter and MR, until each passes a separate OOS test. If retained, run them at small size, tagged, and separately measured.
5. **Validation before any real capital:** freeze parameters; record trial counts; rerun on a point-in-time universe and across a period that includes 2020 (or longer via CRSP/Norgate-style data, since Alpaca IEX history caps at about 2020-07); run walk-forward and cost-sensitivity tests at 2x assumed slippage; paper-trade 6-12 months purely to test execution. Use a deflated or probabilistic Sharpe; no result from this will prove skill in under several years.

### Gaps
- No direct evidence on expected returns for this exact composite; ranges above are analogy-based inference, not forecasts.
- Current T-bill level not verified; 3.5% is an assumption and moves the estimates modestly.
- Whether stop or sector changes would improve the composite was not tested here; only local noise and simple-spec checks were run.
- Calculations were run from temporary session scripts that are not kept. To reproduce: month-end closes and daily lows from `data/market_data_10y.db`, no costs.
