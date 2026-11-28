# Momentum and factor evidence, and the 2025-2026 environment (notes as of 2026-10-31)

Provenance key, used because retrieval was uneven:
- **[P]** = I read the primary document's text.
- **[F]** = fetched page, extracted by a summarizing fetch tool. Not read line by line.
- **[S]** = search-result snippet or summary only, because the page was blocked or not fetched. Check before quoting in a final report. Anything marked [S] is **not independently verified**.
- **[C]** = my own calculation from a primary dataset (Ken French Data Library, CRSP through 2026-09, downloaded 2026-10-31), or my compounding of a published monthly table.

All "Inferences" are mine and are not sourced findings. The bot's holdings and trade log were not reviewed for these notes, so nothing here attributes specific bot losses.

Corrections made in the verification pass, in case an earlier copy was used:
- **Equal weight:** the earlier claim that equal weight's lead was "outdated" was wrong. RSP led the S&P 500 YTD at Oct 30 (+15.33% vs +11.69%), after trailing at Sep 30.
- **Large-cap long-side alpha:** the planning range is cut from 1.5-3.5%/yr to about 0.5-2%/yr, and IR from 0.1-0.3 to 0-0.2, based on French data.
- **Two fetch-tool arithmetic errors were caught:** ChartRow-derived "SPMO about -15% YTD" is really about +14.9%, and "IGV about -22% YTD" is really about -1.4%. Use the figures here.
- **Yahoo trailing tables** labelled 10/29 or 10/31 for MTUM and SPMO hold end-September data. Their "YTD" of 27-28% is not current.
- **AMOMX** was scheduled to merge out of existence in May 2026, so it has no 2026 record to compare.

## 1. What do the foundational and recent studies say about cross-sectional momentum (gross and net premia, large caps, breadth)?

### Takeaway
Momentum is one of the best-documented premia, and it holds in large caps (long-short 6.8%/yr gross, 1927-2013) and on the long side (about half of profits), though large-cap results have been much weaker since publication (section 2). The evidence is also for ranked, broad, diversified portfolios built on 12-month returns that skip the latest month. The bot's short-horizon SMA50/RSI/MACD score on 63 hand-picked names, holding 5-15, is a different strategy, and this literature does not validate it.

### Cited Findings
**Premium size (all simulated, long-short unless noted)**
- UMD averaged 8.3%/yr with Sharpe 0.50 over 1927-2013, versus SMB 2.9% (0.26) and HML 4.7% (0.39). The ordering is the same in the 1991-2013 out-of-sample period. Gross of costs. [P] — [Asness, Frazzini, Israel, Moskowitz 2014, "Fact, Fiction, and Momentum Investing"](https://www.Aqr.Com/-/media/AQR/Documents/Journal-Articles/JPM-Fact-Fiction-and-Momentum-Investing.pdf?sc_lang=en)
- Large versus small: momentum returned 6.8%/yr within large caps and 9.8%/yr within small caps, 1927-2013, both significant after beta adjustment. Over 1991-2013 the Sharpe was 0.24 in large caps versus 0.45 in small caps. So large-cap momentum held up, but its recent Sharpe was only 0.24 before costs. [P] — [same AQR paper](https://www.Aqr.Com/-/media/AQR/Documents/Journal-Articles/JPM-Fact-Fiction-and-Momentum-Investing.pdf?sc_lang=en)
- Long versus short: in market-adjusted terms, the long side contributed 5.5% and the short side 5.1% of a 10.6% UMD figure. AQR authors, who run momentum products, conclude long-only momentum is "quite profitable." [P] — [same paper](https://www.Aqr.Com/-/media/AQR/Documents/Journal-Articles/JPM-Fact-Fiction-and-Momentum-Investing.pdf?sc_lang=en); [Israel & Moskowitz 2013](https://econpapers.repec.org/RePEc:eee:jfinec:v:108:y:2013:i:2:p:275-301) [S] (long positions about half of momentum profits, no reliable relation to size, 1927-2011)
- Jegadeesh & Titman (2001): momentum profits continued in the 1990s, suggesting the 1993 results were not a product of data snooping. This is true out-of-sample evidence. [S, abstract] — [JF 56(2)](https://econpapers.repec.org/RePEc:bla:jfinan:v:56:y:2001:i:2:p:699-720)
- Asness, Moskowitz & Pedersen (2013): value and momentum premia are consistent across eight markets and asset classes and are negatively correlated with each other. [S, abstract] — [JF 68(3)](https://econpapers.repec.org/RePEc:bla:jfinan:v:68:y:2013:i:3:p:929-985)

**Which signal horizon**
- Novy-Marx (2012): momentum is driven primarily by performance 12 to 7 months before formation. Recent-performance strategies earn less, and the summary retrieved says this is especially so among the largest, most liquid stocks. [S, abstract] — [JFE 103(3)](https://econpapers.repec.org/RePEc:eee:jfinec:v:103:y:2012:i:3:p:429-453)
- George & Hwang (2004): nearness to the 52-week high predicts returns better than past returns and explains a large part of momentum profits, with no long-term reversal. [S, abstract] — [Journal of Finance PDF copy](https://typeset.io/pdf/the-52-week-high-and-momentum-investing-4u9j16d52p.pdf)
- Blitz, Huij & Martens (2011): ranking on residual returns reduces time-varying Fama-French exposures, with risk-adjusted profits reported at roughly double total-return momentum. [S] — [J. Empirical Finance 18(3)](https://econpapers.repec.org/RePEc:eee:empfin:v:18:y:2011:i:3:p:506-521)

**Crashes and vol scaling**
- Daniel & Moskowitz (2016): crashes are infrequent, persistent and partly forecastable. They occur in "panic" states after market declines with high volatility, and coincide with market rebounds, consistent with option-like payoffs on past losers. A dynamic strategy forecasting momentum's mean and variance roughly doubles alpha and Sharpe over the static strategy. [F] — [NBER w20439](https://www.nber.org/papers/w20439)
- Barroso & Santa-Clara (2015), sample 1927-2011: scaling by realized variance "virtually eliminates crashes" and nearly doubles Sharpe. The 0.53 to 0.97 figure is from a secondary summary. [S] — [JFE 116(1)](https://econpapers.repec.org/RePEc:eee:jfinec:v:116:y:2015:i:1:p:111-120)

**Trading costs**
- Frazzini, Israel & Moskowitz (2012 draft, "preliminary and incomplete"), using live trades from a large institutional manager, 1998-2011: UMD's expected net return was 4.34%/yr (t=8.42) at a $3.7bn implied size, using the long-run gross mean. Break-even size was $52bn US and $89bn global, while short-term reversal broke even at only $9bn US. Long-only top-decile momentum broke even at $33.5bn on their costs, versus about $2bn using the older Korajczyk-Sadka costs. Live realized price impact since July 2009 was 8bp in large-cap momentum funds. [P] — [FIM NBER conference draft](https://conference.nber.org/conf_papers/f68262/f68262.pdf)
- FIM note that their sample years (1998-2011) were "relatively poor" for UMD by historical standards. They also say older higher-cost estimates may represent the average investor's costs, and their own costs are for a large arbitrageur. [P] — [same](https://conference.nber.org/conf_papers/f68262/f68262.pdf)

**Portfolio breadth in the evidence**
- The academic top-decile and quintile portfolios cited above are built from the full listed universe (CRSP-style); for example, Falck et al. use CRSP minus penny stocks. [P] — [Falck, Rej & Thesmar 2021](https://arxiv.org/pdf/2105.01380). The Korajczyk-Sadka long-only portfolio is "the top 10% of momentum winners." [P] — [FIM](https://conference.nber.org/conf_papers/f68262/f68262.pdf)

### Inferences
**Bot design versus evidence**

| Design element | Bot | What the evidence tested | Assessment |
|---|---|---|---|
| Universe | ~63 hand-picked large caps | Full point-in-time universes | Hand-picking is a selection-bias risk: names chosen today are often past winners, which inflates backtests. Top decile of 63 is about 6 names, so ranking has little room to work. |
| Signal | SMA50, RSI, MACD, composite score | 12-1 or 6-month return rank; 12-7 window; 52-week high; residual return | Largest mismatch. The bot's indicators mainly use the most recent 1-3 months, the window Novy-Marx finds weakest. A stock can pass an SMA50/MACD test while its 12-1 return is negative. |
| Holdings | 5-15 | ~50-125 in products; much larger in academic portfolios | See section 5. |
| Weighting | Up to 10% each | Equal or cap, sometimes vol-managed | No vol scaling at position or sleeve level, unlike Barroso & Santa-Clara and Daniel & Moskowitz. Those papers scale the long-short factor, so applying them to single names is an extrapolation. |
| Target | 20% profit target | I found no test | Possibly harmful, because it truncates winners in a strategy that relies on continuation. Untested in what I retrieved, so test it in the bot's own backtest. |
| Stop | ~6% hard stop | Portfolio-level stops, see section 5 | Not evidence-backed at the single-name level, and fails on gaps. |
| Regime filter | SPY-based | Crash forecasting uses market state and factor vol | Addresses the bear-market rebound case but not a factor unwind in a rising market, see section 4. |

Concrete changes the evidence supports testing: a point-in-time universe (for example S&P 500 members at the time), ranking on 12-1 or 12-7 returns or 52-week-high proximity, 30-50+ names, and sleeve-level vol targeting.

### Gaps
- **Not verified:** Jegadeesh & Titman (1993) return figures. Only the abstract's claim was confirmed: significant positive returns over 3- to 12-month holding periods ([JF 48(1)](https://econpapers.repec.org/RePEc:bla:jfinan:v:48:y:1993:i:1:p:65-91) [S]). The commonly quoted 12.01%/yr remains unconfirmed: the one fetch returning it merely echoed my prompt, so it does not count. The NBER w7159 PDF of the 2001 paper is a scanned image and was not readable. A Wharton article gives 1965-1980 as the sample, which I could not reconcile with the usually cited 1965-1989.
- **Not verified:** Novy-Marx, George & Hwang, Blitz et al., Asness et al. (2013) and Barroso & Santa-Clara were checked at abstract or summary level only, not full text.
- Published version of FIM (or the 2018 "Trading Costs" revision) was not read; the figures are from the 2012 draft.
- Retail costs are not addressed by FIM's data. Retail price impact should be negligible at small size, but spreads and slippage on stop orders are not measured there.

## 2. Post-publication decay, plausible net Sharpe for a retail long-only large-cap momentum portfolio, and long-only versus long-short

### Takeaway
Plan on at least a 50% haircut to published Sharpe ratios. CRSP data through Sep 2026 show the large-cap long side beat the market by only about 1.2%/yr gross since 1994 (IR 0.18), and about zero since 2016. My own rough estimate for a diversified long-only large-cap momentum book is a total Sharpe close to the market's (about 0.4-0.7 long-run) and an IR of about 0-0.2. A 5-15 name book should expect less. A live Sharpe well above 1 should be treated as an overfitting flag.

### Cited Findings
- **Momentum itself, before and after publication, gross of all costs, monthly, value-weighted. [C]** Source files: [French Momentum Factor](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Momentum_Factor_CSV.zip), [6 Portfolios on Size and Prior Return](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/6_Portfolios_ME_Prior_12_2_CSV.zip), [FF factors](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_CSV.zip); see the [Data Library](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html). "Big winners" = above-median NYSE cap, top 30% on 12-2 returns, the closest public proxy for diversified long-only large-cap momentum. Active = Big winners minus market, not beta-adjusted.

| Period | UMD mean / Sharpe | Big-only UMD mean / Sharpe | Big winners CAGR / Sharpe | Market CAGR / Sharpe | Active mean / TE / IR |
|---|---|---|---|---|---|
| 1927-01 to 2026-09 | 7.41% / 0.46 | 5.95% / 0.33 | 13.56% / 0.60 | 10.31% / 0.45 | 3.04% / 6.8% / 0.45 |
| 1927-01 to 1993-12 | 8.84% / 0.55 | 7.57% / 0.43 | 14.26% / 0.59 | 10.01% / 0.40 | 3.94% / 6.8% / 0.58 |
| 1994-01 to 2026-09 | 4.50% / 0.27 | 2.64% / 0.14 | 12.14% / 0.65 | 10.93% / 0.60 | 1.19% / 6.8% / 0.18 |
| 2010-01 to 2026-09 | 3.38% / 0.26 | 1.10% / 0.07 | 14.48% / 0.84 | 14.15% / 0.87 | 0.46% / 6.0% / 0.08 |
| 2016-01 to 2026-09 | 1.47% / 0.10 | -1.54% / -0.09 | 14.44% / 0.76 | 14.82% / 0.83 | -0.17% / 6.6% / -0.03 |
| 2021-01 to 2026-09 | 4.15% / 0.29 | -1.66% / -0.09 | 12.94% / 0.60 | 13.45% / 0.70 | -0.11% / 7.7% / -0.01 |

- McLean & Pontiff (2016), 97 predictors: portfolio returns are 26% lower out-of-sample and 58% lower post-publication. The 26% is an upper bound on data-mining effects, implying about 32 points from post-publication trading. [S; paper copy at link] — [JF 2016 copy](https://www.gwern.net/doc/economics/2016-mclean.pdf)
- Falck, Rej & Thesmar (2021), 72 strategies: Sharpe declines "by about one half" after publication, with a median discount ratio shown as 0.55. Publication year explains 30% of the variance in decay, and overfitting-related variables (signal complexity, sensitivity to outliers) add 15%. Arbitrage variables have only marginal power. [P] — [arXiv 2105.01380](https://arxiv.org/pdf/2105.01380)
- Same paper: the OOS decay falls with signal simplicity. The number of operations needed to compute a signal predicts decay. [P] — [arXiv 2105.01380](https://arxiv.org/pdf/2105.01380)
- Arnott, Harvey, Kalesnik & Linnainmaa (2019), "Alice's Adventures in Factorland": factor returns over the 15 years to June 2018 were substantially below full-sample averages. A secondary source says trading price impact is a primary contributor to the live-versus-theoretical gap in momentum. [S, secondary] — [Duke record](https://scholars.duke.edu/publication/1454244); [Newfound summary](https://advisoranalyst.com/?p=90198)
- This conflicts with FIM, which finds costs are low for a large institutional trader. [P] — [FIM](https://conference.nber.org/conf_papers/f68262/f68262.pdf)
- Long side: see section 1 (5.5 of 10.6 points). [P] — [AQR 2014](https://www.Aqr.Com/-/media/AQR/Documents/Journal-Articles/JPM-Fact-Fiction-and-Momentum-Investing.pdf?sc_lang=en)

### Inferences
- The French table is a direct check on the haircut. From pre-1994 to post-1994, UMD Sharpe fell 51% (0.55 to 0.27), close to Falck et al.'s "about one half." Large-cap results fell further: Big-only UMD Sharpe fell 67% and long-side IR fell 69% (0.58 to 0.18). 1994 is my chosen post-publication split, and other causes, such as changing market structure, can't be separated.
- Planning range for long-only large-cap alpha in a diversified book: about 0.5-2%/yr before retail frictions. The low end reflects 2010-2026 (0.46%) and the high end sits above the post-1994 figure (1.19%), allowing for better construction. The previous chained estimate (6.8% x 1/2 x 1/2 = 1.7%/yr) falls inside this range.
- Total Sharpe is therefore dominated by market beta. Big winners' Sharpe is near the market's since 1994 (0.65 vs 0.60), and slightly below it since 2010. The range of 0.4-0.7 is a judgment, not a published estimate. Note that 2010-2026 market Sharpe (0.87) was unusually high and shouldn't be extrapolated.
- A caution in the opposite direction: live MTUM and SPMO beat these French figures by a wide margin (section 3), so the academic proxy may understate what a tighter momentum index delivered recently. However, that gap comes with heavy concentration in the AI trade, so I would not treat it as a repeatable premium.
- A complex composite score is the kind of signal Falck et al. find decays more: more operations and more tuning degrees of freedom. A simpler rank signal should be more robust.
- Long-only versus long-short: long-only captures about half of the premium with no borrow cost, and avoids the short-leg rebound risk that Daniel & Moskowitz associate with crashes. It keeps full market beta, so it cannot deliver factor-style diversification. July 2026 shows long-only is still exposed to crowded-long unwinds.
- Do not read the repo's previously recorded composite backtest (Sharpe 1.13, 2020-26, from project memory) as a plausible forward number. That figure covers a composite rather than the momentum sleeve, and it should be haircut, with selection bias assessed.

### Gaps
- I found no published estimate specifically for retail-scale long-only large-cap net Sharpe.
- Alice's Factorland paper itself was not read. An unverified secondary claim says no US-benchmarked "momentum" mutual fund has cumulatively beaten its benchmark net of fees; do not use it without confirmation.

## 3. How do real products do (MTUM, SPMO, QMOM, PDP, AQR)?

### Takeaway
Live momentum ETFs have beaten broad large-blend peers over the last 3-10 years, with large gaps in both directions and high volatility, and 125, 100 and ~50-66 holdings are normal, not 5-15. In 2026 MTUM and SPMO ran about 15 points ahead of the S&P 500 through September, then fell about 10% in October alone (S&P -0.9%, RSP +4.9%). At Oct 30 they were about 2-3 points ahead of the S&P 500 and level with or behind RSP. These are live results, unlike section 1.

### Cited Findings
**2026, total return, dated. ChartRow monthly tables, compounded by me. ChartRow is a third-party tracker, cross-checked below. [F, C]**

| Through | MTUM | SPMO | S&P 500 | RSP |
|---|---|---|---|---|
| Sep 30 YTD | about +27.5% | about +27.8% | +12.75% | about +9.8% |
| Oct 1-30 | -10.5% | -10.1% | -0.91% | +4.9% |
| Oct 30 YTD | about +14.1% | about +14.9% | +11.69% | +15.33% |

Sources: [MTUM](https://chartrow.com/quote/mtum/monthly-returns), [SPMO](https://chartrow.com/quote/spmo/monthly-returns), [RSP](https://chartrow.com/quote/rsp/monthly-returns), [RSP YTD](https://chartrow.com/sp500-equal-weight/ytd), [S&P 500 YTD](https://chartrow.com/sp500/ytd) (via SPY; price only +10.82%), [S&P 500 October](https://chartrow.com/sp500/october), [S&P 500 Sep 30](https://novelinvestor.com/2026-q3-returns/).

- Cross-checks: SPMO's Yahoo summary box shows +14.88% YTD [F] — [Yahoo](https://finance.yahoo.com/quote/SPMO/performance/). S&P 500 -0.9% in October is confirmed by press, with Nasdaq -5.3% (its biggest monthly fall since March 2025) and Dow +1.7% [F] — [Yahoo Finance, Oct 30](https://finance.yahoo.com/markets/stocks/articles/stock-market-today-nasdaq-p-123540419.html). Trefis shows SPY +11.4% and QQQ +12.7% YTD at Oct 30 [F] — [Trefis, Oct 31](https://www.trefis.com/stock/spy/articles/621736/sp-500-movers-winners-fdxf-regn-gpn-losers-rddt-intc-ilmn/2026-10-31).

**Longer record**

| Fund | Holdings / fee | 2025 | 2024 | 2023 | 2022 | 2021 | Longer (about Sep 30, 2026) | Source |
|---|---|---|---|---|---|---|---|---|
| MTUM | 125 / 0.15% | +22.15% | +32.89% | +9.16% | -18.26% | +13.37% | 5Y 13.84%, 10Y 16.48% | [iShares](https://www.ishares.com/us/products/251614/ishares-msci-usa-momentum-factor-etf) [F]; [Yahoo](https://finance.yahoo.com/quote/MTUM/performance/) [F] |
| SPMO | ~100 / 0.13% | +26.57% | +45.81% | +17.55% | -10.46% | +22.65% | 3Y 39.28%, 5Y 21.59%, 10Y 20.19% | [Yahoo](https://finance.yahoo.com/quote/SPMO/performance/) [F] |
| QMOM | 66 securities (eff. 11/2/2026; 64 on ETFRC) / 0.28% | +2.36% [S] | +30.40% [S] | +9.51% [S] | n/a | n/a | NAV at 9/30: YTD 10.33%, 1Y 12.34%, 3Y 19.74%, 5Y 8.89%, since 12/2015 10.79%; 10Y 11.9% and vol 26.2% via ETFRC | [Alpha Architect](https://funds.alphaarchitect.com/qmom/) [F]; [ETFRC](https://www.etfrc.com/QMOM) [F]; [Yahoo](https://finance.yahoo.com/quote/QMOM/performance/) [S] |
| PDP | n/a / 0.62% | n/a | n/a | n/a | n/a | n/a | YTD +20.52% (10/2) and 1Y 17.37% [S]; Oct 30 close 132.99, -2.89% [F] | [Yahoo](https://finance.yahoo.com/quote/PDP/) |
| AMOMX (AQR) | n/a / 0.41-0.43% | +15.88% (I share) [S] | quarters compound to about +28% [S, C] | n/a | n/a | n/a | No record after about May 4, 2026 (see below) | [YCharts](https://ycharts.com/mutual_funds/M:AMOMX); [Yahoo CA](https://ca.finance.yahoo.com/quote/AMOMX/performance) |

- **AQR's dedicated large-cap momentum fund:** a March 30, 2026 SEC supplement says the AQR Large Cap Momentum Style Fund was to reorganize into the AQR Large Cap Multi-Style Fund, closing "on or about May 4, 2026," with no detailed rationale. [F] — [SEC Form 497](https://www.sec.gov/Archives/edgar/data/1444822/000119312526130957/d33992d497.htm). Price feeds for AMOMX stop at about that date [F] — [StockAnalysis](https://stockanalysis.com/quote/mutf/AMOMX/), which is consistent with completion, but I did not find a filing confirming it closed. Its last NAV was $20.80, with +11.37% YTD at that point and 14.77%/yr since July 2009.
- SPMO's other calendar years: 2020 +28.28%, 2019 +25.93%. Annual figures match Trefis price-return data within rounding (2022 -10%, 2024 +46%, 2025 +27%) [S] — [Trefis](https://www.trefis.com/data/etfs/SPMO).
- Benchmark context: Large Blend category was +15.54% (2025), +21.45% (2024), +22.32% (2023), +26.07% (2021). MTUM lagged by about 13 points in both 2021 and 2023, despite 125 holdings. Other MTUM years: 2022 -18.26%, 2021 +13.37%, 2020 +29.85%, 2019 +27.25%. Category is not the S&P 500. [F] — [Yahoo MTUM](https://finance.yahoo.com/quote/MTUM/performance/)
- MTUM sector weights on Oct 29, 2026: 51.04% Information Technology, 10.57% Health Care, 10.15% Industrials, 10.02% Energy. [F] — [iShares](https://www.ishares.com/us/products/251614/ishares-msci-usa-momentum-factor-etf)
- Data conflict, now explained: Yahoo's MTUM trailing table says 27.18% YTD "as of 10/29" and SPMO's says 27.68% "as of 10/31," while the same pages' cards show 19.66% and 14.88%. iShares shows 19.75% dated Oct 29 with -4.76% on Oct 30. [F] — [Yahoo MTUM](https://finance.yahoo.com/quote/MTUM/performance/); [Yahoo SPMO](https://finance.yahoo.com/quote/SPMO/performance/); [iShares](https://www.ishares.com/us/products/251614/ishares-msci-usa-momentum-factor-etf). Mid-year readings for context: MTUM +30.52% vs SPY +10.34% on June 16, 2026 [S] — [24/7 Wall St](https://247wallst.com/investing/2026/06/17/forget-the-plain-sp-500-the-momentum-version-captured-the-run-and-beat-it-by-15-this-year/). SPMO +16.90% YTD through Oct 23 by a total-return tracker [S] — [TotalRealReturns](https://totalrealreturns.com/n/SPMO).
- AQR's fund selects on price trends, earnings announcements and residual momentum, over the prior 1-12 months per its listing description. [S] — [Yahoo CA](https://ca.finance.yahoo.com/quote/AMOMX/performance)
- Alpha Architect argues about 50 stocks gets most of the diversification benefit while keeping momentum exposure. This is issuer marketing. [S] — [QMOM investment case](https://funds.alphaarchitect.com/wp-content/uploads/compliance/etf/education/Investment_Case_QMOM.pdf)

### Inferences
- Yahoo's trailing tables are end-September data under a wrong label: SPMO's 1M +3.16% and 3M -6.15% match S&P Momentum's September +3.19% and Q3 -6.10%, and MTUM's 1M +5.79% matches ChartRow's September +5.9%. So use their 1Y/3Y/5Y/10Y as about Sep 30. MTUM's 19.75% is pre-Oct 30, and compounding it with -4.76% gives about +14.0%, matching ChartRow's +14.1%.
- QMOM (concentrated at ~50-66 names, 26.2% vol) had markedly weaker results than MTUM and SPMO, about 12% over 10 years against MTUM's 16.5% and SPMO's 20.2%. That is three funds and one period, but live evidence does not show that concentrating further boosts results. 2025 at +2.36% against the category's +15.54% shows how far a concentrated momentum book can lag.
- ETFs versus the academic proxy: in 2024 and 2025, French big winners returned +32.0% and +9.5% [C], against SPMO's +45.81% and +26.57%. The size of this gap suggests that index design and heavy AI exposure drove a lot of the recent live record, so don't read it as the expected premium. MTUM held 51% in Information Technology at Oct 29.
- AQR folding its stand-alone large-cap momentum fund into a multi-style fund is consistent with using momentum as one sleeve among factors, as AQR's research recommends, though AQR gave no rationale and I can't infer its motive.
- A reasonable sanity test for the bot: compare the momentum sleeve's returns to MTUM and SPMO over the same dates. If those ETFs were positive and the sleeve negative, the loss is implementation rather than environment.

### Gaps
- **Not verified from issuers:** official calendar-year tables for SPMO, QMOM and PDP. Invesco's product pages returned no data to the fetch tool, and Yahoo's are third-party. MTUM's iShares page did not show calendar-year returns either.
- **Not found:** PDP calendar-year returns or October return; QMOM return for October (Oct 30 close of 71.00, -1.96% only [F]); confirmation that the AQR merger closed; reliable ETF tracking-error figures.
- S&P 500 YTD at Oct 30 relies on ChartRow's SPY-based calculation, cross-checked to Trefis and press, not an S&P DJI publication. Month-end index results could differ slightly, and Oct 30 was the last session of the month.

## 4. What has happened to momentum and factors in 2026, especially Aug-Oct 2026? What did the S&P 500, RSP, sectors and software do?

### Takeaway
Partly. The environment was hostile to momentum in two windows. After a 44% April-June run, S&P 500 Momentum lost 11.0% in July with the S&P 500 flat (French UMD -12.21%, the 15th worst of 1,197 months since 1927), and momentum ETFs fell about 10% in October while RSP rose 4.9%. Late-October earnings shocks were severe (NOW -26.9% on Oct 29, Intel -28.6% on Oct 30). But momentum ETFs were still about +14% YTD at Oct 30, ahead of the S&P 500's +11.69%. So the regime can plausibly explain losses dated July-August or October, and it cannot by itself explain a sleeve losing money across 2026 as a whole. Timing, holdings and rules would have to explain the rest.

### Cited Findings
**S&P 500 Momentum Index versus S&P 500, monthly total return, 2026 (Bloomberg data via Invesco, as of Aug 31, 2026) [P]** — [Invesco Factor Dashboard](https://www.invesco.com/us-rest/contentdetail?contentId=f594a79557d5a510VgnVCM100000c2f1bf0aRCRD&dnsName=us&title=monthly-factor-dashboard&audienceType=investors)

| 2026 | Jan | Feb | Mar | Apr | May | Jun | Jul | Aug | YTD Aug 31 |
|---|---|---|---|---|---|---|---|---|---|
| S&P 500 Momentum | +0.4 | -0.3 | -5.8 | +19.3 | +12.6 | +7.5 | **-11.0** | +2.3 | +23.89 |
| S&P 500 | +1.5 | -0.8 | -5.0 | +10.5 | +5.3 | -1.0 | -0.1 | +2.7 | +13.14 |

**French CRSP factor and large-cap legs, monthly %, 2026 (latest available is Sep 2026; file built from the 202609 CRSP database) [C]** — [Momentum Factor](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Momentum_Factor_CSV.zip); [6 Portfolios](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/6_Portfolios_ME_Prior_12_2_CSV.zip); [FF factors](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_CSV.zip)

| 2026 | Jan | Feb | Mar | Apr | May | Jun | Jul | Aug | Sep | YTD Sep |
|---|---|---|---|---|---|---|---|---|---|---|
| UMD (long-short) | +5.03 | +1.31 | +1.56 | +9.51 | +1.39 | +4.62 | **-12.21** | **-5.60** | +6.70 | +11.0 |
| Big winners | +3.60 | -1.89 | -5.06 | +17.80 | +7.20 | +1.94 | -5.72 | +1.63 | +2.54 | +22.1 |
| Big losers | -4.27 | -0.67 | -5.71 | +3.08 | +4.03 | -4.41 | **+8.55** | **+8.43** | -3.29 | n/c |
| Market | +1.33 | -0.89 | -4.89 | +10.24 | +5.22 | -0.78 | -0.28 | +2.85 | -0.76 | +11.9 |

- History: July 2026's -12.21% ranks 15th worst of 1,197 months since 1927, and third worst since 2010 after Jan 2023 (-16.21%) and Nov 2020 (-12.60%). July-August compounded to -17.13%, about the 15th worst two-month span. Calendar UMD: 2023 -20.5%, 2024 +18.5%, 2025 -2.2%. Big winners versus market: 2023 +18.5/+26.7, 2024 +32.0/+25.0, 2025 +9.5/+17.5. [C] Gross, paper portfolios.
- Other factors, YTD to Aug 31: Value (Pure) +18.72, Size (Equal Weight) +15.59, Quality +14.67, Dividend yield +13.12, Low Vol +6.28. July's best was Value at +4.5. The 12-month figures to Aug 31 were Momentum +27.61 and S&P 500 +20.38. [P] — [Invesco](https://www.invesco.com/us-rest/contentdetail?contentId=f594a79557d5a510VgnVCM100000c2f1bf0aRCRD&dnsName=us&title=monthly-factor-dashboard&audienceType=investors)

**Q3 and September**
- S&P 500 Momentum at Sep 30, 2026: +3.19 (1M), -6.10 (QTD), +27.84 (YTD). The labels were cut off in the snippet, but these reconcile to Invesco's monthly figures (see Inferences). Momentum lagged the S&P 500, which gained 2.30% in Q3. [S; PDF blocked with HTTP 403] — [S&P DJI Index Dashboard](https://www.spglobal.com/spdji/en/documents/performance-reports/dashboard-us.pdf)
- Conflict: CME shows S&P 500 Momentum -2.42% for Jul 1-Sep 30 and calls Momentum, Quality and Low Vol the three worst factors (Quality -5.48%, Low Vol -6.26%). Its second column (-4.67, -7.73, -8.51) appears to be excess return over the S&P 500. The -2.42 versus -6.10 discrepancy is unresolved, so I prefer S&P/Invesco. [S; fetch timed out] — [CME Group Q3 review](https://www.cmegroup.com/articles/2026/factors-2026-q3-review-q4-outlook-with-factor-futures.html)
- Q3 2026: S&P 500 +2.3%, Russell 2000 -7.2%, and only four of eleven sectors finished higher. S&P 500 Growth +3.4% versus Pure Growth -8.5%; S&P 500 Value +0.9%. YTD to Sep 30: Russell 1000 Growth +6.30 versus Russell 1000 Value +19.27; S&P 500 Growth +15.86 versus S&P 500 Value +9.01. Micron was up about 270-297% YTD, which distorted style indices. The Fed raised to 3.75-4.00% on Sep 16 and the 10-year rose 83bp to 5.27%. S&P 500 Momentum's trailing 12-month vol was 26.5%, versus 12.6% for the S&P 500. [F] — [Xponance, Oct 14, 2026](https://www.xponance.com/two-scoreboards-one-hidden-factor-momentum-and-the-2026-style-split/)
- Sectors Q3: Energy +17.2 (YTD +40.8), Technology +7.2 (YTD +28.4), Healthcare +6.6, Utilities -12.4, REITs -6.0, S&P 500 YTD +12.75 total return. [F] — [Novel Investor, Oct 7, 2026](https://novelinvestor.com/2026-q3-returns/)

**Equal weight**
- 8 of 11 equal-weighted sectors lagged their cap-weighted counterparts in Q3 2026 per the Sep 30 dashboard. [S; PDF blocked] — [S&P DJI Equal Weight dashboard](https://www.spglobal.com/spdji/en/documents/performance-reports/dashboard-us-equal-weight-sector.pdf)
- RSP monthly total return 2026: Jan +3.4, Feb +3.5, Mar -6.0, Apr +6.0, May +2.6, Jun +2.4, Jul +0.9, Aug +2.0, **Sep -4.8, Oct +4.9** (to Oct 30). YTD +15.33% at Oct 30 versus S&P 500 +11.69%. 2025: +11.2%. [F] — [ChartRow RSP](https://chartrow.com/quote/rsp/monthly-returns); [ChartRow YTD](https://chartrow.com/sp500-equal-weight/ytd); [S&P 500 YTD](https://chartrow.com/sp500/ytd). Compounding gives about +15.3% [C] and August-end about +15.3%, near Invesco's +15.59%, so these reconcile. At Sep 30 RSP was about +9.8% against +12.75% for the S&P 500, then led sharply in October. So the leadership flipped within weeks, and the earlier sources disagreeing on equal weight were each right at their dates. [S, earlier-dated] — [ETF.com](https://www.etf.com/sections/news/rsp-vs-voo-equal-weight-answer-top-heavy-sp-500-2026)

**The July unwind**
- Goldman's High Beta Momentum basket: about -37% in July as of July 28, per Hedgeye, which called it a record since 1999. MarketWatch, citing Bloomberg, says worst since November 2000, with a sharp two-day rebound at month-end. The two conflict, and the final number was not confirmed. [S] — [Hedgeye](https://app.hedgeye.com/insights/185196-goldman-s-high-beta-momentum-basket-on-track-for-worst-monthly-perform?type=macro%2Cmarket-insights); [Yahoo/MarketWatch](https://finance.yahoo.com/markets/stocks/articles/july-ends-hopeful-note-stocks-222100309.html). Xponance repeats "worst since November 2000." [F] — [Xponance](https://www.xponance.com/two-scoreboards-one-hidden-factor-momentum-and-the-2026-style-split/)
- This basket is high-beta, and described as a marketing/positioning tool and not an investable index. Its move is not the factor's. S&P 500 Momentum's -11.0% is the better read. Quant funds' worst run since 2023 is reported second-hand, as are drawdowns of -41/-48/-38% for high-beta/tech/AI baskets (Goldman estimates in market commentary). Source quality is mixed. S&P 500 record close of 7,757.64 in early August. [F] — [Artificial Finance, Aug 2026](https://artificialfinance.org/2026/08/the-ai-momentum-unwind/)
- JPMorgan AM (Aug 7, 2026): momentum was again the top equity factor in Q2, factor vol reached "six-year highs," and dispersion is high relative to history. Its fragility index "indicates an elevated risk of a momentum crash." Leadership rotated from hyperscalers to memory chips and away from software. It advised trimming overweights, not abandoning the factor. [F] — [JPMAM Factor Views 3Q26](https://am.jpmorgan.com/us/en/asset-management/institutional/insights/portfolio-insights/asset-class-views/factor/)

**October 2026**
- October to the Oct 30 close: MTUM -10.5%, SPMO -10.1% (ChartRow, section 3); S&P 500 -0.91%; RSP +4.9%; Nasdaq -5.3%; Dow +1.7%; IGV -2.0%. That is about a 15-point momentum-versus-equal-weight gap in one month. [F] — [Yahoo Finance](https://finance.yahoo.com/markets/stocks/articles/stock-market-today-nasdaq-p-123540419.html); [ChartRow](https://chartrow.com/quote/mtum/monthly-returns)
- FW 3000 momentum long book, as of Oct 30 close: -9.7% MTD (-8.8% relative), -4.6% on the day, +28.5% YTD (+17.7% relative). Q5-Q1 long-short spread: -7.5% MTD, -2.6% YTD, -8.3% 1Y. Top holdings: AMD, LLY, MU, JNJ, INTC. Vendor methodology (cap-weighted long, equal-weighted short) is not an academic standard. [F] — [FactorWatch](https://factorwatch.ai/factors/momentum.html)
- Morningstar US Momentum Factor index closed down 4.98% on Oct 30. [S] — [Morningstar Indexes](https://indexes.morningstar.com/indexes/details/morningstar-us-momentum-factor-FS0000I041?tab=overview)
- Memory leaders (Sandisk, Micron, Seagate, Western Digital) were reported at the bottom 10% of the S&P 500 in the second half. [S; Bloomberg, Oct 27] — [Bloomberg](https://www.bloomberg.com/news/articles/2026-10-27/memory-stocks-lost-their-mojo-and-strong-earnings-aren-t-helping). Reuters-cited coverage: SOX heading toward a sixth straight decline on Oct 13, and chips on track to lose about $2tn in value by Oct 15. [F] — [Wealthier Today, Oct 18](https://www.wealthiertoday.com/news/semiconductor-stocks-october-2026-ai-trade/)
- Oct 30, 2026 close: S&P 500 -1.82% to 7,580.07; Equal Weight (RSP) -0.79%; Nasdaq -2.86% to 25,437.00; Russell 2000 -1.66%; Dow -1.09%; SOX -7.20%; XLK -4.89%; Energy +1.91%; Staples +1.41%; Utilities +0.67%; VIX 19.42. [F; Substack recap, not a primary source] — [Capp Notes](https://cappnotes.substack.com/p/closing-look-friday-october-30-2026). Index closes confirmed by Yahoo. The trigger was Intel's weak Q4 outlook (closed $65.76, about -28.6%; still +78.2% YTD, and -45.2% over the past month per Trefis) plus AI-spending worries and a weak Alphabet report; SOXX fell more than 8%. Reddit -29.2% and Illumina -18.6% the same day. [F] — [Yahoo Finance](https://finance.yahoo.com/markets/stocks/articles/stock-market-today-nasdaq-p-123540419.html); [Trefis](https://www.trefis.com/stock/spy/articles/621736/sp-500-movers-winners-fdxf-regn-gpn-losers-rddt-intc-ilmn/2026-10-31)

**Software and ServiceNow**
- NOW on Oct 29, 2026: -26.9% close-to-close to $109.67, with the S&P 500 -0.3%. Its 12-month closing high was $186.94 (Oct 30, 2025) and its closing low was $83.00 (Apr 10, 2026). It was -31.4% YTD, -18.2% since Sep 30, +24.2% since Apr 30. An earlier one-day drop of -17.7% came on Apr 23, 2026. Peers fell 2.8% (Snowflake) to 7.3% (Atlassian). [F] — [Trefis, Oct 30](https://www.trefis.com/stock/now/articles/621573/what-is-behind-the-move-in-servicenow-stock/2026-10-30)
- The move conflicts with early reports of -18% (after-hours) and -23% (Benzinga, intraday). The close-to-close -26.9% is the figure to use. [S] — [Benzinga](https://www.benzinga.com/markets/earnings/26/10/62702000/servicenow-stock-worst-day-history-bookings-slowdown)
- Cause: adjusted EPS $1.00 versus $1.02 estimate, revenue +20.5% to $4.106bn, December-quarter cRPO growth guide of 18.5% versus 21% in the September quarter. The same evening: Fortinet -25.71% after hours; F5 -20.43% in the Oct 28 regular session. IGV closed Oct 28 at $111.91, 52-week range $73.93-$117.76, and it was down over 27% for the year at its April 9 low. [F] — [24/7 Wall St, Oct 29](https://247wallst.com/investing/2026/10/29/software-stocks-are-getting-crushed-again-after-hours/)
- IGV monthly total return 2026: Jan -14.6, Feb -9.7, Mar -1.9, Apr +4.8, May +21.2, Jun -10.9, Jul +4.4, Aug +16.3, Sep -3.2, Oct -2.0 (to Oct 30). [F] — [ChartRow IGV](https://chartrow.com/quote/igv/monthly-returns). These compound to about -1.4% YTD [C]. The cross-check agrees: +5.34% YTD at $111.31 on Oct 12 [F] ([Yahoo, Oct 13](https://finance.yahoo.com/markets/stocks/articles/everyone-declared-software-dead-april-170344490.html)) scaled to $104.29 gives about -1.3%.
- Q1 compounds to about -24%, matching a report of -24%, worst quarter since Q4 2008 ("since 2008" is unverified). [S] — [Tech Insider](https://tech-insider.org/saas-stock-crash-ai-agents-2-trillion-2026/). IGV -5.7% for the week to Oct 30 ($110.59 to $104.29), NOW -33.9%. [S; fetch blocked] — [FourWeekMBA](https://fourweekmba.com/ai-servicenow-fell-34-in-a-week-as-software-sold-off-around-it/)

### Inferences
- **Label check on the S&P snippet:** Invesco's July, August and YTD figures compounded with +3.19% give -6.07% QTD and +27.84% YTD (1.2389 x 1.0319 = 1.2784), matching the snippet. That supports the 1M/QTD/YTD labels despite the blocked PDF.
- **YTD is a story of one quarter:** Apr-Jun compounded to about +44.4%, while the other five months through August net to about -14%. A strategy that entered after June saw mostly the bad part. If the sleeve's losses date from July or later, the environment is a plausible large contributor. If the sleeve lost over April-June too, it missed the factor's best quarter, and the environment cannot explain that.
- **October size is now triangulated:** MTUM -10.5%, SPMO -10.1%, FactorWatch -9.7%. No French or S&P October momentum figure exists yet.
- **Long-only felt less of the July-August damage than the headlines.** UMD's -17.13% over July-August was mostly losers rallying +17.7% (compounded). Big winners lost 5.72% in July and gained 1.63% in August. A long-only sleeve would not see the -37% Goldman basket number or UMD's full loss. Index-based winners (S&P Momentum -11.0%, MTUM -12.6%) did fare worse than French big winners in July, because they are more concentrated.
- **This is not the classic Daniel-Moskowitz crash.** Those happen in post-decline rebounds with high volatility. July 2026 occurred with the S&P 500 flat and near records, though losers did surge as in those episodes. It looks like a crowding and rotation unwind. Implication: **a SPY-based regime filter would likely have stayed "on" through July, and through October's S&P -0.9%,** and it gives little protection against this kind of loss. Worth confirming in the bot's logs.
- **Leadership rotated, and equal weight is the tell.** In July and October, momentum and RSP diverged by about 12 and 15 points. A tech-heavy hand-picked large-cap list would have been on the wrong side of both, whatever the signal.
- **Software is a separate shock.** It was a 2026 momentum loser in the first half, then rebounded: IGV +21.2% in May and +21.4% over July-August, the months momentum was falling. On the Trefis prices, NOW was down about 28% over the year to end-September (about $134 implied by -18.2% from $109.67, against about $187), so a 12-1 ranker would probably not have held it. An SMA50/MACD/RSI trend model could well have bought it during the rebound. If the bot held NOW going into Oct 28, that is more a signal-definition issue than a momentum-factor outcome. The price mapping is approximate and the bot's fills need checking.
- Dispersion and regime are both unfavorable to 5-15 name books: 26.5% factor vol and repeated 20%+ earnings gaps.

### Gaps
- **Not verified from index providers:** October returns above come from ETF-based trackers and press. No S&P DJI, MSCI or French October figure was available. French data stops at Sep 2026.
- **Not verified, blocked:** S&P DJI dashboards returned 403 on both English and alternate-language URLs, so the Sep 30 momentum figures come from a snippet, validated only by the arithmetic above. The "8 of 11 sectors" claim is unvalidated. Morningstar and TheStreet also returned 403. Sector tables for Q3 are incomplete.
- **Unresolved:** CME's -2.42% for S&P 500 Momentum in Q3 versus S&P/Invesco's -6.10%. The CME page timed out on all three attempts, so I could not read its labels.
- **Not verified:** MSCI USA Momentum index returns (factsheet not legible; MTUM used as a proxy); the final July figure for Goldman's basket; Artificial Finance's quant-fund and Goldman drawdown figures (second-hand, lower quality).
- ChartRow is an unaudited third-party tracker. Its figures reconciled wherever I could cross-check them.

## 5. Concentration: how many names, idiosyncratic risk with 5-15 names, and earnings-gap risk

### Takeaway
At 5-15 names, stock-specific noise is likely to swamp a realistic momentum alpha, and earnings announcements are both where momentum returns concentrate and where a 6% stop cannot work. A 10% position in a stock that gaps -26.9% loses 2.7% of NAV, against about 0.6% planned.

### Cited Findings
- Campbell, Lettau, Malkiel & Xu (2001), 1962-1997: firm-level volatility rose substantially while market vol stayed roughly flat, raising the number of random stocks needed for diversification. The increase in typical portfolio vol was modest at 50 stocks and much more dramatic at two stocks. [S] — [NBER Digest](https://www.nber.org/digest/jun00/individual-stocks-have-become-more-volatile); [NBER w7590](https://www.nber.org/papers/w7590.pdf)
- Product practice: MTUM 125 holdings [F] — [iShares](https://www.ishares.com/us/products/251614/ishares-msci-usa-momentum-factor-etf); SPMO about 100 [F] — [Yahoo](https://finance.yahoo.com/quote/SPMO/); QMOM 64 as of latest listing, about 50 historically [F] — [ETFRC](https://www.etfrc.com/QMOM), [Alpha Architect](https://funds.alphaarchitect.com/wp-content/uploads/compliance/etf/education/Investment_Case_QMOM.pdf) [S].
- Backtest on portfolio size: top 50 stocks 18.00% CAGR versus top 500 12.46% (one-month hold), which suggests concentration raises raw return. In-sample, vendor analysis, no apparent snooping control or costs, and 50 is the smallest size it tested. [S] — [ETF Trends, 2015](https://www.etftrends.com/2015/11/discovering-the-strongest-momentum-etf-strategy/amp/)
- Earnings: a substantial part of the momentum effect is concentrated around subsequent earnings announcements. [S] — [Chan, Jegadeesh & Lakonishok 1999, FAJ](https://ideas.repec.org/a/taf/ufajxx/v55y1999i6p80-90.html). One summary puts this at about 41% of the premium in the first six months, attributed to their 1996 paper. [S, secondary] — [Alpha Architect 2015](https://alphaarchitect.com/quantitative-momentum-research-price-and-earnings-momentum/)
- Winners earn higher announcement returns than losers for about seven months after formation, and past losers do better in the following 13. [S] — [Jegadeesh slides, Wharton](https://jacobslevycenter.wharton.upenn.edu/wp-content/uploads/2022/09/Jegadeesh.pdf)
- Stops: Kaminski & Lo (2014): under a random walk, stop rules always reduce expected return; with momentum they can add value. They report 50-100bp/month during stop-out periods on monthly data, 1950-2004. [S] As I recall this is an asset-allocation test, not single stocks, which I did not verify. — [Kaminski & Lo, JFM](https://econpapers.repec.org/RePEc:eee:finmar:v:18:y:2014:i:c:p:234-254)
- Han, Zhou & Zhu's 10% stop on a *long-short momentum portfolio* reduced worst value-weighted monthly loss from -65.34% to -23.69%, reported by secondary summaries, with a warning about data snooping in the threshold choice. [S] — [Taming Momentum Crashes](https://www.econbiz.de/Record/taming-momentum-crashes-a-simple-stop-loss-strategy-han-yufeng/10013006637); [Alpha Architect critique](https://alphaarchitect.com/taming-the-momentum-roller-coaster-fact-or-fiction/)
- Gap examples, late October 2026: NOW -26.9%, F5 -20.43%, Fortinet -25.71% (after hours), Intel -28.6%, Reddit -29.2%, Illumina -18.6% (sources in section 4). A leading true-momentum holding also gapped, as INTC was a top-5 FactorWatch holding. [F] — [FactorWatch](https://factorwatch.ai/factors/momentum.html)

### Inferences
**Illustrative noise arithmetic.** Assume 30% annual idiosyncratic vol per stock, equal weights and zero correlation among residuals. Assumptions are mine; real residuals correlate, so these figures understate noise.

| Names | Idio tracking error | Years to reach t=2 at 3.4% alpha (optimistic) | Years at 1.2% alpha (French post-1994) |
|---|---|---|---|
| 5 | 13.4% | 62 | about 500 |
| 10 | 9.5% | 31 | about 250 |
| 15 | 7.7% | 21 | about 165 |
| 50 | 4.2% | 6 | about 50 |
| 125 | 2.7% | 2.5 | about 20 |

French big winners have about 6-8% TE to the market from factor exposure alone (section 2), even with a very broad portfolio. So real tracking error for a 5-15 name book would be well above this column.

- So a 5-15 name sleeve's results over a few months or years mostly reflect a few stocks. A loss on this book is only weak evidence against the strategy, and a gain is only weak evidence for it. This cuts both ways for diagnosing the losses.
- The 6% stop has three problems. It does not bound gap risk (gaps fill well below the stop), and stop-out slippage should be measured from the bot's fills. On names with about 40-50% annualized vol, daily sigma is about 2.5-3%, so 6% is about two daily sigmas: frequent whipsaw is likely. Finally, the supporting literature is for portfolio-level or long-short stops and does not support single-stock long-only use.
- With 10% weights, a -27% gap costs 2.7% of NAV. Two or three correlated earnings hits in one week, as in Oct 28-30, are plausible. Practical responses to test: lower weights (about 2-5%) over more names, volatility-scaled sizing, and a pre-earnings exposure cap.
- Earnings trade-off: exiting before all earnings avoids gaps but also gives up the window where momentum's returns concentrate. The evidence doesn't favor a blanket avoid-earnings rule. Sizing is the better lever. A backtest on the bot's history can settle this for its own universe.

### Gaps
- **Not found:** a study directly measuring momentum net performance at 5-15 names, or gap losses in momentum stocks through stop orders. Han-Zhou-Zhu, Kaminski-Lo, and the earnings-concentration figures are verified only at summary level.
- The commonly cited rules of thumb (Statman 30-40 stocks; 50 for Campbell et al.) appeared only in a secondary paper in the search results, so they should be verified. Those studies are also about random stocks and not momentum.

## 6. Which single-stock technical signals have out-of-sample evidence after data-snooping correction?

### Takeaway
I found no credible evidence that RSI, MACD or SMA rules on single US large caps add value after data-snooping correction and costs. The strongest corrected studies are negative, or show that early results faded, though most of them study indices rather than single stocks. So the bot's technical rules should be treated as unproven until shown otherwise on its own out-of-sample record.

### Cited Findings
- Brock, Lakonishok & LeBaron (1992): moving-average and trading-range rules on about 90 years of daily Dow prices beat a cash benchmark in-sample. As described by [Sullivan, Timmermann & White](https://bashtage.github.io/kevinsheppard.com/files/teaching/mfe/advanced-econometrics/Sullivan_Timmermann_White.pdf). [P for STW's description]
- Sullivan, Timmermann & White (1999): applied White's Reality Check to the BLL rules and a far larger universe on 100 years of daily DJIA data. BLL's in-sample result survived the snooping adjustment, but not out-of-sample. Over 1987-1996 the p-value for the best rule was nearly 12 percent, "scant evidence that technical trading rules were of any economic value." [P] — [paper copy](https://bashtage.github.io/kevinsheppard.com/files/teaching/mfe/advanced-econometrics/Sullivan_Timmermann_White.pdf)
- Bajgrowicz & Scaillet (2012), DJIA daily 1897-2011, FDR control: investors "would never have been able to select ex ante" future best rules. One-way costs of just 16, 35 and 70bp remove detected outperformance in 1897-1914, 1915-1938 and 1939-1962 respectively. Once costs enter, the successful rules use longer windows; for 1939-1962 the best rule moves from 2 days of data to 250 days at 12.5bp. [P] — [paper copy](https://bashtage.github.io/kevinsheppard.com/files/teaching/mfe/advanced-econometrics/Bajgrowicz_Scaillet.pdf)
- Park & Irwin survey. The 2004 working paper abstract: of 92 modern studies, 58 positive, 24 negative, 10 mixed, with profits in a variety of speculative markets "at least until the early 1990s," and most studies having testing problems including data snooping and cost and risk estimation. Early studies found technical trading unprofitable in stocks before the 1980s. [F] — [Park & Irwin 2004 abstract](https://ideas.repec.org/p/ags/uiucrr/37487.html). The 2007 published version is reported as 95 studies (56/20/19) via a secondary source only. [S] — [J. Economic Surveys record](https://econpapers.repec.org/RePEc:bla:jecsur:v:21:y:2007:i:4:p:786-826)
- Hsu, Hsu & Kuan (2010), stepwise SPA test: found predictive ability on growth and emerging market indices, weakening after ETFs were introduced. Indices and ETFs, not single stocks. [S] — [J. Empirical Finance 17(3)](https://econpapers.repec.org/RePEc:eee:empfin:v:17:y:2010:i:3:p:471-484)
- Falck et al.: complexity of a signal predicts decay. [P] — [arXiv 2105.01380](https://arxiv.org/pdf/2105.01380)
- George & Hwang's 52-week high, and Novy-Marx's 12-7 month return, are simple price-based signals with peer-reviewed cross-sectional support (section 1). Trend-following at the asset class level is a separate literature and is not assessed here. [S] — [George & Hwang](https://typeset.io/pdf/the-52-week-high-and-momentum-investing-4u9j16d52p.pdf); [Novy-Marx](https://econpapers.repec.org/RePEc:eee:jfinec:v:103:y:2012:i:3:p:429-453)

### Inferences
- Bajgrowicz & Scaillet's shift to 250-day windows after costs lines up with momentum's 12-month horizon. It is index-level evidence, but it points in the same direction: a long lookback holds up and short windows do not. The bot's SMA50, RSI and MACD are short-window rules.
- The relevant distinction is between *cross-sectional ranking* with price, which has decades of out-of-sample support, and *time-series indicator rules on a single stock*, which do not have similar support. The bot is mostly the second, labelled momentum.
- A composite with several indicators and tuned thresholds multiplies the hypothesis-testing problem. If it were tuned on 2020-26 data with a hand-picked list, the Reality Check and FDR results suggest treating backtest edge skeptically. The repo's backtest should report the number of variants tried, and use a deflated Sharpe or similar, plus a held-out period.
- The rational default: replace or benchmark the composite score against a simple 12-1 rank on the same universe. If the composite doesn't clearly win out-of-sample, drop it.

### Gaps
- No data-snooping-corrected studies specifically on RSI or MACD on individual US large caps were retrieved. Absence from these searches does not prove no such study exists. An unread lead: [Evaluating Technical Trading Strategies in US Stocks](https://articlegateway.com/index.php/JAF/article/view/7511). Lo, Mamaysky & Wang (2000) was not retrieved.
- **Not verified:** Park & Irwin's full text was blocked (403), so only the abstract was read, and the 2007 counts are second-hand. "Hsu et al." may refer to a different paper than the one retrieved (Hsu, Hsu & Kuan 2010, abstract only); no other was checked.
- STW and Bajgrowicz & Scaillet test the DJIA index, so applying them to single stocks is an extrapolation. I did not read the statistical details of their tables beyond the passages cited.
