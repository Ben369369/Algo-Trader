# Best-evidenced systematic strategies for a $100k retail algorithmic trader on Alpaca (notes as of 2026-11-01)

Extends `alternative_strategies_comparison.md` and `momentum_factor_evidence.md`; index, SMA timing, sector rotation, momentum, vol targeting, smart beta and risk parity are not re-researched here, only placed in the ranking.

**Provenance tags**
- **[P]** I read the relevant passages of the primary text, extracted from the PDF.
- **[F]** Page fetched, but read through a summarising tool.
- **[A]** Abstract only.
- **[S]** Search snippet or secondary summary, not independently verified. Check before quoting.
- **[C]** My calculation on Ken French data (CRSP through 2026-09, downloaded 2026-11-01). Paper portfolios, value-weighted, monthly rebalance convention per French, **gross of all costs**. Max drawdown is on monthly returns.

**Evidence labels:** BT = backtest or paper portfolio. LIVE = real fund. Gross or net is stated each time. Not personalised investment advice.

## What is "the best trading strategy"? A ranked shortlist

### Takeaway
No single best strategy exists, and none has strong evidence of reliably beating a cheap index on return after costs at this size. The best-evidenced choice is a broad index core. The best-supported additions are a long-only, low-turnover profitability (quality) tilt, which has modest and unproven expected excess return, and low volatility or managed futures, which reduce risk rather than add return. High-turnover families (PEAD, reversal, pairs, overnight, ML and LLM signals) look best gross and worst net.

### Cited Findings

**Table 1: long-only large-cap paper portfolios, gross, BT [C].** Source files: [6 Portfolios ME/OP](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/6_Portfolios_ME_OP_2x3_CSV.zip), [6 Portfolios ME/INV](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/6_Portfolios_ME_INV_2x3_CSV.zip), [6 Portfolios ME/BM](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/6_Portfolios_2x3_CSV.zip), [Variance sorts](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/Portfolios_Formed_on_VAR_CSV.zip), [Beta sorts](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/Portfolios_Formed_on_BETA_CSV.zip), [FF3 factors](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_CSV.zip); see the [Data Library](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html). "Big" means above NYSE median cap, top or bottom 30% on the signal. Variance and beta rows are quintiles, value-weighted, and are not restricted to large caps. IR is versus the market, not beta-adjusted.

| Portfolio | 1963-07 to 2026-09: CAGR / Sharpe / MaxDD | 1994-01 to 2026-09: CAGR / Sharpe / MaxDD / IR | 2013-01 to 2026-09: CAGR / Sharpe / IR | 2011-2020: CAGR / Sharpe / MaxDD | 2021-01 to 2026-09: CAGR / Sharpe / MaxDD |
|---|---|---|---|---|---|
| Market | 10.86 / 0.47 / -50.3 | 10.93 / 0.60 / -50.3 / n/a | 14.82 / 0.90 / n/a | 14.23 / 0.97 / -20.2 | 13.45 / 0.70 / -24.8 |
| Big high profitability | 12.06 / 0.54 / -47.7 | 12.80 / 0.74 / -40.3 / **0.39** | 16.55 / 1.01 / **0.43** | 16.00 / 1.13 / -17.2 | 14.84 / 0.77 / -24.8 |
| Big conservative investment | 12.71 / 0.58 / -49.4 | 12.27 / 0.70 / -49.4 / 0.18 | 15.65 / 0.97 / 0.11 | 14.59 / 1.03 / -19.5 | 15.92 / 0.86 / -19.8 |
| Big value | 13.01 / 0.54 / -61.8 | 11.49 / 0.54 / -61.8 / 0.11 | 15.31 / 0.75 / 0.12 | 9.91 / 0.56 / -38.1 | 22.25 / 0.98 / -15.6 |
| Low variance quintile | 11.14 / 0.58 / -42.3 | 11.04 / 0.74 / -36.5 / -0.05 | 14.01 / 0.99 / -0.15 | 15.36 / 1.23 / -17.7 | 10.99 / 0.65 / -12.7 |
| Low beta quintile | 10.40 / 0.52 / -43.4 | 9.17 / 0.61 / -43.4 / -0.21 | 10.79 / 0.81 / -0.43 | 12.63 / 1.15 / -16.8 | 8.09 / 0.44 / -16.4 |

- The prior note's "Big winners" momentum row is comparable: 12.14% CAGR, Sharpe 0.65, IR 0.18 for 1994-2026; IR -0.03 for 2016-2026 [C, prior note].

**Table 2: ranked shortlist.** Rank order and "planning" ranges are my judgement, not published estimates. Sources are in the sections below.

| Rank | Strategy and $100k implementation | Evidence and record | Net return / alpha | Sharpe | Max DD | Turnover | Capacity at $100k | Decay | Main failure modes |
|---|---|---|---|---|---|---|---|---|---|
| 1 | **Broad index ETF** (benchmark) | LIVE, long record. Market 10.93% 1994-2026 [C, before ETF fee] | Market minus fund fee | 0.60 (1994-2026) | -50.3% monthly | ~0 | Unlimited | None: it is beta | Deep bear markets; behaviour |
| 2 | **Long-only profitability/quality tilt**: ETF, or 50+ names rebalanced annually with hold bands | Long-short BT net [P]; long-only paper [C]; thin LIVE | Planning: +0 to +1%/yr over market (+1.5%/yr gross since 1994, haircut). L/S net 0.37%/mo, 1963-2013 BT | 0.74 vs 0.60 gross, 1994-2026 | -40.3% vs -50.3% | About 2%/mo one-sided | High: among the greatest [P] | Long-short RMW Sharpe 0.37 full sample, 0.19 since 2013 [C] | Tilt to expensive mega-cap growth (my inference); value-style droughts; IR too low to verify for decades |
| 3 | **Low-volatility tilt**: ETF or 50+ names | Paper [C]; LIVE ETFs lag on return | Return about equal to market long-run, below it recently. **Risk tool, not alpha** | 0.74 vs 0.60 gross, 1994-2026; below market 2021-26 | -36.5% vs -50.3% | Moderate, unmeasured here | Fine | Lagged 2013-26 on return, and SPLV/USMV lagged S&P 500 over 10y [S] | Rate shocks; bull-market lag; sector concentration (inference) |
| 4 | **Managed-futures ETF sleeve** (5-20%) | LIVE record is short (fund launch dates not verified here); long hypothetical record in the prior note | Hypothetical 7.9% net 2000-13 (prior note). LIVE strongly positive in 2026 YTD, poor in early 2025 | 0.62 hypothetical 2000-13; LIVE n/f | LIVE n/f | Fund-level | Fine | Unclear; 2025 was rough | Long flat or whipsaw stretches; fund fees; manager replication error |
| 5 | **Long-only 12-1 momentum**, 50+ names or ETF | Prior note | IR about 0-0.2; planning 0.5-2%/yr before retail frictions | Near market | Near market or worse | L/S 34.5%/mo as decile; can be reduced with bands | Fine | Large decay since 1994 | Crowded unwinds, as in Jul and Oct 2026 |
| 6 | **Net issuance / buyback tilt** (research candidate) | L/S BT net [P]; no recent long-only net test found | L/S net 0.37%/mo, t 2.43, 1963-2013 | n/f | n/f | 14.4%/mo | Fine | Unknown | Stale BT; buyback timing; overlaps with quality (inference) |
| 7 | **Put-write or covered-call equity replacement**: ETF preferred | Index BT with a sponsor link; LIVE covered-call ETFs lag | PUT 10.13% vs S&P 9.85%, 1986-2015; last 10y 6.59% vs 7.09% [S]; covered-call ETFs well below index 5y [S, weak] | 0.67 vs 0.47, flattered by skew -2.09 [S] | -32.7% vs -50.9% [F] | Monthly or weekly rolls | $100k is lumpy: about 1 SPY put (see below) | Mixed | Short tail, capped upside, wide option spreads, assignment, tax |
| Test only | **LLM news drift**, **ML ranking** | Gross BT, one sample | Cost-critical | LLM drift Sharpe 6.54 falling to 1.22 gross | n/f | 190%/day LLM; 87%+/mo ML | Fine, but data and latency bind | Fast decay for LLM | Costs, look-ahead, crowding |
| Avoid | **PEAD ex-microcap, earnings premium, overnight, turn-of-month, pairs, index reconstitution, crypto trend** | See sections | About zero or unproven net | n/a | n/a | High for most | n/a | Strong, in most cases | See sections |

**The user's own failed test, put in context**
- User-reported: composite 1.68% CAGR vs SPY 12.61% for 2011-2020.
- French's market for calendar 2011-2020 gives 14.23% [C]. Big high-profitability gave 16.00% and the low-variance quintile 15.36%, gross [C].
- That gap to 12.61% may reflect price-only vs total return, a different date window, or SPY vs total market. **Check whether the held-out benchmark includes dividends.** I did not verify which applies.

### Inferences
- **The literature does not support expecting a much better composite.** The most credible improvement is about 0-1%/yr of excess return, plus lower drawdown from low-vol or diversifiers. The prior note's realistic long-run range (5-10% nominal for equity-heavy designs) still stands.
- **Verification is the binding limit.** With t = IR x sqrt(years), Big high profitability at IR 0.39 needs about 26 years for t=2, and a post-haircut IR of 0.2 needs about 100 years. Full-sample t is about 2.2 (0.28 x sqrt(63)), and 2013-2026 is about 1.6. A pre-registered tilt must rest on prior evidence, not on the bot's own track record.
- **I tested only a handful of long-only cuts (5), so selection is small but not zero.** Big high profitability's strong post-2013 result also coincides with profitable mega-caps leading, which I did not decompose. Treat 2013-26 as partly regime, not as a clean out-of-sample win.
- **A retail-relevant comparison for low vol is SPY plus cash at equal risk,** not raw SPY. Low-variance's Sharpe advantage since 1994 is real on paper, but it lagged market Sharpe in 2021-26.
- **Compared with the composite,** the top items need less trading, have fewer parameters, and use documented universes. Falck et al. (prior note) link signal complexity to decay, which also favours them.

### Gaps
- No audited net long-only record for DIY factor portfolios at $100k, and no retail-specific factor cost study found. Planning ranges are judgement.
- No PUT index data after 2018 could be read (PortfoliosLab returned 403). No clean same-date ETF table (QUAL, USMV, SPLV).

## What survives large-scale replication and trading costs?

### Takeaway
"Replicates" and "is tradable net" are different claims, and this explains most of the disagreement. Most factor themes replicate gross, even in large caps (Jensen, Kelly and Pedersen). Net of spreads and post-publication decay, the average anomaly earns close to zero (Chen and Velikov). Survivors are mainly low-turnover, cost-aware strategies built on value, profitability and investment, with momentum and combinations on the margin.

### Cited Findings
- **Jensen, Kelly, Pedersen (JF 2023) [P]:** US replication rate 82.4%, posterior SE 2.8%; 79.8-81.5% with more conservative priors. By size: mega 77.3%, large 79.8%, small 85.7%, micro 85.7%, nano 68.1%. Over 50% in 11 of 13 themes, the exceptions being low leverage and size. Ten themes enter the tangency portfolio, excluding profitability, investment and size. Factors with higher in-sample alpha have higher out-of-sample alpha, but attenuation is somewhat stronger than the model predicts. Gross, long-short. **Two authors are at AQR** — [paper](https://research-api.cbs.dk/ws/portalfiles/portal/95651880/theis_ingerslev_jensen_et_al_is_there_a_replication_crisis_in_finance_publishersversion.pdf).
- **Hou, Xue, Zhang (RFS 2020) [A]:** with NYSE breakpoints and value weighting, 65% of 452 anomalies fail |t|=1.96 (96% of trading-frictions variables), 82% fail 2.78; replicated ones have much smaller magnitudes — [RFS abstract](https://econpapers.repec.org/RePEc:oup:rfinst:v:33:y:2020:i:5:p:2019-2133.). JKP's bridge from HXZ's 35%: 55.6% with their longer sample, 15 added factors and construction choices; 61.3% after dropping factors the original studies found insignificant; 82.4% using CAPM alpha rather than raw returns; 75.6% with a Benjamini-Yekutieli multiple-testing correction; 82.4% under their Bayesian model. Their preference for CAPM alpha is a choice that raises the rate, so a raw-return reader should anchor nearer 55-61% [P; the last clause is my inference].
- **Chen and Zimmermann (CFR 2022) [S]:** reproduced t-stats vs originals slope 0.88, R² 82% — [SSRN](https://papers.ssrn.com/abstract=3604626); [CFR](https://nowpublishers.com/article/Details/CFR-0112). Post-publication decline only 12% in their Bayesian work, per JKP footnote [P]. This conflicts with McLean and Pontiff's 58% post-publication decline, quoted in the same [JKP passage](https://research-api.cbs.dk/ws/portalfiles/portal/95651880/theis_ingerslev_jensen_et_al_is_there_a_replication_crisis_in_finance_publishersversion.pdf) [P], and Falck et al.'s roughly one-half (prior note).
- **Chen and Velikov, working paper (2020) [P intro]:** 120 long-short anomalies. Gross in-sample 66 bps/mo, then 38 after trading costs, 13 post-publication, 8 post-2005 (SE 4). Excludes price impact. Short-sale costs of 10-20 bps/mo "would wipe out the remaining profits". Best selection method: 21 bps/mo equal-weighted, 11 bps value-weighted. Size, B/M and momentum had 30-70 bps net in 1998-2013 but -30 to +25 bps post-2005, and 15-year means have SEs around 40 bps/mo — [FEDS 2020-039](https://www.federalreserve.gov/econres/feds/files/2020039pap.pdf).
- **Chen and Velikov, published (JFQA 2023) [A]:** 204 anomalies, 4 bps/mo average, strongest at best about 10 bps net of data-mining controls, combinations about 20 bps — [JFQA](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/zeroing-in-on-the-expected-returns-of-anomalies/945133D5A3ECEEAF466AEE91551FD225) [F]. Use this version for headline figures; I read only the working paper's body.
- **Novy-Marx and Velikov (RFS 2016) [P, Table 3, July 1963-December 2013, value-weighted decile long-short, %/month]:**

| Strategy | Turnover %/mo | Gross | Cost | Net (t) |
|---|---|---|---|---|
| Gross profitability | 1.96 | 0.40 | 0.03 | 0.37 (2.74) |
| Value | 2.91 | 0.47 | 0.05 | 0.42 (2.39) |
| Value + profitability | 2.94 | 0.82 | 0.06 | **0.77 (4.82)** |
| Investment | 6.40 | 0.56 | 0.10 | 0.46 (3.60) |
| Net issuance | 14.4 | 0.57 | 0.20 | 0.37 (2.43) |
| Value + momentum + profitability | 26.8 | 1.43 | 0.43 | **0.99 (5.18)** |
| Momentum | 34.5 | 1.33 | 0.65 | 0.68 (2.45) |
| PEAD (SUE) | 35.1 | 0.72 | 0.46 | 0.26 (1.60) |
| PEAD (CAR3) | 34.7 | 0.91 | 0.57 | 0.34 (2.41) |
| Idiosyncratic volatility | 24.6 | 0.63 | 0.52 | 0.11 (0.37) |
| Industry momentum | 90.1 | 0.93 | 1.22 | -0.29 (-1.20) |
| Short-run reversals | 90.9 | 0.37 | 1.65 | -1.28 (-6.02) |
| Seasonality | 91.1 | 0.84 | 1.46 | -0.62 (-3.88) |

  - Most anomalies under 50% one-sided monthly turnover generate significant net spreads when designed to reduce costs; few above that do. A buy/hold spread is the most effective mitigation. Size, value and profitability have the greatest capacity. Costs reduce spreads by over 1% of monthly one-sided turnover — [paper](https://mysimon.rochester.edu/novy-marx/research/ToAatTC.pdf).
- **Buy/hold momentum, Table 5, July 1973-December 2012 [P]:** gross 0.77, cost 0.26, net 0.51%/mo (t 2.87) — [paper](https://mysimon.rochester.edu/novy-marx/research/ToAatTC.pdf).

### Inferences
- **Reconciliation:** Novy-Marx and Velikov is a net in-sample result for well-known strategies through 2013. Chen and Velikov is post-publication and post-2005 across many anomalies. So apply both: pick the themes that survive NMV, then expect much less than their table shows. A net long-short 0.37%/mo (about 4.5%/yr) is not a forecast.
- **Retail costs differ both ways.** No price impact at $100k, and commissions are zero, so large-cap spreads may cost less than these estimates. But retail still pays spreads in small names, and shorting is restricted (see the feasibility section).
- **Long-short tables overstate what long-only captures.** Chen and Velikov's and JKP's figures are long-short. The long-only [C] table above is the better reference for this mandate, though gross.
- **A buy/hold band is the one design rule with good support.** It is directly relevant to the bot, which has tight exits and high churn.

### Gaps
- I did not read Chen and Velikov's published body or the JKP Internet Appendix. Open Source Asset Pricing's data was not downloaded, so per-predictor post-publication values are not reported here.

## Is PEAD, the earnings announcement premium, or revision drift still tradable?

### Takeaway
PEAD is the best-known retail "edge" but the weakest here: its evidence outside microcaps is largely gone since about 2006, and its net result was already marginal before that. The announcement premium also looks weak in the US after 2004, though this rests on a working paper and conflicts with others. Analyst revisions replicate moderately but require paid data, and I found no modern net-of-cost large-cap estimate.

### Cited Findings
- **Martineau (CFR 2022) [P, abstract and early sections]:** US, 1984-2019. Since 2006, analyst surprises fail to positively predict 60-day post-announcement returns for all-but-microcap stocks, and since 2016 for microcaps. Prices of all-but-microcap and microcap stocks are about six and three times more responsive on announcement date in 2016-19 than 1984-90. Since 2011, the only suggestive evidence is microcaps at 2-5 days, coefficient about 0.001 — [paper](https://cfr.ivo-welch.org/published/papers/martineau2021rest.pdf).
- **Conflict:** Hirshleifer, Peng and Wang (RFS, t around 14) and Dickerson, Julliard and Mueller (JFE) argue PEAD is alive. Subrahmanyam's working paper, 2001-2024, finds t=2.18 for all stocks and t=1.43 excluding microcaps, attributing the conflict to design and microcap inclusion — [UCLA Anderson Review, 2025](https://anderson-review.ucla.edu/is-post-earnings-announcement-drift-a-thing-again/) [F]. This uses return-based surprises. I did not read those three papers.
- **Chordia et al. (FAJ 2009) [S abstract]:** value-weighted long-short 0.04%/mo in most liquid stocks vs 2.43%/mo in least liquid. Transaction costs 70-100% of paper profits — [FAJ record](https://econpapers.repec.org/RePEc:taf:ufajxx:v:65:y:2009:i:4:p:18-32).
- **HXZ working paper [P]:** Sue decile spreads 0.19%/mo (t=1.65) at 6 months, 0.11% (t=1.00) at 12 months; 0.47%/mo at 1 month. NMV net above: 0.26-0.34%/mo through 2013 — [NBER w23394](https://www.nber.org/papers/w23394.pdf).
- **Bernard and Thomas** was not read directly; [Martineau](https://cfr.ivo-welch.org/published/papers/martineau2021rest.pdf) cites it as foundational [P].
- **Earnings announcement premium:**
  - Frazzini and Lamont: premium robust, linked to volume surges and imputed small-investor buying — [NBER w13090](https://www.nber.org/papers/w13090.pdf) [P abstract]. Reported 7-18% annualised excess with strong Sharpe [S] — [NBER page](https://www.nber.org/papers/w13090).
  - Savor and Wilson: 9.9% annualised abnormal return [S] — [vLex record](https://law-journals-books.vlex.com/vid/earnings-announcements-and-systematic-855658475).
  - Barber et al.: in 46 countries, most pronounced for smallest firms, in contrast to Frazzini and Lamont's largest-firm result in the US [S] — [Alpha Architect](https://alphaarchitect.com/introducing-the-global-earnings-announcement-premium/).
  - **Conflict:** Heitz, Narayanamoorthy and Zekhnini (working paper, June 2020) say the premium has disappeared from US markets, with weekly portfolio return 23.9 bps lower after 2004, plausibly because of more frequent 8-K filing, while persisting internationally [P abstract and intro] — [paper](https://www.iimb.ac.in/ARC2020/Papers/The_Disappearing_Earnings_Announcement_Premium.pdf).
- **Revisions:** HXZ replicate Re decile spreads of 0.54%/mo (t=2.49) at 6 months, and 0.28% (t=1.47) at 12 months, below Chan, Jegadeesh, Lakonishok's 7.7% and 9.7% buy-and-hold figures [P] — [NBER w23394](https://www.nber.org/papers/w23394.pdf). Chan et al.'s tests focused on large companies [S] — [CFA Digest](https://rpc.cfainstitute.org/-/media/documents/article/cfa-digest/1997/dig-v27-n3-113-pdf.pdf).
- **Earnings topics in LLM tests:** Lopez-Lira and Tang find markets react efficiently to earnings reports, with minimal drift predicted [P] — [arXiv v6](https://arxiv.org/pdf/2304.07619). This is independent and consistent with Martineau.

### Inferences
- **Do not build a PEAD sleeve for large caps.** The prior note says earnings dates matter for momentum, but that is different from drift being harvestable after the announcement.
- **Surviving claims rely on microcaps,** where a bot using market orders pays wide spreads. Project memory also records that Alpaca's free IEX volume is unrepresentative, which matters more for thin names.
- **Earnings-premium trading is doubly unattractive:** it concentrates single-name gap risk (NOW -26.9%, prior note) for a small and disputed mean.

### Gaps
- Dickerson et al., Hirshleifer et al. and Subrahmanyam were seen only through the UCLA brief. Heitz et al. may not be peer-reviewed.
- Found no post-2020 long-only announcement portfolio record, and no large-cap revision net result. The only long-only figure seen was an old [Alpha Architect](https://alphaarchitect.com/introducing-the-global-earnings-announcement-premium/) one ($3.64 by 2010) [S].

## Do quality, low volatility, buybacks, insider buying or short interest offer a net edge?

### Takeaway
Quality/profitability has the strongest case among these for a long-only retail design: low turnover, high capacity, and it has held up since publication in long-only large-cap paper portfolios. Low volatility is real as risk reduction, not as return. Buybacks (net issuance) are a reasonable low-turnover candidate. Insider and short-interest evidence is mainly gross, small-cap or short-side.

### Cited Findings
- **Novy-Marx (JFE 2013) [A]:** gross profits-to-assets has about the same power as book-to-market; controlling for it improves value, and the effect is strongest in largest, most liquid stocks — [AQR](https://www.aqr.com/Our-Firm/AQR-Insight-Award/2012/Distinguished-Paper-1), [NBER w15940](https://www.nber.org/system/files/working_papers/w15940/w15940.pdf).
- **FF RMW long-short, gross, BT [C]:** Sharpe 0.37 for 1963-2026 (2.96%/yr), 0.43 for 1963-1993, 0.37 for 1994-2026, 0.19 since 2013 (1.59%/yr), 0.27 since 2021. CMA: 0.41, then -0.09 since 2013. HML: 0.34, then -0.05 since 2013, but 0.58 since 2021. SMB: 0.21, then -0.20 since 2013 — [FF5 file](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_5_Factors_2x3_CSV.zip).
- **QUAL, LIVE:** 13.06%/yr vs S&P 500 12.29% over 10 years to Apr 2, 2026 [S]; another undated snapshot shows 14.39% vs 13.53% — [PortfoliosLab](https://portfolioslab.com/tools/stock-comparison/QUAL/%5EGSPC). Rough evidence only.
- **Low vol, LIVE:** USMV about 9.6-10%/yr over 10 years, SPLV 8.36% or 5.94% depending on source (SPY 13.08% on the latter), with SPLV max DD -36.26% — [PortfoliosLab](https://portfolioslab.com/tools/stock-comparison/SPLV/QUAL), [bestetf](https://www.bestetf.net/compare/SPY-vs-SPLV) [S; undated and they conflict].
- **Low vol, academic:** Li, Sullivan and Garcia-Feijoo (FAJ 2014): 1963-2010, no anomalous returns to equal-weighted long-short, and transaction costs hamper a long-short implementation; excess return concentrated in the first month after formation — [CFA Institute](https://rpc.cfainstitute.org/en/research/financial-analysts-journal/2014/the-limits-to-arbitrage-and-the-low-volatility-anomaly) [S abstract]. NMV: idiosyncratic-vol long-short net 0.11%/mo (t 0.37) [P]. BAB is contested in the prior note. Also see my Table 1 above [C].
- **Buybacks:** net issuance long-short net 0.37%/mo, FF4 net alpha 0.41 (t 2.93), 14.4% turnover, 1963-2013 BT — [NMV](https://mysimon.rochester.edu/novy-marx/research/ToAatTC.pdf) [P]. Long-horizon post-announcement drift is significantly higher where firms actually repurchase [S] — [paper](https://www.cambridge.org/core/services/aop-cambridge-core/content/view/S0022109012000312).
- **Insiders:** Lakonishok-Lee: purchase-sale spread is concentrated in smaller stocks, much weaker for large companies [S]; portfolio of insider purchases 37-47 bps/mo abnormal after size, value and momentum adjustment, gross status unclear [S] — [IBKR summary](https://www.interactivebrokers.com/campus/traders-insight/securities/stocks/what-corporate-insider-buying-can-tell-investors-evidence-from-academic-research/). The same summary reports about 2.1% next-month abnormal return for clustered purchases, attributed to Cohen, Malloy and Pomorski by the search tool; that attribution looks unreliable, so **do not quote it without checking**. Seyhun: costs erode outsider profit, as cited by a 2026 preprint [S] — [arXiv 2602.06198](https://arxiv.org/pdf/2602.06198). LLM tests find underreaction in insider-transaction news: drift coefficient significant, Oct 2021-May 2024 [P] — [Lopez-Lira and Tang](https://arxiv.org/pdf/2304.07619).
- **Short interest:**
  - Rapach, Ringgenberg and Zhou (JFE 2016): aggregate short interest forecasts the market, annual R² 12.89% in-sample and 13.24% out-of-sample, utility gain over 300 bps/yr [S abstract] — [record](https://econpapers.repec.org/RePEc:eee:jfinec:v:121:y:2016:i:1:p:46-65).
  - Hong et al. (NBER 2015): days-to-cover long-short 1.2%/mo, gross; a summary warns frictions would cut this and that these positions lost heavily in the 2008 short ban [S] — [NBER w21166](https://www.nber.org/papers/w21166.pdf), [CXO](https://www.cxoadvisory.com/short-selling/days-to-cover-short-interest-as-a-stock-return-predictor).
  - Boehmer et al.: short selling predicts returns, including on non-event days [S] — [paper](https://core.ac.uk/download/83969469.pdf). URL mapping unverified.

### Inferences
- **Quality's robustness differs between legs.** Long-short RMW faded to Sharpe 0.19 since 2013, yet the big-high-profitability long leg beat the market (IR 0.43). This is consistent with a large-cap quality or growth regime, so don't overread it; it does favour long-only here.
- **Simple recipe (hypothesis, not validated):** profitable large caps, annual or semi-annual rebalance, hold band, point-in-time universe. Compustat-grade data is not needed for a coarse version, but point-in-time fundamentals are the hard part (see feasibility).
- **Insiders:** the signal is free through SEC Form 4 and could be run on long side at low turnover in mid-caps, but evidence weakens for large companies and the net-of-cost record is thin. Worth at most a paper test, gated on the costs.
- **Short interest:** cross-sectional evidence is mostly profitable on the short side (my inference from the DTC construct), so a long-only user gets less. Rapach's aggregate signal is a market timing idea and needs an out-of-sample check after 2014 before use.

### Gaps
- No primary read of Rapach, Hong, Boehmer, Cohen-Malloy-Pomorski or Lakonishok-Lee. No recent buyback ETF record was searched in detail. Rapach post-publication performance not found.
- French's portfolios are not exact for QUAL or MTUM-style products, and turnover of low-variance sorts was not measured.

## Do overnight or calendar effects still pay?

### Takeaway
Probably not in tradable form. The best live test of the night effect failed and closed in 2023. My own CRSP check shows turn-of-month was strong for decades and has been statistically indistinguishable from other days since 2009.

### Cited Findings
- **NightShares, LIVE:** NSPY and NIWM ceased trading July 31, 2023. NSPY had about $3.7m in assets and -6.9% total return since inception versus S&P 500 +22% — [Bloomberg](https://www.bloomberg.com/news/articles/2023-07-19/-night-effect-funds-to-shut-down-with-overnight-returns-elusive) [S], [ETF Stream](https://www.etfstream.com:443/articles/blackout-for-night-effect-etfs) [S]. Short record, and ETF implementation frictions matter.
- **Academic basis:** Cliff, Cooper and Gulen: US equity premium for 1993-2006 came solely from overnight returns [S, reported via search] — [Advisor Perspectives](https://www.advisorperspectives.com/articles/2025/03/11/working-night-shift-still). Lou, Polk and Skouras (JFE): momentum profit overnight, most other anomalies intraday. They caution that costs make these patterns much less attractive — [LSE](https://personal.lse.ac.uk/polk/research/TugOfWar.pdf) [S].
- A blog argues the overnight effect peaked in January 2022 and deteriorated since — [Two Quants](https://twoquants.substack.com/p/trading-the-night-effect) [S, weak, not peer-reviewed].
- **Turn-of-month, academic:** McConnell and Xu (FAJ 2008): 1926-2005 CRSP, persisted in 1987-2005, and appeared in 31 of 35 countries [A] — [record](https://ideas.repec.org/a/taf/ufajxx/v64y2008i2p49-64.html).
- **Turn-of-month, my check [C]:** CRSP market excess returns, gross, turn-of-month = last trading day plus first three — [French daily factors](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_daily_CSV.zip).

| Period | TOM %/yr contribution | Other days %/yr | TOM bp/day | Other bp/day | t(difference) | TOM-only Sharpe |
|---|---|---|---|---|---|---|
| 1926-07 to 1987 | 6.78 | -0.02 | 15.1 | -0.0 | 7.44 | 1.02 |
| 1988 to 2008 | 5.08 | 0.68 | 10.6 | 0.3 | 2.69 | 0.68 |
| 2009 to 2026-09 | 3.36 | 10.92 | 7.0 | 5.4 | 0.38 | 0.43 |
| 2016 to 2026-09 | 2.91 | 10.43 | 6.0 | 5.1 | 0.17 | 0.38 |
| 2021 to 2026-09 | 1.92 | 9.08 | 4.0 | 4.5 | -0.07 | 0.25 |

- **Sell in May:** Bouman and Jacobsen found it in 36 of 37 markets, 1970-98. A CFA blog says it vanishes in the US when October 1987 and August 1998 are excluded; a later out-of-sample test found no weakening [S] — [CFA Institute](https://rpc.cfainstitute.org/blogs/enterprising-investor/2016/dumb-alpha-sell-in-may-and-go-away). It trades rarely, so costs are small, but tax matters.
- Calendar decay after publication, on 2000-2019 data for four indices: many anomalies disappeared, some reappeared [S, bachelor's thesis, weak] — [EUR thesis](https://thesis.eur.nl/pub/53122/Bachelor-Thesis-Wouter-475535.pdf).

### Inferences
- **Turn-of-month is a nice illustration of decay.** The 1988-2008 period is genuine post-publication and still strong, and then the edge fades. A cash-otherwise TOM sleeve would have missed about 11%/yr of excess return since 2009. Result depends on my window definition, which is one reasonable choice among several; other definitions weren't tested.
- **Overnight cost arithmetic (mine, with assumptions):** about 252 round trips a year at 1-2 bp total spread and slippage on SPY is 2.5-5%/yr, plus all gains short-term. Auction orders could lower this. It needs a large edge to break even, and live evidence is negative.

### Gaps
- No peer-reviewed post-2020 overnight study was read. Bogousslavsky's cross-section paper was not found. Alpaca's opening and closing auction order support was not verified in this research. No overnight calculation was run, because that needs open prices.

## Do pairs trading, stat arb or index reconstitution still work?

### Takeaway
No for this user. Simple pairs profits largely vanished after about 2002 per Do and Faff. The S&P 500 index effect has also largely gone. Pairs also need reliable shorting and are operationally demanding at $100k.

### Cited Findings
- **Gatev, Goetzmann, Rouwenhorst (RFS 2006):** up to about 11% annualised excess, self-financing, 1962-2002, gross of most costs, and profits typically exceed conservative costs — [working paper copy](https://c.mql5.com/forextsd/forum/208/Pairs%20Trading%20-%20Performance%20of%20a%20Relative%20Value%20Arbitrage%20Rule.pdf) [P]. Top-20 raw excess fell from 118 to about 38 bp/mo in the later subperiod; risk-adjusted 67 to 42 bp/mo. Implied effective spread 81 bp per trade [P, same].
- **Do and Faff (JFR 2012) [S abstract]:** after commissions, impact and short fees, about 30 bps/mo risk-adjusted in the best well-matched portfolios; 24 bps/mo in top 30% largest stocks. Pairs and industry-relative reversal are "largely unprofitable" post-2002 — [Strathclyde](https://strathprints.strath.ac.uk/41722/), [Western Sydney](https://researchers.westernsydney.edu.au/en/publications/are-pairs-trading-profits-robust-to-trading-costs/).
- **Greenwood and Sammon (JF 2025) [P abstract of working paper; later versions via search]:** S&P 500 addition abnormal return 3.4% in the 1980s, 7.6% in the 1990s, 0.8% over the past decade per the Dec 2022 draft — [NBER w30748](https://www.nber.org/system/files/working_papers/w30748/w30748.pdf). A later draft says 7.4% to 0.3%; deletions -4.6% (1980s), -16.1% (1990s), -12.4% (2000-09), -0.6% (2010-20), and the published version reports about 0.1% for 2010-20 — [JF record](https://ideas.repec.org/a/bla/jfinan/v80y2025i2p657-698.html) [S]. Migrations from S&P MidCap explain much of this.
- **Reversal cost context:** NMV short-run reversal net -1.28%/mo (t -6.02); low-vol industry-relative reversal net 0.19%/mo (t 1.41) as a simple strategy, and significant only when designed to mitigate costs — [paper](https://mysimon.rochester.edu/novy-marx/research/ToAatTC.pdf) [P].

### Inferences
- GGR's "still profitable" reads as an artefact of a sample that ends before the bulk of decay in Do and Faff.
- A market-neutral book's low Sharpe would need leverage to matter, and $100k cannot sustain enough pairs for diversification with low borrow risk (judgement).
- Russell reconstitution remains an open question, but not one a retail daily bot would likely win.

### Gaps
- Did not read Do and Faff (2010, FAJ) in full; [record located](https://research.bond.edu.au/en/publications/does-simple-pairs-trading-still-work/). No modern stat-arb live record exists publicly; hedge fund results were not searched. Russell reconstitution was not searched.

## Do option selling, the variance risk premium, covered calls or put-write give a net edge?

### Takeaway
A premium likely exists, but what it pays is mainly equity-like return with a short-tail profile, and live covered-call funds have lagged the index in bull markets. Alpaca makes the basic trades feasible. At $100k a single SPY put uses most of the account, so ETFs are likely the better wrapper.

### Cited Findings
- **Bondarenko 2016, CBOE-linked, BT [S]:** PUT 10.13% vs S&P 500 9.85%, 1986-2015; vol 10.16% vs 15.26%; Sharpe 0.67 vs 0.47; last 10 years 6.59% vs 7.09%; PUT skew -2.09, so Sharpe flatters it — [Schaeffers](https://www.schaeffersresearch.com/content/analysis/2016/01/29/whats-the-best-way-to-sell-premium). The search tool's attribution to this URL is not fully confirmed. The primary Cboe PDF did not download.
- **Bondarenko 2019, 2006-2018, BT [F, Cboe site]:** vol PUT 10.69%, WPUT 9.48%, S&P 14.32%; max DD -32.7%, -24.2%, -50.9%; longest DD 29, 22, 52 months; average annual **gross** premium 22.1% (PUT) and 37.1% (WPUT) — [Cboe](https://www.cboe.com/insights/posts/new-research-shows-options-based-strategies-can-generate-higher-gross-premiums-with-less-volatility-over-traditional-asset-classes). Cboe sells these products, so it is an interested party.
- **Israelov and Nielsen (FAJ 2015) [A]:** covered calls earn equity and volatility premia, plus an uncompensated short reversal-like exposure; a modified version had a better Sharpe — [AQR](https://aqr.com/library/journal-articles/covered-calls-uncovered). AQR authors.
- **Covered-call ETFs, LIVE [S, low quality, mixed dates; verify]:**
  - XYLD about 5.1%/yr 5-year vs VOO 10.9% — [TipRanks](https://www.tipranks.com/news/article/why-simple-sp-500-etfs-can-outperform-this-12-4-yielding-etf).
  - 2023: JEPI 9.8%, XYLD 11.0%; 37-42% of S&P 500 return. — [Benzinga](https://benzinga.com/opinion/24/10/41338397/my-100-000-dividend-portfolio-decision-jepi-spyi-or-xyld).
  - QYLD about 7.01%/yr for 5 years to Mar 2026 — [GOtrade](https://heygotrade.com/en/blog/covered-call-etfs-2026-jepi-jepq-qyld-comparison/).
  - 2022 was the counter-case, with JEPI and QYLD beating their indices by about 15 and 13 points — same source set.
- **Alpaca access:**
  - Level 1 covered call and cash-secured put; Level 2 adds long calls and puts; Level 3 spreads, straddles, butterflies, condors, other multi-leg — [Alpaca support](https://alpaca.markets/support/what-option-levels-or-tiers-do-you-provide) [F].
  - Multi-leg orders must have all legs covered within the order and cannot include an equity leg; rolling a short or a calendar in a single order creates a restricted uncovered leg — [Alpaca docs](https://docs.alpaca.markets/us/docs/options-level-3-trading) [F]. Live multi-leg dates to Feb 25, 2025 — [changelog](https://docs.alpaca.markets/us/v1.1/changelog/multi-leg-level-3-options-are-now-available-in-trading-api-and-dashboard) [S].
  - Data: Basic plan has indicative options pricing only; OPRA requires Algo Trader Plus at $99/month — [Alpaca docs](https://docs.alpaca.markets/us/docs/about-market-data-api) [S].
  - Fees: support page (Jan 2026) only points to the Brokerage Fee Schedule — [Alpaca](https://alpaca.markets/support/what-are-the-fees-associated-with-options-trading) [F]. Third-party says $0 per contract, exchange fees extra, as checked Oct 2026 — [QuantWheel](https://quantwheel.com/marketplace/brokers/alpaca) [S]. Verify on the fee schedule.

### Inferences
- **Sizing is a real constraint.** With the S&P 500 at 7,580 on Oct 30, 2026 (prior note), a cash-secured SPY put is roughly $75k of collateral, so $100k holds one contract, with no strike or expiry laddering. Single-stock puts diversify poorly and add earnings gap risk. Small-notional index options were not verified as available.
- **Paid data bites:** $99 x 12 = $1,188/yr, or 1.19% of a $100k account, is larger than any plausible edge unless the strategy needs it for other reasons.
- **Index backtests assume mid-like fills.** Real spreads matter most in weekly rolls, so I'd haircut WPUT more than PUT (judgement).
- **Compare at equal beta.** Put-write beta is well below 1 (WPUT 0.54 from Cboe; PUT's was not shown in what I read). A low-beta equity plus T-bill mix is the fair benchmark, and this diminishes the apparent Sharpe edge (judgement; not computed).
- **Rank:** only a modest, ETF-based risk-reducing equity replacement. Not an "income" strategy, and not an alpha source. The 2020 and 2008 style gap risk is the failure mode, and stops don't help.

### Gaps
- Israelov's "Pathetic Protection" not found. PUTW's live record not retrieved, and post-2018 PUT figures unavailable. No retail-spread study on the VRP net of costs found. Tax treatment (including Section 1256 vs equity options) not researched. Alpaca SPX/XSP availability and historical options-data depth unverified; one unofficial source says history starts about Feb 2024, which, if right, would make long backtests on Alpaca alone impossible.

## Are managed futures or crypto trend accessible diversifiers?

### Takeaway
Managed futures are accessible through ETFs and are a plausible diversifier, but the live record is short and has a rough patch. Crypto trend has weak evidence after costs, and Alpaca's published-tier taker fees are high for an active design.

### Cited Findings
- **Long history:** see prior note, Hurst et al. hypothetical 1880-2013; 7.9% net, Sharpe 0.62 for 2000-13. Conflict from Huang et al. also there.
- **LIVE, all snapshots from promoters or press [S]:** DBMF +7.71% NAV Q1 2026 vs SG CTA +7.42%; 1-year 25.88% vs 10.03% — [iMGP commentary](https://www.imgp.com/us/insight-article/imgp-dbi-managed-futures-strategy-etf-first-quarter-2026-commentary/). DBMF 18.15% YTD at Oct 16, 2026 — [Yahoo](https://ca.finance.yahoo.com/quote/DBMF/performance/). KMLM +13% YTD and +16% 1-year as of about May 2026 — [24/7 Wall St](https://247wallst.com/investing/2026/05/23/dbmf-is-quietly-beating-the-60-40-portfolio-in-2026-and-this-3-billion-fund-leads-the-pack/). SG CTA down over 8% by late May 2025 — [Alternatives Watch](https://www.alternativeswatch.com/2025/06/02/trend-following-hedge-funds-endure-more-pain-societe-generale-indices/).
- **Futures on Alpaca:** my searches found nothing confirming a retail futures offering. Treat as unavailable until checked; this is absence of evidence only.
- **Crypto trend:**
  - Liu and Tsyvinski (RFS 2021): strong time-series momentum; returns have little exposure to common stock and macro factors [A] — [record](https://econpapers.repec.org/RePEc:oup:rfinst:v:34:y:2021:i:6:p:2689-2727.).
  - **Conflict:** an Annals of Operations Research study finds no out-of-sample predictability for Bitcoin [S] — [Springer](https://link.springer.com/10.1007/s10479-019-03357-1). A walk-forward preprint found no attractive Sharpe, assuming negligible costs [S] — [arXiv 2009.12155](https://arxiv.org/pdf/2009.12155v1.pdf).
  - A 2026 preprint claims Sharpe 2.41, max DD -12.7% over 2022-24 on 150+ pairs [S; unreviewed, short sample] — [arXiv 2602.11708](https://arxiv.org/html/2602.11708v1).
  - Alpaca crypto: third-party lists 15/25 bps maker/taker under $100k monthly volume [S]; official docs location, table not read — [Alpaca docs](https://docs.alpaca.markets/us/docs/crypto-fees).

### Inferences
- **Fund snapshots are selected at a good time** (2026 YTD is strong and they are promotional). Do not extrapolate.
- **Crypto:** 50 bps round trip at taker rates means a system making 20 round trips a year pays about 10% of capital deployed (my arithmetic). Any sleeve should be small, treated as speculative risk, and judged only after a fee-aware walk-forward test.

### Gaps
- Multi-year DBMF, KMLM and CTA calendar returns could not be reconciled; PortfoliosLab's table was unclear. SG Trend's 2022-24 numbers not retrieved. No peer-reviewed crypto trend result net of costs was found.

## How far do ML and LLM signals survive realistic constraints?

### Takeaway
Gross results are impressive and cost-unaware. Under realistic constraints, ML profit falls sharply, and is concentrated in hard-to-trade stocks. Cost-aware recent work is more positive but contested. LLM news drift had a strong gross Sharpe with rapid decay, and is uneconomic above about 20 bps round trip. No live record supports either for a retail trader.

### Cited Findings
- **Gu, Kelly, Xiu (working paper for RFS 2020) [P]:** 1957-2016, gross; NN value-weighted long-short Sharpe 1.35, equal-weighted 2.45; S&P timing Sharpe 0.77 vs 0.51. NN4 max DD 51.8% VW and 14.7% EW; monthly turnover above 100% in the NN spread portfolios — [NBER w25398](https://www.nber.org/papers/w25398.pdf). Table layout was scrambled in extraction, so treat turnover as approximately 120-125% VW.
- **Avramov, Cheng, Metzker (Mgmt Sci 2023) [P]:** 1987-2017.
  - Value-weighted long-short 1.56%/mo for GKX; FF6-adjusted 0.92%.
  - FF6-adjusted return is 66% lower excluding microcaps, 53% lower excluding non-rated firms, and 78% lower excluding distressed firms. None of the deep-learning methods is significant at 5% after excluding distressed firms.
  - Monthly long-short turnover at least 87% for GKX (163%, 113% and 148% for the other methods), so strategies "would struggle" under reasonable costs.
  - Long positions tend to be small, value, illiquid, low price, low coverage. Yet signals are profitable on the long side and post-2001 — [paper](https://si-cheng.net/wp-content/uploads/2023/05/2023-ms-avramov_cheng_metzker-machine-learning-vs.-economic-restrictions.pdf).
  - Press figures (62%, 68%, 80%) differ from the above; use the paper's [Press](https://www.finews.asia/finance/32603-cuhk-ai-based-stock-picking-overrated) [S].
- **Azevedo, Hoegner, Velikov (working paper) [S]:** 320 anomalies, OOS from Jan 2005. Net monthly returns up to 1.42%, one-sided turnover 60-70%, frictions cut performance 13-40% (or more than half, depending on summary and baseline). One-layer gross/net Sharpe 0.94/0.84, but average Sharpe fails to beat the market — [Quantpedia](https://quantpedia.com/the-expected-returns-of-machine-learning-strategies/), [CXO](https://www.cxoadvisory.com/?p=45244), [ESSEC](https://essec-amundi-chair.essec.edu/webinars/webinar-4-may-2026). **Conflicts in tone with Avramov et al.**
- **Jensen, Kelly, Malamud, Pedersen [A, F]:** net Sharpe falls with risk; cost-agnostic ML relies on fleeting small-scale characteristics and has poor net returns; cost-aware weights do better. Forthcoming RFS per SFI listing — [AQR](https://www.aqr.com/Insights/Research/Working-Paper/Machine-Learning-and-the-Implementable-Efficient-Frontier), [SFI](https://sfi.ch/en/publications/machine-learning-and-the-implementable-efficient-frontier). Net numbers not seen. My reading is that this method relies on data and cost models a retail trader is unlikely to have.
- **Lopez-Lira and Tang (v6, Oct 2025) [P]:** 4,123 US stocks, Oct 2021-May 2024, post-knowledge-cutoff GPT-4.
  - Overnight-news drift: long-short 34 bps/day gross, Sharpe 2.97. **Long leg 8 bps/day, Sharpe 0.78; short leg 26 bps/day, Sharpe 2.01.** Non-tradable initial reaction hit rate 93.3% (overnight) and 88.8% (intraday); drift hit rate 58% and 55%.
  - Sharpe by period: 6.54 in 2021Q4, 3.68 in 2022, 2.33 in 2023, 1.22 for Jan-May 2024.
  - Turnover about 190%/day; 46%/day at 25% rebalancing. Cumulative return over 300% at 5 bps round trip, above 100% at 10 bps, unprofitable at 20 bps. At 10 bps, Sharpe 1.29 (100% rebalance) or 1.34 (25%).
  - Authors say this is feasible only for low-cost participants such as market makers — [arXiv](https://arxiv.org/pdf/2304.07619).
  - Footnote stresses post-cutoff samples are needed to avoid look-ahead (Sarkar and Vafa; Lopez-Lira, Tang, Zhu) [P]. **Important for any backtest using an LLM on historical news.**
- **AIEQ, LIVE:** NAV total return at Sep 30, 2026: 5-year 4.3%, 3-year 18.5%, since inception 9.4%; beta 0.96 — [ETFRC](https://www.etfrc.com/AIEQ) [F]. Compare market 13.45% for Jan 2021-Sep 2026 [C], a slightly different window. Fee 0.80% [S] — [PortfoliosLab](https://portfolioslab.com/tools/stock-comparison/AIEQ/SPY). One commercial product, weak inference.

### Inferences
- **For a long-only $100k bot, the relevant LLM figure is the long leg:** 8 bps/day gross, before about 190%/day turnover at any non-trivial cost. Removing the short leg removes most of the edge.
- **LLM decay is itself the warning.** That sample shows a rapidly closing window, so today's return may be below the last reading. Models and news vendors are easy to access, and no moat exists for retail. Any backtest with a newer model on older news suffers memorisation bias, so it needs a truly forward test.
- **ML on 63 names can't reproduce any of this.** The literature's edge comes from thousands of stocks, many illiquid, with 94+ characteristics. With a small universe, one can only overfit. If ML is tried, use point-in-time data for at least the S&P 500 members, cost-aware objective, and low turnover, and benchmark against simple quality-plus-momentum.

### Gaps
- **No independent replication of Lopez-Lira and Tang was retrieved,** despite search; only their own later version. I read intro and strategy sections, not the appendices. Full Azevedo et al. and JKMP texts not read. No live, net LLM retail record found. Alpaca's news feed coverage and licensing were not checked.

## Which strategies are feasible long-only or with shorting at $100k, and which need paid data?

### Takeaway
Most of what survives can be run long-only with free or cheap data at $100k. The gap is point-in-time fundamentals and a survivorship-free universe, which is the data the failed composite lacked. Shorting on Alpaca is cheap for easy-to-borrow names, but the strategies that need it have weak net evidence.

### Cited Findings
- **Shorting on Alpaca:** opens shorts in easy-to-borrow names; $0 borrow on ETB for Trading API users; an open short order in a stock that turns HTB overnight is cancelled before the open — [support](https://alpaca.markets/support/short-selling-fees) [S]. HTB trading with API locates and displayed fees now exists — [blog](https://alpaca.markets/blog/htb-trading-api-locates/) [S]. Older forum and blog items conflict and appear superseded.
- **Data:** Basic: free, real-time IEX, 15-minute delayed SIP, indicative options; Algo Trader Plus $99/mo, full SIP and OPRA — [docs](https://docs.alpaca.markets/us/docs/about-market-data-api) [S]; a third-party source supplies some plan details and could be stale. Full SIP older than 15 minutes is accessible on Basic through `delayed_sip` per an Alpaca forum reply [S] — [forum](https://forum.alpaca.markets/t/how-to-get-the-current-market-price-of-an-option-shown-in-alpaca-ui/14769). Exact URL mapping unconfirmed.
- **Research data:** Ken French's library is free and current to Sep 2026 [C verified]; Open Source Asset Pricing offers code and data for predictors — [SSRN](https://papers.ssrn.com/abstract=3604626) [S].

### Inferences

**Table 3: feasibility (my assessment, except where cited above).**

| Family | Long-only? | Needs shorts? | Data need | Paid data needed? | Verdict at $100k |
|---|---|---|---|---|---|
| Index | Yes | No | None | No | Run |
| Quality/profitability, via ETF | Yes | No | None | No | Run if tilt wanted |
| Quality/profitability, DIY | Yes | No | Point-in-time fundamentals, membership | **Yes, in practice** for a credible backtest | Prefer ETF first |
| Low vol | Yes | No | Prices; survivorship-free universe | Membership data only | ETF or simple DIY |
| Long-only momentum | Yes | No | Survivorship-free prices | Partly | ETF or monthly DIY |
| Net issuance / buybacks | Yes, weaker | Optional | Share counts or filings | Point-in-time source | Paper test |
| Insider buying | Yes | Optional | Form 4 via EDGAR (free, from general knowledge) | No, but parsing work | Paper test |
| Short interest | Partly | Mostly | FINRA or exchange data; timely borrow data | Likely | Avoid as stock signal |
| PEAD and revisions | Weak | L/S typical | Estimates, e.g. I/B/E/S | **Yes** | Avoid |
| Overnight, turn-of-month | Yes | No | Prices | No | Avoid |
| Pairs and stat arb | No | **Yes** | Clean intraday or daily; borrow | Likely | Avoid |
| Put-write, covered call, via ETF | Yes | No | None | No | Optional risk tool |
| Put-write, DIY | Yes | No | OPRA quotes | **Yes, $99/mo minimum** | Avoid at this size |
| Managed futures | Via ETF | Inside fund | None | No | Optional diversifier |
| Crypto trend | Yes | No | Free crypto bars | No | Small speculative test only |
| ML ranking | Yes, weaker | L/S typical | Rich point-in-time characteristics | **Yes** | Research only |
| LLM news | Weak | Mostly short-side edge | Real-time news, LLM API | **Yes** | Forward paper test only |

- **The composite's most fixable flaw is the universe,** not the signal library. Hand-picked names plus 2020-26 tuning was implicated in the prior notes, and every result here depends on broad, point-in-time universes. A held-out test without one can mislead either way.
- **Suggested next test (not advice):** benchmark the current bot in the same 2011-2020 window against SPY total return, a same-drawdown SPY/cash mix, French big high-profitability and low-variance, net of a cost assumption. If the bot can't beat a simple tilt, retire it from the live slot and make it research only.
- **Honest answer to "what's best?":** low cost, broad, long-held exposure, one or two simple premia added only if pre-registered, and no reliance on a retail-discovered edge. Operational simplicity is itself a benefit given the bot's operational history (rogue process, per project memory).

### Gaps
- Costs and coverage of specific point-in-time vendors (Norgate, Sharadar, CRSP via a university) not researched. Princeton access to WRDS/CRSP may be an option; I did not verify this.
- Alpaca's margin interest rate, fractional-share rules for factor baskets, and auction-order support were not checked.
- I was unable to find any study measuring actual retail algorithmic traders' net returns by strategy family.
