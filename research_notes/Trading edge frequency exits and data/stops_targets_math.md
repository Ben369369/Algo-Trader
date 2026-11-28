# Fixed stop-loss and fixed take-profit, repeated many times: math, evidence and simulation

STATUS: complete. Research date 2026-11-01.

Reading key. **[THEORY]** = derived mathematically and, where stated, verified by my Monte Carlo. **[MEASURED]** = my simulation on real prices. **[LITERATURE]** = published source, linked. Measured numbers come from scripts in the temporary scratch folder `C:/Users/benon/AppData/Local/Temp/claude/c--Users-benon-OneDrive---Princeton-University-Desktop-tradingbot/d6a31979-2e21-48f1-9f92-d4c8b5c47e52/scratchpad/edge/` (math_mc.py, trades.py, tsum.py, robust.py, ports.py, post.py, minute.py and their .out files). No project file other than this note was changed; no broker order was placed, cancelled or changed; only market data was read.

Method used for all real-data runs [MEASURED]:
- Prices: Yahoo split- and dividend-adjusted daily OHLC, entries 2010-01-05 to 2026-10-30, needing 253 bars of history. Universes: the bot's 63 hand-picked stocks; 43 broad ETFs (SPY, QQQ, RSP, 11 sector funds, AGG, IEF, TLT, SHY, plus IWM, DIA, MDY, VTI, EFA, EEM, VEA, VWO, EWJ, FXI, GLD, SLV, DBC, USO, VNQ, HYG, LQD, EMB, TIP, XBI, SMH, KRE, XHB, XOP, GDX).
- Execution: signal at close, entry at next open. Stop and target set from entry price. Same-bar ambiguity: stop first. A gap through a barrier fills at the open, including gaps through a target. Time cap 252 trading days. Costs 5, 10, 20 bp per side (also 0 as a control).
- Grid: T and S each in 1, 2, 3, 5, 8, 10, 15, 20% (64 cells) and each in 0.5, 1, 1.5, 2, 3, 4, 6, 8 x ATR(14) (64 cells), 128 cells.
- Entries: (a) random, the placebo; (b) trend, close above SMA200 and SMA50 above SMA200; (c) 12-1 momentum, top decile for trade-level tests and highest available rank for portfolios.
- Trade-level test: every eligible symbol-day is an entry (stocks 260,729 random, 162,037 trend, 28,773 momentum; ETFs 177,892, 115,160, 21,160). Confidence intervals: moving-block bootstrap on 6-month blocks of entry months, 2,000 draws.
- Portfolio test: 10 equal slots for stocks, 5 for ETFs, refilled at the next open, idle cash earning ^IRX, 20 random seeds for random and trend entries, one deterministic run for 12-1. Sharpe is on excess over ^IRX.
- Fair benchmark: "matched time exit" is the same entry rule and seeds, exit after a fixed number of days, blended so turnover and the cost bill match the barrier cell.

**Variants tested, for multiple-testing purposes:** trade level 768 panels (128 x 3 x 2); portfolio 140 rules (128 barrier + 12 time-only) x 3 x 2 x 4 costs = 3,360 configurations, 45,920 simulations with seeds; re-entry sleeves 162 cells x 2 re-entry modes x 2 universes x 4 costs = 2,592; demeaned and shuffled null 64 cells x 2 universes x 41 datasets; intraday 25 cells x 2 modes. Roughly 7,000 reported configurations before seeds.

**Failed, skipped or replaced runs:**
- First Monte Carlo had the discrete-barrier correction in the wrong direction (P off by up to 1.5 points). Caught because it disagreed with the closed form. Fixed and rerun; only fixed numbers appear here.
- First gap Monte Carlo filled intraday at the barrier level instead of the sub-step price, which falsely produced non-zero expectancy. Fixed.
- First matched benchmark reassigned holding periods across different names, which overstated the benchmark because barriers exit high-volatility names sooner. Replaced by same-name, same-year reassignment.
- First portfolio benchmark used the nearest single time exit. For very short cells this mismatched turnover and produced a false "significant" result (ETF momentum, 0.5/0.5 ATR, p = 0.002, +13%/yr). Replaced with a turnover-matched blend. The p-value then rose above 0.2. This is a good example of how easily a false edge appears.
- Kaminski & Lo full PDF returned HTTP 429 from MIT DSpace. I used the abstract page and secondary summaries, not the paper's text.
- Lei & Li 2009 and Zhang 2001 full texts were not read (abstracts and summaries only). The Lopez de Prado 2018 book itself was not read; I read his paper on the same material.
- Delisted-stock data was not available, so no survivorship-free test was possible.

## Does repeated fixed-target, fixed-stop trading create an edge?

### Takeaway
No. Across about 7,000 configurations, no T/S pair beat a matched time exit after multiple-testing correction, on any universe or entry rule. On average, barrier cells lost about 2 to 5 percentage points of CAGR a year to the matched time exit, with a small and inconsistent change in drawdown. Positive results in the tables are the drift of the assets held, and on the 63-stock universe that drift is inflated by survivorship.

### Cited Findings
**Random entries, the placebo, are profitable on this universe, which is the warning sign [MEASURED]**
- Random entries on the 63 stocks earn +3.6 bp/day net at 5/5 and +5.8 bp/day at 20/20, at 10 bp a side, 95% CI 4.27 to 7.17 for 20/20. With no skill at all, 54 of the 64 cells have a positive point estimate. This is stock drift, not exit skill. Time-only holding of the same random entries earns +6.3 bp/day at 21 days and +8.1 bp/day at 252 days.

Net bp/day at 10 bp a side, 63 stocks, random entries [MEASURED]:

| T \ S | 1% | 2% | 3% | 5% | 8% | 10% | 15% | 20% |
|---|---|---|---|---|---|---|---|---|
| 1% | -18.91 | -10.27 | -6.16 | -2.35 | 0.13 | 1.09 | 2.44 | 3.03 |
| 2% | -7.97 | -2.83 | -0.87 | 1.15 | 2.48 | 3.19 | 4.07 | 4.44 |
| 3% | -4.17 | -0.32 | 1.02 | 2.47 | 3.40 | 3.96 | 4.60 | 4.89 |
| 5% | -0.88 | 1.85 | 2.77 | 3.62 | 4.35 | 4.74 | 5.13 | 5.39 |
| 8% | 1.08 | 3.04 | 3.68 | 4.25 | 4.81 | 5.12 | 5.40 | 5.62 |
| 10% | 1.77 | 3.41 | 3.98 | 4.46 | 4.95 | 5.23 | 5.53 | 5.70 |
| 15% | 2.88 | 4.00 | 4.37 | 4.66 | 5.06 | 5.31 | 5.60 | 5.74 |
| 20% | 3.37 | 4.24 | 4.52 | 4.81 | 5.20 | 5.42 | 5.67 | 5.81 |

The pattern is the formula g = drift - c_rt / E[tau]: tight cells lose to costs, and the surface flattens at the stock's drift as barriers widen. No interior optimum appears, and the best cell is in the corner of the grid.

**Removing drift removes the profit in every cell [MEASURED]**
- I rescaled each name's overnight and intraday returns to mean zero, keeping real path structure. Gross expectancy (before any cost) is then negative in all 64 cells for both universes: stocks -6.4 to -201.6 bp/trade, ETFs -4.9 to -209.9 bp/trade. Per day that is -0.69 to -8.71 bp on stocks and -0.39 to -1.20 bp on ETFs. Time-only holds on the same data are -0.00 to -0.31 bp/day on stocks and -0.00 to -0.22 bp/day on ETFs.
- The bar-level fill itself costs money: on demeaned data the barrier fill is worse than holding to that day's close in all 64 stock cells, by up to 16.5 bp/trade. ETF cells are mixed, ranging -10.0 to +2.6 bp/trade.
- Caveat on the shuffled null: shuffling dates did not produce an exact zero (it ranged -14.4 to +34.2 bp/trade on stocks), because bar shape and overnight/intraday correlation survive shuffling. The real-versus-null z-scores (mean -2.36 on stocks, -3.26 on ETFs; 46 and 62 of 64 cells beyond |2|) say real paths are worse for barriers than shuffled ones, but do not treat the exact z values as precise. Forty shuffles is also a small number.

**Portfolio results at 10 bp a side, 2010-2026 [MEASURED]**

Reference: SPY CAGR 13.9%, Sharpe 0.77, MaxDD -34%. Equal-weight, no cost: 63 stocks 19.1%, 0.96, -37%; 43 ETFs 9.8%, 0.65, -30%.

| Universe, entry | Cell | CAGR | Sharpe [95% CI] | MaxDD | Net win % | Trades/yr | Mean hold (days) | Matched time exit CAGR / Sharpe / MaxDD | Mean return difference, %/yr [95% CI] |
|---|---|---|---|---|---|---|---|---|---|
| Stocks, random | 5/5 | 9.5% | 0.63 [0.16, 1.08] | -28% | 56 | 220 | 11.4 | 13.1% / 0.70 / -35% | -3.9 [-6.5, -1.5] |
| Stocks, random | 10/5 | 12.7% | 0.80 [0.30, 1.27] | -30% | 42 | 119 | 21.2 | 16.0% / 0.83 / -31% | -3.5 [-6.2, -1.0] |
| Stocks, random | 5/10 | 12.3% | 0.77 [0.29, 1.22] | -30% | 74 | 125 | 20.0 | 15.8% / 0.82 / -31% | -3.6 [-6.2, -1.1] |
| Stocks, random | 1/20 | 7.8% | 0.51 [0.08, 0.93] | -26% | 97 | 309 | 8.1 | 10.4% / 0.56 / -39% | -3.0 [-5.6, 0.0] |
| Stocks, random | 20/20 | 14.6% | 0.85 [0.36, 1.31] | -34% | 69 | 21 | 115.6 | 18.3% / 0.94 / -37% | -3.6 [-5.7, -1.5] |
| Stocks, random | 3/2 ATR | 13.4% | 0.74 [0.24, 1.19] | -35% | 47 | 176 | 14.3 | 14.4% / 0.76 / -33% | -1.1 [-3.2, +0.7] |
| Stocks, random | 8/8 ATR | 16.3% | 0.88 [0.40, 1.32] | -35% | 68 | 23 | 106.4 | 18.3% / 0.94 / -37% | -1.8 [-3.2, -0.4] |
| Stocks, trend | 10/5 | 10.4% | 0.68 [0.18, 1.19] | -25% | 41 | 112 | 22.4 | 14.7% / 0.80 / -28% | -4.3 [-7.4, -1.6] |
| Stocks, trend | 20/20 | 14.6% | 0.88 [0.35, 1.42] | -33% | 70 | 20 | 123.0 | 19.2% / 0.98 / -35% | -4.4 [-7.0, -2.0] |
| Stocks, trend | 8/8 ATR | 16.7% | 0.94 [0.43, 1.48] | -32% | 69 | 23 | 105.3 | 19.0% / 0.98 / -35% | -2.2 [-4.3, -0.1] |
| Stocks, 12-1 | 5/5 | 6.8% | 0.36 [-0.01, 0.75] | -37% | 54 | 361 | 7.0 | 14.4% / 0.62 / -37% | -7.8 [-11.1, -3.9] |
| Stocks, 12-1 | 10/5 | 15.1% | 0.70 [0.30, 1.15] | -30% | 40 | 206 | 12.2 | 19.8% / 0.80 / -34% | -4.7 [-8.2, -1.1] |
| Stocks, 12-1 | 20/20 | 23.6% | 0.98 [0.62, 1.45] | -29% | 70 | 33 | 76.8 | 24.2% / 0.94 / -30% | -1.0 [-4.0, +1.8] |
| Stocks, 12-1 | 8/8 ATR | 23.7% | 0.95 [0.59, 1.46] | -32% | 69 | 24 | 103.9 | 23.0% / 0.91 / -31% | +0.3 [-3.2, +3.7] |
| ETFs, random | 5/5 | 4.4% | 0.43 [-0.07, 0.95] | -22% | 59 | 37 | 33.9 | 8.1% / 0.54 / -30% | -4.2 [-7.0, -1.4] |
| ETFs, random | 20/20 | 7.6% | 0.56 [0.09, 1.04] | -26% | 70 | 7 | 180.3 | 9.2% / 0.61 / -31% | -1.8 [-3.2, -0.3] |
| ETFs, random | 6/3 ATR | 8.2% | 0.56 [0.10, 1.02] | -33% | 44 | 33 | 38.3 | 8.2% / 0.55 / -29% | -0.1 [-1.4, +1.4] |
| ETFs, trend | 5/5 | 3.3% | 0.26 [-0.21, 0.77] | -23% | 57 | 35 | 34.6 | 7.3% / 0.49 / -28% | -4.3 [-7.2, -1.2] |
| ETFs, trend | 8/8 ATR | 5.5% | 0.40 [-0.06, 0.93] | -22% | 65 | 12 | 100.7 | 7.8% / 0.51 / -30% | -2.4 [-4.6, -0.3] |
| ETFs, 12-1 | 5/5 | 6.5% | 0.37 [-0.08, 0.81] | -35% | 56 | 107 | 11.7 | 9.1% / 0.46 / -46% | -3.2 [-7.4, +0.5] |
| ETFs, 12-1 | 8/8 ATR | 14.9% | 0.72 [0.25, 1.16] | -38% | 69 | 13 | 98.1 | 11.1% / 0.54 / -35% | +3.2 [0.0, +6.4] |

Random and trend rows use the seed-mean series, so Sharpe is somewhat higher than a single seed. The ETF 12-1 8/8 ATR row is the best-looking cell in this table and is one of 128 tried; it does not survive the reality check below.

Cells beating the matched time exit out of 128, at 10 bp a side (at 0 bp in brackets) [MEASURED]:

| Universe, entry | On Sharpe | On CAGR | Shallower MaxDD | Mean dCAGR, pct pts | Reality check p, studentised, 10 bp (0 bp) |
|---|---|---|---|---|---|
| Stocks, random | 8 (42) | 3 (2) | 84 (97) | -3.0 (-3.4) | 0.997 (0.997) |
| Stocks, trend | 12 (33) | 3 (3) | 86 (101) | -3.1 (-3.4) | 0.993 (0.989) |
| Stocks, 12-1 | 8 (15) | 1 (1) | 57 (77) | -5.5 (-6.4) | 0.999 (0.998) |
| ETFs, random | 17 (34) | 18 (15) | 78 (95) | -1.9 (-2.0) | 0.773 (0.808) |
| ETFs, trend | 2 (19) | 13 (13) | 64 (82) | -2.3 (-2.3) | 0.791 (0.828) |
| ETFs, 12-1 | 34 (46) | 34 (34) | 63 (75) | -1.7 (-2.0) | 0.333 (0.358) |

White-style reality check with stationary block bootstrap, 21-day mean block, 1,000 draws. Null: no cell beats its matched time exit. No universe rejects it. At 10 bp, naive per-cell t > 2 occurred in 1 of 768 cell tests and t < -2 in 305 of 768.

**Literature agrees on the mechanism [LITERATURE]**
- Kaminski & Lo: under a random walk, stop-loss rules lower expected return; momentum or regime-switching can make them add value — [DSpace abstract](https://dspace.mit.edu/handle/1721.1/114876); [CXO summary](https://www.cxoadvisory.com/?p=1809). The summary quotes the working paper: "Under the Random Walk Hypothesis, simple stop-loss rules always depress expected return." The published abstract reports that "at longer sampling frequencies, certain stop-loss policies can increase expected return while substantially reducing volatility."
- Their working-paper monthly test 1950-2004 outperformed by 0.5% to 1.0% per month during stopped-out periods, before frictions, by rotating into long-term bonds — [CXO summary](https://www.cxoadvisory.com/?p=1809). That is a market-level stop with a defined alternative asset, not per-stock T/S trading.
- Lei & Li 2009: stop rules neither reduce nor increase losses relative to buy-and-hold once returns are extended to possible future paths; value is mainly risk reduction — [journal abstract](https://openjournals.libs.uga.edu/fsr/article/view/4933). Trailing stops reduced risk over the full sample while fixed stops did so only in some decades, per a secondary summary — [CXO](https://www.cxoadvisory.com/technical-trading/using-trailing-stop-losses-to-reduce-risk).
- Dai, Marshall, Nguyen & Visaltanachoti 2019, 25,997 US stocks including delisted names, 1926-2016: trailing stops had lower gross returns and lower volatility, mostly lower gross Sharpe, reduced tail risk, and very high turnover at tight stops — [CXO summary](https://www.cxoadvisory.com/technical-trading/trailing-stop-loss-effectiveness-for-stocks).
- Han, Zhou & Zhu: a 10% stop applied to a monthly momentum long-short raised average return from 0.99% to 1.69% a month and Sharpe from 0.165 to 0.369, and cut the worst month from -49.79% to -11.36% — [paper](https://forum.valuepickr.com/uploads/short-url/pZjwmAYhGmHwiZhz9LPbZW5yR6r.pdf). Stops were filled at the level or at the open if gapped through, and their worst winners-portfolio month is -12.87%, past the 10% level. Practitioner critics stress trading costs — [Alpha Architect](https://alphaarchitect.com/2016/08/taming-the-momentum-roller-coaster-fact-or-fiction/). This setting differs from fixed T/S on long-only names: it is long-short, has no take-profit, and the portfolio is re-formed monthly.

### Inferences
- A fixed T/S rule is an exit rule, and an exit rule is not a source of return. It changes how a position's return is distributed and how long capital is exposed, not where drift comes from.
- Drawdown reduction is the only benefit that recurs, and it is weak: at 10 bp, 57 to 86 of 128 cells were shallower than the matched exit, and the mean change across the six panels was only -2.1 to +1.7 points. It is paid for with lower CAGR. Treat it as a small, costly form of risk reduction, not protection. I did not determine what share of it comes from reduced exposure.

### Gaps
- No delisting-adjusted data, so all stock results are upper bounds.
- Costs are flat per side. Slippage on stop orders is likely worse than on limit-target orders and is not separately modelled, beyond gap fills.

## What does it do to win rate, and why is win rate not evidence of edge?

### Takeaway
Win rate is set mainly by the ratio S/(T+S). You can purchase almost any win rate by widening the stop relative to the target, with no change in expected return. Measured win rates track that formula, and a 97% win-rate cell had among the worst portfolio returns.

### Cited Findings
**[THEORY, verified by Monte Carlo]**
- Driftless price: by optional stopping, E[P_tau] = P_0, so p*T - (1-p)*S = 0 and p = S/(T+S). Expectancy is zero before costs for all T and S.
- Required win rate with round-trip cost c: p_req = (S + c)/(T + S). Example at c = 20 bp: 5/5 needs 52.0%; 1/20 needs 96.2%; 20/5 needs 20.8%.
- Monte Carlo at 2% daily volatility, 200,000 paths: for m = 0, 2/10 gave P = 0.8326 against 0.8333 from the formula, and 20/5 gave 0.1989 against 0.2000; expected return was within about 2 standard errors of zero. The tightest cells (T or S of 1-2%, at 96 sub-steps a day) carry a discretisation bias of up to about 1 bp/trade (for example -1.0 bp at 2/2, about 2.5 standard errors).

**[MEASURED] Win rate on real data, random entries, gross**

| T \ S | 1% | 2% | 5% | 10% | 20% |
|---|---|---|---|---|---|
| 1%: actual (theory) | 46.0 (50.0) | 65.8 (66.7) | 84.6 (83.3) | 92.7 (90.9) | 96.9 (95.2) |
| 2% | 34.3 (33.3) | 52.4 (50.0) | 74.6 (71.4) | 87.0 (83.3) | 94.2 (90.9) |
| 5% | 19.7 (16.7) | 33.5 (28.6) | 56.8 (50.0) | 74.9 (66.7) | 87.6 (80.0) |
| 10% | 12.4 (9.1) | 22.4 (16.7) | 42.8 (33.3) | 62.9 (50.0) | 79.4 (66.7) |
| 20% | 8.2 (4.8) | 15.3 (9.1) | 32.0 (20.0) | 51.9 (33.3) | 70.1 (50.0) |

- The excess over theory grows with barrier width because drift has longer to act. On demeaned stocks the win rate falls back to about or below theory: 5/5 is 47.8%, 10/10 is 45.9% and 20/20 is 44.3%, against 50% for each. I did not decompose the shortfall; gap fills, time-cap exits and skew are all candidates.
- The placebo shows win rate does not measure skill: random entries at 1/20 won 96.9% of the time on stocks and 95.1% on ETFs. Trend and 12-1 entries, supposedly better signals, have almost identical win rates in the same cell: 97.0% and 96.9% on stocks. At 5/5 they are 56.8% random, 56.3% trend and 55.1% momentum.
- At portfolio level on stocks at 10 bp, the 97% win-rate 1/20 cell returned 7.8% CAGR against 19.1% for equal-weight holding. Win rate is the wrong scoreboard.
- Payoff moves opposite to win rate: at 10 bp, 1/20 pays 0.05 winners to 1 loser, 20/5 pays 3.53.

**[LITERATURE]**
- Carr & Lopez de Prado simulate profit-taking and stop-loss meshes for a discrete OU price. With zero long-run equilibrium and a short half-life, the best rule is "small profit-taking with large stop-losses", accepting 5- to 7-fold losses. That reflects mean reversion to a known level, as market makers assume, and the maximum Sharpe falls to 0.32 near a random walk — [Carr & Lopez de Prado](https://arxiv.org/pdf/1408.1159).
- Odean: of 10,000 discount-brokerage accounts, investors realised gains at 0.148 and losses at 0.098. Winners sold beat losers held by 3.41 percentage points over the next 252 trading days, in excess of the market — [Odean 1998](https://faculty.haas.berkeley.edu/odean/papers/disposition/disposit.pdf). A tight target with a wide stop is an automated form of this behaviour.

### Inferences
- A bot's reported "85% win rate" should be converted before anyone is impressed: compare to S/(T+S), then to (S+c)/(T+S). If the realised rate is not clearly above that, the win rate contains no information.
- High win rate with low payoff also hides tail risk: losses are rare and large, so short samples look excellent.

### Gaps
- I did not test whether the win rate differs after controlling for market regime beyond the 2022 subperiod.

## What math governs exit design, including drift, time, gaps and costs?

### Takeaway
With constant drift, expected gain per day equals the drift regardless of T and S, so the only thing barrier width controls is how often you pay costs: g = mu - c/E[tau]. The optimal rule under that model is wide barriers, meaning no barriers. Barriers add value only if returns are predictable in a way the barrier shape exploits.

### Cited Findings
**[THEORY] Closed forms.** Let log price X_t have drift mu = m - sigma^2/2 and volatility sigma, with barriers a = ln(1+T) and -b = ln(1-S), and k = 2*mu/sigma^2.
- Probability of target first: p = (1 - e^{k b}) / (e^{-k a} - e^{k b}). When m = 0, k = -1, which simplifies exactly to S/(T+S).
- Expected exit time: E[tau] = (p a - (1-p) b)/mu. When mu = 0, E[tau] = a b / sigma^2.
- Log expectancy per trade: E[X_tau] = mu E[tau] (Wald's identity).
- Renewal-reward: long-run growth per day = E[X_tau]/E[tau] = mu, independent of T and S. After round-trip cost c: g = mu - c/E[tau].

Monte Carlo check at 2%/day volatility, m = 5 bp/day, 200,000 paths:

| T/S | P formula | P MC | E[tau] formula | E[tau] MC | Formula bp/day | MC bp/day |
|---|---|---|---|---|---|---|
| 5/5 | 0.5312 | 0.5312 | 6.2 | 6.2 | 5.00 | 5.00 |
| 2/10 | 0.8540 | 0.8539 | 5.1 | 5.1 | 4.86 | 4.80 |
| 10/2 | 0.1876 | 0.1865 | 4.9 | 4.9 | 5.13 | 4.84 |
| 20/5 | 0.2505 | 0.2494 | 24.1 | 24.1 | 5.24 | 5.12 |

Theory, same process, 10 bp a side (20 bp round trip):

| T/S | Win rate | E[tau] days | Net per trade | Net annualised |
|---|---|---|---|---|
| 1/1 | 0.506 | 0.2 | -0.19% | -189% |
| 2/2 | 0.512 | 1.0 | -0.15% | -37.8% |
| 5/5 | 0.531 | 6.2 | +0.11% | +4.5% |
| 10/10 | 0.562 | 25.0 | +1.05% | +10.6% |
| 20/20 | 0.624 | 99.9 | +4.77% | +12.0% |
| 1/10 | 0.920 | 2.6 | -0.08% | -7.5% |
| 20/5 | 0.251 | 24.1 | +1.06% | +11.1% |

The drift itself is +12.6% a year in this example. Costs alone decide the ranking. E[tau] scales as a*b/sigma^2, so halving the barriers quadruples the trades and the cost per day. The 1/1 row is continuous-time theory; a real bot cannot trade that fast.

**[THEORY and MC] Gap risk.** Stops fill past the level on a gap, so the realised loss exceeds S. With mean loss S+g_s and mean win T+g_t: p_req = (S + g_s + c)/(T + g_t + S + g_s). In a martingale with gaps filled at the open, expectancy stays zero, because gaps through targets also pay extra. What falls is the win rate: at 1/10, the no-gap formula says 0.909, MC gives 0.895 with mean loss 10.39% and mean win 1.22%, and expectancy is -0.1 bp with a standard error of 0.7 bp. A gap therefore moves risk into the tail without changing the mean, unless gap-through is asymmetric.

**[MEASURED] Gaps on real data.** About 5-22% of stop exits were gap-throughs on stocks, rising with the stop distance (for S = 1%, 4.5-9.4%; for S = 20%, 21-23%). Mean slippage beyond S across all stops, gapped or not, was 2.6-45 bp. At S = 5% that is about 17-25 bp, which by itself is comparable to a full 10 bp a side round trip. The largest one-day move in the panel is OXY on 2020-03-09, -0.73 in log terms (about -52%). A stop cannot protect against that kind of open.

**[THEORY by MC] When exit shape can matter.** Mean log growth in bp/day, gross, with m = 5 bp/day, 2%/day volatility, 500-day cap, 100,000 paths:

| Process | 5/5 | 10/10 | 10/3 | 20/5 | 3/10 | 5/20 | Time-only hold |
|---|---|---|---|---|---|---|---|
| IID | 3.06 | 2.84 | 2.82 | 2.81 | 2.79 | 2.91 | 2.98 |
| AR(1), phi = +0.10 | 2.82 | 2.62 | 3.79 | 3.26 | 1.63 | 2.30 | 2.98 |
| AR(1), phi = -0.10 | 3.05 | 2.91 | 1.86 | 2.49 | 3.98 | 3.40 | 2.99 |
| Hidden regime, drift ±0.3%/day, switch 1/60/day | 2.16 | 1.90 | 5.61 | 6.26 | -1.27 | -2.27 | 2.96 |

- Under IID, all cells equal about 3 bp/day within noise. With momentum or trending regimes, cut-losers-let-winners wins. With mean reversion, the reverse wins. Barrier design is therefore a bet on the sign of return dependence, not a free feature. A daily autocorrelation of ±0.10 is large for real data, so this overstates what is available.

**[LITERATURE]**
- Zhang 2001: a selling rule defined by a target price and a stop-loss limit, optimal levels from two-point boundary value equations, under regime-switching GBM, also giving expected holding period and profit and loss probabilities — [abstract](https://portal.mardi4nfdi.de/wiki/Publication:2719153). Full text not read.
- Dai, Zhang & Zhu 2010: under a hidden bull/bear drift model, the optimal policy is trend-following, using sequential stopping times set by two threshold curves, not fixed price levels — [SIAM record](https://scholarworks.wmich.edu/math_pubs/38). Dai, Yang, Zhang & Zhu 2016 extend this to log-utility and find it remains trend-following — [Optimal Trend Following Trading Rules](https://nmfin.tech/wp-content/uploads/2020/04/Optimal-Trend-Following-Trading-Rules.pdf).
- Leung & Li 2015: for an OU spread with transaction costs, optimal entry is a bounded price interval above the stop-loss level, and a higher stop level implies a lower optimal take-profit — [arXiv](https://arxiv.org/pdf/1411.5062). This applies to mean-reverting spreads, not single stocks.
- Lipton & Lopez de Prado 2020, OU strategies, closed-form with heat potentials: "in the case of strong misprising, it is optimal to wait until the trade's expiration without imposing stop losses/take profit bounds"; with weaker mispricing it is "not optimal to stop losses, but it might be optimal to take profits early." They still advise imposing a stop for misspecification risk — [arXiv](https://arxiv.org/pdf/2003.10502).
- Carr & Lopez de Prado warn that calibrating a trading rule by backtest contributes to overfitting and instead recommend estimating the data-generating process first — [arXiv](https://arxiv.org/pdf/1408.1159).
- Lopez de Prado's triple-barrier method labels observations by which of profit-take, stop or expiry is hit first, with barriers that are "a dynamic function of estimated volatility"; meta-labeling keeps the side from a primary model and uses ML only for size — [Lopez de Prado 2018](https://www.garp.org/hubfs/Whitepapers/a1Z1W0000054x6lUAA.pdf). This is a labelling and sizing tool. It presupposes a primary signal and does not itself claim to create one.
- Lo, Mamaysky & Wang 2004: even small fixed costs create large no-trade regions in optimal policy — [JPE](https://www.johnhcochrane.com/s/lo_liquidity_jpe.pdf). This fits the g = mu - c/E[tau] result: costs push the optimum toward trading less. Their model is an equilibrium model of hedging, not of barrier exits, so the link is an analogy.

**[MEASURED] ATR versus fixed percent**
- ATR-scaled cells had a smaller shortfall than percent cells. Stocks random at 10 bp: percent cells beat the matched exit on Sharpe in 0 of 64, ATR cells in 8 of 64. ETFs random: percent 0 of 64, ATR 17 of 64. Selected cells: stocks random 5/5 percent -3.9%/yr against 3/2 ATR -1.1%/yr; ETFs random 5/5 percent -4.2%/yr against 6/3 ATR -0.1%/yr.
- Mean hold on ETFs in percent cells is long and about 50% of 20/20 trades end at the time cap, because a 20% barrier is unreachable on SHY or AGG. Fixed percent treats different assets as if they had equal volatility.

### Inferences
- The right design order, from this math: (1) establish positive drift per day from the entry, (2) make barrier width large relative to cost, so E[tau] >> c/mu, (3) scale barriers to volatility, (4) make the asymmetry follow measured dependence, not preference.
- About half or more of the percent-barrier shortfall looks like a composition effect: percent barriers exit high-volatility names fast and leave capital in low-volatility names. ATR scaling closes much of that. On this universe that also means less time in high-volatility winners, so survivorship inflates the effect. The evidence for this is the ATR versus percent gap and the benchmark artefact listed under failed runs; I did not decompose it formally.
- The ATR advantage is relative to the matched benchmark. It is not an edge over holding: almost no ATR cell beat its matched exit after correction.

### Gaps
- I found no robust peer-reviewed evidence on ATR versus fixed-percent stops. Widely repeated figures on TradingView pages, including claims attributed to "Lei & Li (2009)" and "Kestner (2003)", could not be traced to their sources and are excluded. My comparison above is the only evidence offered here.
- I did not simulate trailing stops; this task tested fixed barriers. The literature above covers trailing stops.

## How do compounding, Kelly and repetition change the answer?

### Takeaway
Repetition multiplies whatever per-trade expectancy exists after costs, including a negative one, in which case it makes loss nearly certain. Position sizing cannot convert a zero edge into a positive one. It can only control how fast you win or lose.

### Cited Findings
**[THEORY, verified by MC]**
- Geometric versus arithmetic: g is approximately e - v/2 per trade. With 1% mean and 5% standard deviation per trade, growth is 0.875%.
- Kelly for a fixed T/S trade, with position w of equity, gaining w*T or losing w*S: w* = (p T - (1-p) S)/(T S); risked fraction f* = w* S = p - (1-p) S/T. Growth per trade: p ln(1+wT) + (1-p) ln(1-wS).
- Half Kelly gets about 75% of growth at half the volatility; 2x Kelly gets about zero. MacLean, Thorp & Ziemba state that in continuous approximation growth becomes zero plus the risk-free rate at exactly twice Kelly — [paper](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf).

| p, T/S | Edge/trade | w* (of equity) | f* risked | g 1/4 K | g 1/2 K | g 1 K | g 2 K | Trades for t=2 | For t=3 |
|---|---|---|---|---|---|---|---|---|---|
| .505, 5/5 | +0.05% | 0.20 | 1.0% | .002% | .004% | .005% | -.000% | 39,995 | 89,990 |
| .52, 5/5 | +0.20% | 0.80 | 4.0% | .035% | .060% | .080% | -.000% | 2,495 | 5,615 |
| .55, 5/5 | +0.50% | 2.00 | 10% | .219% | .375% | .501% | -.014% | 395 | 890 |
| .40, 10/5 | +1.00% | 2.00 | 10% | .433% | .735% | .971% | +.070% | 215 | 485 |
| .95, 1/10 | +0.45% | 4.50 | 45% | .466% | .839% | 1.192% | -3.33% | 113 | 255 |

Note that a 60% win rate at 3/5 and a 70% win rate at 2/5 both have negative edge: required rates are 62.5% and 71.4%.

**Uncertainty about the edge [THEORY].** Growth per 100 trades at 5/5, log, sizing from an estimate p_hat when the truth differs:

| True p | p_hat .55, full Kelly | p_hat .55, half | p_hat .55, quarter | p_hat .60, full | p_hat .60, half |
|---|---|---|---|---|---|
| .50 | -0.503 | -0.125 | -0.031 | -2.041 | -0.503 |
| .52 | -0.101 | +0.075 | +0.069 | -1.230 | -0.101 |
| .55 | +0.501 | +0.375 | +0.219 | -0.014 | +0.501 |

The standard error of a win rate is 5.0 points at 100 trades, 2.5 at 400, 1.6 at 1,000, 1.0 at 2,500. A 55% estimate from 100 trades cannot be told from 50%. If the true edge is half the estimate, "full Kelly" is 2x Kelly and growth is about zero. Shrinkage is the argument for fractional Kelly: a t = 2 estimate with an equal-variance prior centred on zero shrinks by half, which is half Kelly.
- [LITERATURE] MacLean et al. cite Chopra & Ziemba's finding that errors in means versus variances versus covariances are about 20:2:1 in importance, and conclude that "given the extreme sensitivity of E log calculations to errors in mean estimates" the size of wagers should be reduced — [paper](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf). They and later authors also note that fractional Kelly reduces risk in exchange for lower growth, and that it stops being strictly optimal away from lognormal assumptions — [Davis & Lleo](https://him-application.uni-bonn.de/uploads/media/DavisLleoKellyChapter.pdf).

**Risk of ruin [THEORY by MC].** Probability of a 50% loss from the start within 2,000 trades, 20,000 paths, with diffusion approximation exp(-2 g D / v) in brackets for positive growth:

| p, T/S | Edge on position | Risk 0.5% | Risk 1% | Risk 2% | Risk 5% | Risk 10% |
|---|---|---|---|---|---|---|
| .55, 5/5 | +0.50% | 0 (0) | 0 (0) | .002 (.002) | .117 (.123) | .474 (.498) |
| .50, 5/5 | 0 | .002 | .163 | .589 | .943 | .998 |
| .48, 5/5 | -0.20% | .150 | .766 | .970 | .999 | 1.000 |
| .75, 2/5 | +0.25% | 0 | 0 | 0 | .054 (.051) | .330 (.337) |
| .70, 2/5 | -0.10% | .001 | .251 | .787 | .984 | .999 |
| .92, 1/10 | +0.12% | 0 | 0 | 0 | .048 (.056) | .314 (.358) |
| .90, 1/10 | -0.10% | 0 | .001 | .262 | .877 | .983 |

- A 2 point win-rate change (.92 versus .90 at 1/10) flips the 2,000-trade median final wealth at 1% risked from 1.26x to 0.81x. On the 0.5% to 1% rows, position size protects against ruin but does not change the direction.
- Even at zero edge, risking 2% a trade has a 59% chance of halving within 2,000 trades, from volatility drag alone.

**Repetition [THEORY].** P(cumulative profit > 0) = Phi(sqrt(n) * e/s):

| Per-trade e/s | n=10 | n=100 | n=1,000 | n=10,000 |
|---|---|---|---|---|
| -0.05 | .437 | .309 | .057 | .000 |
| -0.02 | .475 | .421 | .264 | .023 |
| 0 | .500 | .500 | .500 | .500 |
| +0.02 | .525 | .579 | .736 | .977 |
| +0.05 | .563 | .691 | .943 | 1.000 |

Simultaneous, correlated trades reduce effective sample: n_eff = n / (1 + (m-1) rho). With 10 simultaneous trades at rho = 0.3, n_eff/n = 0.27.

[MEASURED] Trades also cut the other way on costs: at 10 bp a side, a 5/5 stock sleeve doing 27.7 round trips a year pays about 5.5% a year in costs alone, and 1/1 doing 189 pays about 38%.

### Inferences
- "Do it many times" helps only after you have established that e > 0 after costs, and then it speeds up what you already had. For the rules here, measured excess over the matched time exit is negative or indistinguishable from zero, so more repetition means more cost paid for no extra return.
- Do not size by Kelly from a backtest of this rule; the edge estimate here is not distinguishable from zero. Risk per trade should come from a drawdown budget and be treated as risk control.

### Gaps
- Ruin results use IID trades. Real trade outcomes cluster, so true ruin probabilities at a given size are higher.

## Does immediate re-entry do better than holding?

### Takeaway
No. With 10 bp a side, re-entering after each exit beat buy-and-hold on CAGR in 0 of 80 percent cells for both universes, and in at most 1 of 80 ATR cells. Even at zero cost, only 1 of 80 percent cells on stocks beat holding on CAGR. Some cells reduced drawdown and a few matched Sharpe at zero cost.

### Cited Findings
**[MEASURED] Per name, equal-weighted, re-enter at next open. Buy-and-hold in the same names over the same dates: stocks 19.1% CAGR, Sharpe 0.96, MaxDD -37%; ETFs 9.8%, 0.64, -30%.** The "no barrier" row and column reproduce buy-and-hold exactly, which validates the engine.

Stocks, 10 bp a side, EW CAGR % (last column and row: no target or no stop):

| T \ S | 1% | 2% | 5% | 10% | 20% | No stop |
|---|---|---|---|---|---|---|
| 1% | -43.7 | -32.4 | -12.7 | -0.3 | 7.8 | 14.9 |
| 2% | -25.5 | -15.6 | -2.3 | 6.1 | 12.0 | 16.8 |
| 5% | -7.2 | 1.0 | 8.1 | 12.7 | 15.9 | 18.0 |
| 10% | 1.7 | 8.3 | 12.7 | 15.0 | 16.8 | 18.5 |
| 20% | 7.6 | 12.0 | 15.0 | 16.7 | 18.0 | 18.8 |
| No target | 18.3 | 18.7 | 18.9 | 19.0 | 19.0 | 19.1 |

Stocks, same grid, EW Sharpe:

| T \ S | 1% | 2% | 5% | 10% | 20% | No stop |
|---|---|---|---|---|---|---|
| 1% | -10.05 | -4.96 | -1.33 | -0.08 | 0.48 | 0.78 |
| 2% | -4.08 | -1.80 | -0.23 | 0.38 | 0.69 | 0.87 |
| 5% | -0.82 | 0.02 | 0.50 | 0.73 | 0.86 | 0.92 |
| 10% | 0.08 | 0.53 | 0.73 | 0.82 | 0.88 | 0.94 |
| 20% | 0.49 | 0.72 | 0.83 | 0.89 | 0.93 | 0.95 |
| No target | 0.95 | 0.96 | 0.96 | 0.96 | 0.96 | 0.96 |

Stocks at zero cost, EW CAGR %, to separate cost from pure path effect:

| T \ S | 1% | 2% | 5% | 10% | 20% | No stop |
|---|---|---|---|---|---|---|
| 1% | -17.8 | -9.9 | 4.2 | 11.7 | 15.5 | 18.1 |
| 2% | -1.0 | 3.0 | 9.1 | 13.5 | 16.4 | 18.6 |
| 5% | 10.1 | 12.6 | 14.3 | 16.2 | 17.9 | 18.7 |
| 10% | 13.4 | 15.6 | 16.2 | 17.0 | 17.8 | 18.9 |
| 20% | 14.7 | 16.1 | 16.9 | 17.7 | 18.5 | 19.0 |

ETFs, 10 bp a side, EW CAGR %:

| T \ S | 1% | 2% | 5% | 10% | 20% | No stop |
|---|---|---|---|---|---|---|
| 1% | -24.4 | -16.2 | -5.3 | 0.6 | 4.7 | 7.4 |
| 2% | -12.5 | -6.7 | 0.5 | 4.2 | 7.0 | 8.7 |
| 5% | -1.8 | 2.4 | 5.3 | 6.9 | 8.2 | 9.3 |
| 10% | 2.6 | 5.8 | 7.4 | 8.0 | 8.7 | 9.5 |
| 20% | 5.7 | 7.2 | 8.1 | 8.6 | 9.3 | 9.6 |

Cells beating same-universe buy-and-hold, out of 80 [MEASURED]:

| Universe, grid, re-entry | Cost | CAGR | Sharpe | MaxDD |
|---|---|---|---|---|
| Stocks, %, next open | 0 | 1 | 15 | 64 |
| Stocks, %, next open | 10 bp | 0 | 3 | 54 |
| Stocks, %, next open | 20 bp | 0 | 2 | 39 |
| Stocks, %, same close | 0 | 7 | 11 | 30 |
| Stocks, %, same close | 10 bp | 0 | 0 | 9 |
| Stocks, ATR, next open | 10 bp | 1 | 2 | 46 |
| ETFs, %, next open | 0 | 0 | 13 | 52 |
| ETFs, %, next open | 10 bp | 0 | 0 | 40 |
| ETFs, %, same close | 0 | 9 | 10 | 72 |
| ETFs, %, same close | 10 bp | 0 | 0 | 39 |
| ETFs, ATR, next open | 10 bp | 0 | 0 | 17 |
| ETFs, ATR, same close | 0 | 14 | 36 | 80 |
| ETFs, ATR, same close | 10 bp | 0 | 0 | 48 |

Per-name result at 10 bp on stocks: at 5/5, 0% of names beat their own buy-and-hold on CAGR, with the median name 8.0 points a year worse. At 10/10, 5% beat it, median -2.7 points. At 20/20, 24% beat it, median -0.8 points.

Turnover drives the damage: 5/5 is 27.7 round trips per name per year, 10/10 is 8.4, 20/20 is 2.4, 1/1 is 189.

- Sharpe at zero cost peaked at 1.00 for 10/2 on stocks against 0.96 for holding, with CAGR 15.6% against 19.1%. That is one cell among 81 and is well inside noise, given typical Sharpe confidence intervals of about ±0.45. It also vanishes at 10 bp (0.53).
- A stop-only rule with no target (last row) comes closest to holding, because a stop fixed at the entry price stops triggering once a position has risen. It is close to buy-and-hold by construction, with 2 round trips a year at S = 1%.

### Inferences
- Selling at +T and rebuying later cannot add return when price has positive drift, because the rule removes exposure and pays costs. Immediate re-entry makes the position close to continuous holding, so the best a re-entry rule can do is approach buy-and-hold from below, minus costs and minus missed overnight returns.
- Comparing next-open with same-close re-entry at zero cost, same-close is better on CAGR (7 against 1 cells), which suggests the time out of the market overnight has a real cost. I did not isolate this formally.

### Gaps
- Taxes are not modelled. Frequent re-entry in a taxable account would turn long-term gains into short-term gains, which further favours holding.

## Does the best in-sample T/S stay best out of sample?

### Takeaway
No, not in any useful sense. Broad width ordering persists because of costs: wide beats tight in every period. Selecting the best cell relative to its time-exit benchmark does not persist; its rank correlation is near zero, and walk-forward excess return is indistinguishable from zero or negative.

### Cited Findings
**[MEASURED] Walk-forward: 5 years in-sample, next year out, 2015-2026, 128 cells, 10 bp**

Selecting by raw Sharpe (the naive approach), compared on the same dates:

| Universe, entry | WF-picked CAGR, Sharpe | All-cell mean CAGR, Sharpe | Hindsight best, Sharpe | Time-only H=252 CAGR, Sharpe | SPY CAGR, Sharpe |
|---|---|---|---|---|---|
| Stocks, random | 13.6%, 0.73 | 7.2%, 0.41 | 0.84 | 19.6%, 0.95 | 13.5%, 0.69 |
| Stocks, trend | 13.9%, 0.76 | 6.5%, 0.38 | 0.87 | 20.1%, 0.96 | 13.5%, 0.69 |
| Stocks, 12-1 | 20.4%, 0.82 | 8.2%, 0.39 | 0.91 | 21.4%, 0.79 (H=55: 25.3%, 0.91) | 13.5%, 0.69 |
| ETFs, random | 5.9%, 0.40 | 2.1%, 0.05 | 0.45 | 9.4%, 0.57 | 13.5%, 0.69 |
| ETFs, trend | 2.8%, 0.11 | -0.4%, -0.22 | 0.24 | 8.9%, 0.53 | 13.5%, 0.69 |
| ETFs, 12-1 | 10.0%, 0.46 | 3.4%, 0.16 | 0.64 | 16.0%, 0.67 | 13.5%, 0.69 |

The walk-forward pick beats the mean cell but has lower CAGR than a plain 252-day time exit with the same entries in all six rows, and lower Sharpe in five (stocks 12-1 is the exception on Sharpe against H=252, but not against H=55).

Rank correlation of cell Sharpe IS versus OOS was 0.57-0.73, and CSCV PBO was 0.00-0.14 using 924 splits. This looks reassuring but is misleading, because most of that ordering is cost versus width, not skill. Mean Sharpe of the pick fell from IS to OOS, for example from 0.66 to 0.46 for ETFs random and from 0.49 to 0.27 for ETFs trend.

The informative test is on excess over the matched time exit [MEASURED]:

| Universe, entry | WF OOS excess, %/yr [95% CI] | Years positive of 12 | Rank corr IS/OOS | IS-best OOS percentile (0.5 = chance) | Excess-selected portfolio CAGR, Sharpe |
|---|---|---|---|---|---|
| Stocks, random | -0.93 [-3.5, +1.8] | 5 | 0.15 | 0.60 | 12.6%, 0.66 |
| Stocks, trend | -2.75 [-5.3, -0.1] | 3 | 0.13 | 0.54 | 3.5%, 0.17 |
| Stocks, 12-1 | -0.44 [-5.5, +5.0] | 4 | 0.14 | 0.60 | 16.6%, 0.70 |
| ETFs, random | +0.33 [-2.5, +3.2] | 8 | 0.18 | 0.73 | 4.5%, 0.25 |
| ETFs, trend | -0.80 [-3.3, +1.9] | 4 | 0.15 | 0.59 | -10.2%, -1.37 |
| ETFs, 12-1 | +1.88 [-3.1, +6.6] | 6 | 0.13 | 0.67 | 1.3%, 0.05 |

Picks changed often, for example ETFs trend chose 1 to 1.5 ATR targets with 0.5 ATR stops and then lost 10% a year, because it selected high-turnover cells. Restricting to cost-viable cells (mean hold at least 10 days) gives raw-Sharpe rank correlation 0.13-0.35 and IS-best OOS percentile 0.45-0.60.

**Subperiods [MEASURED], trade level, net bp/day at 10 bp:** the best cell differs across periods and entries. Stocks random: 10/20 in 2010-2019, 20/20 in 2020-2026, 8/20 in 2022. Stocks 12-1: 8/10, 3/20, 2/15. ETFs 12-1: 8/10, 20/10, 8/2. In 2022 only, stocks trend had 0 of 64 cells positive, stocks random 5 of 64, ETFs random and trend 0 of 64. Exits do not rescue a poor market for long entries.

**[LITERATURE]** PBO and CSCV are from Bailey, Borwein, Lopez de Prado & Zhu, who argue standard hold-out is unreliable for investment backtests — [SSRN](https://papers.ssrn.com/abstract=2326253). Bailey & Lopez de Prado's triple-penance rule is about manager stop-outs, not trade exits: under IID outcomes, expected recovery time is about three times the time taken to accumulate the maximum quantile loss, and ignoring serial correlation can understate downside by up to 70% — [Journal of Risk record](https://ideas.repec.org/a/rsk/journ4/2435335.html); [eScholarship](https://escholarship.org/uc/item/758637dr).

### Inferences
- A low PBO does not validate a strategy when the variants differ mainly by a known mechanical effect such as cost. Test each variant against a benchmark that removes that effect.
- The positive "IS-best percentile" values (0.54 to 0.73) reflect some persistence in ranking, but after matched benchmarking this does not produce reliable excess return.

### Gaps
- Twelve one-year windows are few. Point estimates are noisy, and the CIs are wide enough that an effect of 1 to 2% a year could not be ruled out or confirmed.

## How much are these results inflated by data, and how did intraday data change them?

### Takeaway
All 63-name results are upper bounds, since the universe was hand-picked with hindsight. Daily-bar ambiguity matters only for tight cells. IEX versus Yahoo data does not change conclusions.

### Cited Findings
**Survivorship [MEASURED and inference]**
- Equal-weight 63 names returned 19.1% CAGR against 13.9% for SPY over the same dates, and random entries in this universe beat SPY after 10 bp costs when exits are slow (14.6% at 20/20, 18.8% with a 252-day time exit). I read that 5 point gap as mostly selection rather than skill, since the list was chosen with hindsight and includes names such as NVDA, TSLA, AVGO and CRWD. I cannot measure the split without delisted data. The 43-ETF set returned 9.8%, which is below SPY because it also holds bonds, commodities and non-US funds, and it has less stock-specific survivorship.
- This bias favours tight targets with wide stops most, because survivors recover from drawdowns. The trade-level difference from the matched exit is positive in the tight-target, wide-stop corner, up to +70.6 bp/trade for 10/20 on random stocks. At portfolio level those cells still lose, so this is trade-weighted rather than capital-weighted. Delisted names would hurt this corner most: a stock that fell 20% then went to zero never recovers. The Dai et al. sample includes delisted names, unlike this one.
- Trade-weighted and capital-weighted results therefore differ. Long-stuck trades count once in trade averages but tie up capital for months. Portfolio results are the ones that matter.

**Same-bar ambiguity [MEASURED]**
- At 1/1 on stocks, 10.3% of trades had both barriers in one bar. Swapping stop-first for target-first adds +20.5 bp/trade at 1/1, +5.8 at 2/2, +0.6 at 5/5, and under 0.1 at 10/10 and wider. So on any cell wider than about 3/3, this assumption is not driving results. Even with the best-case target-first assumption, the barrier-minus-matched table stays mostly negative: 5/5 at -17.3 bp/trade (stop-first -19.1) and 10/5 at -37.7 (stop-first -36.0).

**IEX versus Yahoo [MEASURED], 63 stocks, 83,076 entries, 2021-08 to 2026-10**
- Mean daily range 2.33% on IEX against 2.44% on Yahoo. Mean absolute difference at the open 18 bp and at the close 8 bp. Gross bp/trade by cell is close: 5/5 40.1 against 41.1; 10/10 142.9 against 142.1; 1/1 -8.4 against -10.5. Win rates are within about 1 point. The Alpaca free feed does not change these conclusions for daily barriers.

### Inferences
- The stocks table is best read as an upper bound, and the ETF table as the more honest guide to what fixed barriers do absent stock-selection hindsight.

### Gaps
- No survivorship-free test was run. CRSP or equivalent would be needed.

## What did the 5-minute bars add?

### Takeaway
The 5-minute path confirms that stop-first daily results are too harsh only for tight cells, and that the truth lies between the stop-first and target-first bounds. Intraday repetition fails on cost: most intraday cells were negative even at an optimistic 1 bp a side, and all 25 re-entry cells were heavily negative at 5 bp.

### Cited Findings
**Data [MEASURED].** Alpaca IEX 5-minute bars, split- and dividend-adjusted, 2021-01-04 to 2026-10-30: 19 large stocks plus SPY and QQQ, 2.36 million regular-session bars. No fetch failures, 1,065 GET requests in about 23 minutes. These names are also survivors. Fills assume the barrier level with no latency or queue risk, and IEX prints are only part of market volume.

**Ambiguity check, multi-day barriers, entry at every session open, same bars, 30,663 trades per cell, gross bp/trade [MEASURED]:**

| T/S | Daily, stop-first | 5-minute path | Daily, target-first |
|---|---|---|---|
| 1/1 | -7.1 | +4.0 | +14.4 |
| 2/2 | +10.2 | +13.0 | +15.5 |
| 3/3 | +25.9 | +26.7 | +27.5 |
| 5/5 | +75.4 | +75.5 | +75.6 |
| 10/10 | +250.9 | +251.0 | +250.9 |
| 1/10 | +27.6 | +28.0 | +27.7 |
| 10/1 | +36.6 | +36.3 | +37.2 |

At 1/1, win rates were 46.4% stop-first, 51.9% on the 5-minute path and 57.1% target-first; the formula gives 50%. From 3/3 outward, the choice of resolver makes little difference. The 5-minute engine's exit price differed from the daily engine's on 4-13% of trades (I did not decompose why), but the mean effect is small on wide cells. So earlier daily results are not an artefact of stop-first, except in the tightest cells, where cost dominates anyway.

**Intraday repetition [MEASURED].** Re-enter at the next 5-minute open after each exit, flat at close, all 25 cells of T and S in 0.25, 0.5, 1, 2, 3%. Annual figures are EW sums of simple trade returns, so values below -100% are possible and mean the account would be gone.

| T/S | Win % | Trades per name-day | Gross bp/trade | Gross %/yr [95% CI] | Net %/yr at 1 bp a side [95% CI] | Net %/yr at 5 bp | Net %/yr at 10 bp |
|---|---|---|---|---|---|---|---|
| 0.25/2 | 78.8 | 5.44 | -1.65 | -22.6 [-31.7, -13.5] | -50.0 [-59.7, -40.2] | -159.5 | -296.5 |
| 0.5/1 | 62.1 | 4.98 | -0.56 | -7.0 [-16.3, +1.5] | -32.1 [-42.1, -22.8] | -132.4 | -257.9 |
| 0.5/0.5 | 49.9 | 8.03 | -0.14 | -2.9 [-11.5, +5.8] | -43.3 [-53.1, -33.3] | -205.1 | -407.3 |
| 1/1 | 50.8 | 3.09 | +0.93 | +7.3 [-2.3, +16.8] | -8.3 [-18.1, +1.2] | -70.5 | -148.3 |
| 1/0.5 | 38.5 | 4.98 | +1.26 | +15.8 [+7.3, +24.1] | -9.3 [-18.2, -0.7] | -109.8 | -235.4 |
| 2/1 | 44.6 | 2.11 | +2.26 | +12.0 [+2.7, +21.3] | +1.4 [-8.0, +10.7] | -41.1 | -94.1 |

- Best cell at 1 bp a side: 3/0.25, +10.5%/yr, one of 25 and with no multiple-testing adjustment. At 5 bp every cell is negative, the best being -20.4%/yr.
- Same bars, no barrier, no cost: open-to-close 9.4%/yr, Sharpe 0.64; close-to-open 12.4%/yr; close-to-close 21.9%/yr, Sharpe 1.23. A strategy that goes flat every night gives up the overnight portion, more than half of the return on these names in this period.
- One trade per day, 5 bp a side: all 25 cells negative, from -13.6 to -35.8%/yr.
- Win rates repeat the formula: 0.25/2 wins 78.8% and loses 22.6%/yr gross.
- Gross intraday expectancy favoured wide target with tight stop (1/0.5 and 2/1 gross above the 9.4% open-to-close hold). That has the sign expected under intraday trending, but 1 bp a side is optimistic, the sample is survivors, and I did not run a reality check on this grid. Treat it as a lead, not a finding.

### Inferences
- A daily-swing T/S rule pays cost once per several days. An intraday one pays 2 to 8 times a day. The formula g = mu - c/E[tau] explains why it fails even if a small gross effect exists.
- Exiting at close and rebuying at the open is expensive for a long-only bot, independent of barriers, because it forgoes overnight return.

### Gaps
- No minute data for the full universe, and none before 2021. IEX-only bars are unsuitable for testing real stop fills or spread cost at this frequency.
- Only session-open entries were tested for the first trade each day.
