# Risk spreading and portfolio optimization without overfitting ($100k long-only, possibly long-short bot)

Status: complete as of 2026-11-01. Read in full or in relevant part (PDF text extracted): Bailey et al. (MinBTL, PBO, DSR), Ledoit-Wolf 2004 and 2017, Jagannathan-Ma, Lopez de Prado HRP, Tu-Zhou, Yuan-Zhou (abstract), Claeskens et al., Garleanu-Pedersen, MacLean-Thorp-Ziemba, Harvey-Liu, Wiecki et al., AQR tail hedging, Novy-Marx & Velikov. Everything else came from abstracts, search excerpts or secondary sources, and is flagged where it matters.

Evidence tags: [OOS] out-of-sample on real data; [SIM] simulation; [THEORY] analytical; [IS] in-sample; [LIVE] live trading data. "Own arithmetic" means I computed it and no source states it; these items appear under Inferences.

Project context: [Trading strategy loss diagnosis](file:///C:/Users/benon/OneDrive%20-%20Princeton%20University/Desktop/tradingbot/reports/Trading%20strategy%20loss%20diagnosis.md) gives a 32.3% single-name peak and 61.5% in COP plus SLB against 10% and 25% caps, about 63 tunable parameters, and a held-out failure.

## 1. Diversification: how vol falls with N, implied limits, effective bets, crisis correlation

### Takeaway
Volatility diversification mostly finishes by 20-30 names, because vol hits a floor of sigma*sqrt(rho), but the spread of outcomes and single-name gap loss keep improving well beyond that. So gap risk, not vol, should set N and the name cap, and correlation rising in sell-offs means a sector should be treated as roughly one bet.

### Cited Findings
- Statman 1987: a well-diversified random portfolio needs about 30 stocks for a borrowing investor and about 40 for a lending investor, against the older view of about 10. [THEORY/historical] — [Statman abstract](https://ideas.repec.org/a/cup/jfinqa/v22y1987i03p353-363_01.html). A later critique says the answer depends on the benchmark size and assumed transaction fees — [Malaysian replication and critique search record](https://libmast.utm.my/Record/usm.eprints-35471/Description); the critique's source is a search excerpt, unverified.
- Campbell, Lettau, Malkiel and Xu 2001 (daily data, July 1962 to December 1997): market and industry variance were stable, firm-level variance more than doubled, correlations among stocks fell, and the number of stocks needed for a given level of diversification rose. A 50-stock portfolio's vol rose only modestly while a two-stock portfolio's rose far more. — [EconPapers](https://econpapers.repec.org/RePEc:bla:jfinan:v:56:y:2001:i:1:p:1-43); [NBER digest](https://www.nber.org/index%2ephp/digest/jun00/individual-stocks-have-become-more-volatile)
- Same authors, two decades later: idiosyncratic vol fell after its 1999-2000 spike, then rose sharply in 2008-09 and COVID. So the 2001 trend did not persist as a trend. — [NBER w29916](https://nber.org/system/files/working_papers/w29916/w29916.pdf) (via search excerpt)
- Alexeev and Tapon 2014 (five developed markets, several risk measures including an extreme-risk measure): earlier literature says 10-15 stocks suffice for the average investor, but "more than 73 stocks are needed to achieve the same level of diversification most of the time" (90% confidence rather than on average). — [Risk.net abstract](https://www.risk.net/journal-of-investment-strategies/2385898/the-number-of-stocks-in-your-portfolio-should-be-larger-than-you-think-diversification-evidence-from-five-developed-markets). Full text returned 403, so per-market numbers were not read. Secondary sites cite 30 or 50 and are inconsistent; do not use them.
- **Conflict:** 10-15 (older literature), 30-40 (Statman), and more than 73 (Alexeev-Tapon) answer different questions: mean vol reduction versus reaching the target in most sampled portfolios. They are not direct contradictions.
- Meucci's Effective Number of Bets is the exponential of the entropy of the risk contributions of uncorrelated factors: p_k = d_k*v_k^2 / (w'Sigma w), ENB = exp(-sum p_k ln p_k). — [Xiong notes](https://modelmania.github.io/main/Files/Docs/Changwei_Xiong_PortfolioRiskDiversification.pdf); [normix ENB and minimum torsion](https://xshi19.github.io/normix/theory/enb.html); [IDEAS, Meucci-Deguest-Martellini](https://ideas.repec.org/p/hal/journl/hal-03700866.html). The minimum-torsion version (Meucci, Santangelo, Deguest 2014) picks factors that stay close to the original assets. Do not confuse this with 1/sum(w_i^2), which ignores correlation — [example](https://indportfoliooptimization.vercel.app/docs/effective-number-bets).
- Longin and Solnik 2001 (extreme value theory, international equities): correlation rises in bear markets, not in bull markets. — [EconPapers](https://econpapers.repec.org/RePEc:bla:jfinan:v:56:y:2001:i:2:p:649-676)
- Ang and Chen 2002 (US portfolios): downside correlations are much larger than upside, especially in extreme falls, and run about 11.6% above what a normal distribution implies. Ignoring this overstates diversification benefits. — [SUFE record](https://academicnewsletter.sufe.edu.cn/info/357811) (excerpt; primary not read)
- DeMiguel et al. 2020: adding transaction costs raises the number of characteristics that jointly matter from 6 to 15, because trades in different characteristic portfolios offset each other. This is direct evidence that combining signals has a cost benefit as well as a risk benefit. [OOS, per abstract] — [UC3M abstract](https://researchportal.uc3m.es/display/act524892)

### Inferences
Own arithmetic unless noted. Model: Var_p(N) = sigma^2/N + (1 - 1/N)*rho*sigma^2. Floor = sigma*sqrt(rho). Variance-based effective N = N / (1 + (N-1)*rho), which caps at 1/rho.

Portfolio vol for equal weights, sigma = 32%:

| N | rho 0.2 | rho 0.3 | rho 0.5 | rho 0.7 | Effective N at rho 0.3 |
|---|---|---|---|---|---|
| 1 | 32.0% | 32.0% | 32.0% | 32.0% | 1.0 |
| 2 | 24.8% | 25.8% | 27.7% | 29.5% | 1.5 |
| 5 | 19.2% | 21.2% | 24.8% | 27.9% | 2.3 |
| 10 | 16.9% | 19.5% | 23.7% | 27.3% | 2.7 |
| 20 | 15.7% | 18.5% | 23.2% | 27.1% | 3.0 |
| 30 | 15.2% | 18.2% | 23.0% | 27.0% | 3.1 |
| 50 | 14.9% | 17.9% | 22.9% | 26.9% | 3.2 |
| 500 | 14.4% | 17.6% | 22.7% | 26.8% | 3.3 |

- The diversifiable share of variance left at N is 1/N, whatever rho is: 10 names remove 90% of it, 20 names 95%. This is why the classic answer looks small.
- Going from 20 to 500 names lowers vol by only about 1 point at rho 0.3. But gap loss per name falls linearly: a -27% gap costs 27%/N of equity if equally weighted (N=10: 2.7%; N=25: 1.08%; N=50: 0.54%). So gap risk, not vol, is the case for 25-50 names.
- A rise in rho from 0.3 to 0.7 moves the floor from 17.6% to 26.8% even before single-stock vol rises. Calm-period rho therefore understates the risk of a sector cluster.
- The COP plus SLB position: at a shared -20% sector shock, 61.5% loses 12.3% of equity. At the 25% cap the same shock costs 5%; at 20% it costs 4%. Sector limits should come from a stress loss, not from a rule of thumb.
- Diversifying across strategies follows the same formula: SR_combo = SR*sqrt(M / (1 + (M-1)*rho)). Three sleeves at SR 0.4: rho 0.2 gives 0.59, rho 0.5 gives 0.49, rho 0.8 gives 0.43. Sleeves trading the same stocks in the same regime have high rho, so measure the correlation of sleeve daily P&L and do not assume it. Illustrative: the mean reversion, momentum and sector sleeves should be counted in ENB on P&L, not by name.
- Proposed monitored numbers (judgement, Hypothesis): at least 20-30 names, ENB logged daily, name cap 3-5% at entry, hard sector cap 20-25% tested against broker positions plus open orders. 

### Gaps
- No recent primary source for current US average pairwise correlation; the rho values above are illustrative, so estimate them from the project database.
- Per-market Alexeev-Tapon tables and Ang-Chen primary text were not read.
- No high-quality evidence found comparing diversification across timeframes specifically. Garleanu-Pedersen gives theory for mixing signals by decay speed only.

## 2. Sizing: fixed-fractional, vol parity, risk budgeting, gap-aware, Kelly

### Takeaway
Size each position by the minimum of a stop-risk limit, a gap-loss limit and a volatility limit. Kelly is useful as an upper bound and as an argument against aggressive sizing, not as a sizing input for single stocks: its inputs are too noisy, and plug-in Kelly can have negative expected growth on a few years of data.

### Cited Findings
- Kelly maximizes the long-run growth rate and expected log wealth, and fractional Kelly is simply a mix of Kelly and cash that trades growth for security. It never pays to bet more than Kelly, and in continuous-time approximations growth falls to the risk-free rate at exactly twice Kelly. [THEORY] — [MacLean, Thorp, Ziemba](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf)
- Kelly can have bad outcomes even with a true edge: in 700 independent 14%-advantage bets, $1000 can become $18, and "half Kelly does not help much" in the extreme ($145), though it reduces the frequency of big outcomes too. [THEORY/SIM] — [same](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf). Their closing note: practitioners who want to protect capital sharply reduce risk as drawdown grows.
- Baker and McHale 2013: under uncertainty about win probability, the Kelly bet should be shrunk, and a back-of-envelope correction helps in simulations and tennis betting data. [SIM + OOS on betting data] — [Abstract](https://econpapers.repec.org/RePEc:inm:ordeca:v:10:y:2013:i:3:p:189-199). A secondary source says a probability-estimate SD of 0.2 implies about half Kelly, and 0.05 nearly full Kelly — [Morse notes](https://stmorse.github.io/journal/odds4.html), not primary.
- Stops do not protect against gaps. Project evidence: NOW opened -19.5% through its stop, with -$1,773 of a -$2,573 loss attributed to gap risk. [LIVE] — [project report](file:///C:/Users/benon/OneDrive%20-%20Princeton%20University/Desktop/tradingbot/reports/Trading%20strategy%20loss%20diagnosis.md); [Alpaca orders doc](https://docs.alpaca.markets/docs/orders-at-alpaca). One non-peer-reviewed study has 13.3% of 2026 S&P 500 reports moving 10% or more — [Equibles](https://equibles.com/research/how-much-do-stocks-move-after-earnings-evidence-from-12-353-s-p-500-reports), weak source.
- Kirby and Ostdiek 2012: low-turnover volatility timing and reward-to-risk timing beat 1/N net of costs. See section 3 for size. — [IDEAS](https://ideas.repec.org/a/cup/jfinqa/v47y2012i02p437-467_00.html)
- Grossman-Zhou drawdown control holds risk in proportion to surplus over a floor (section 6). — [IDEAS](https://ideas.repec.org/a/bla/mathfi/v3y1993i3p241-276.html)

### Inferences
All formulas and worked examples below are own arithmetic or standard derivations, at equity E = $100,000.

**Sizing formulas**
- Fixed-fractional with stop: dollars = E * R_stop * entry / (entry - stop). R_stop = 0.5%, stop 8% below entry: $500 / 0.08 = $6,250 (6.25%).
- Gap-aware: w_max = R_gap / G, where G is a stressed one-day gap. Examples:

| R_gap (equity loss allowed) | G | Max weight | Dollars |
|---|---|---|---|
| 0.5% | 15% | 3.3% | $3,333 |
| 0.5% | 27% | 1.9% | $1,852 |
| 1.0% | 15% | 6.7% | $6,667 |
| 1.0% | 27% | 3.7% | $3,704 |
| 1.0% | 35% | 2.9% | $2,857 |

- In the stop example above, the stop-sized $6,250 position loses 1.69% of equity on a -27% gap, more than three times the intended 0.5%. So stop-based sizing alone understates risk.
- Vol parity: w_i = b / sigma_i, where b is the annual risk per position. Portfolio vol = b*sqrt(N*(1 + (N-1)*rho)). For N = 25, rho = 0.3, target 12%: b = 0.84%, so a 32%-vol stock gets 2.6%, total gross about 65%. Fully invested at 4% each, the same book runs about 18.3% vol. A target-vol rule therefore implies holding cash, which conflicts with the report's finding that idle cash cost $5,624 against SPY. Pick the vol target knowingly.
- Risk budgeting: RC_i = w_i*(Sigma w)_i / sigma_p, and solve RC_i / sigma_p = b_i with sum b_i = 1. Standard equal-risk-contribution form, from memory; Maillard et al. not read.
- Combined rule: w_i = min(name_cap, R_stop/stop_dist_i, R_gap/G_i, b/sigma_i). Add cluster check: sum over sector of w_i * G_sector <= R_sector, enforced against broker positions plus open orders, including pyramid adds. Size G_i larger when an earnings date falls in the holding window.

**Kelly with estimation error** (own derivation, single asset, excess returns, continuous time)
- f* = mu/sigma^2. Growth g(f) = f*mu - f^2*sigma^2/2. With f = k*f*: g = (2k - k^2) * SR^2/2.
- Fraction of max growth kept: k=0.25: 44%; k=0.5: 75%; k=0.75: 94%; k=1: 100%; k=1.5: 75%; k=2: 0%. This matches the MacLean et al. zero-growth point at 2x.
- Probability wealth ever falls to fraction a of today's wealth: a^(2/k - 1), from the exit probability of Brownian motion with drift, ignoring cash return. Halving: k=1: 50%; k=0.5: 12.5%; k=0.25: 0.8%. Falling 20%: k=1: 80%; k=0.5: 51%; k=0.25: 21%.
- Plug-in: if mu is estimated with Sharpe standard error SE and f is set from it, expected growth is (SR^2 - SE^2)/2. It is negative when SE > SR. The growth-maximizing shrink is k_opt = SR^2 / (SR^2 + SE^2), giving growth SR^4 / (2*(SR^2 + SE^2)). It uses the true SR, so it is an oracle benchmark and not a usable estimator. SE = sqrt((1 + SR^2/2)/T) with T in years (Lo's IID form, as generalized in the DSR denominator).

| True SR | T years | SE | k_opt | Plug-in growth | Shrunk growth | Max growth |
|---|---|---|---|---|---|---|
| 0.3 | 3 | 0.59 | 0.21 | -12.9% | 0.9% | 4.5% |
| 0.3 | 6 | 0.42 | 0.34 | -4.2% | 1.5% | 4.5% |
| 0.3 | 20 | 0.23 | 0.63 | 1.9% | 2.8% | 4.5% |
| 0.5 | 6 | 0.43 | 0.57 | 3.1% | 7.1% | 12.5% |
| 0.5 | 20 | 0.24 | 0.82 | 9.7% | 10.2% | 12.5% |
| 0.8 | 6 | 0.47 | 0.74 | 21.0% | 23.8% | 32.0% |

These are portfolio-level, IID, before selection bias, so they flatter k. Multiple testing and non-stationarity push toward k of 0.25-0.5, a judgement in line with the common range but not derived.

- Portfolio Kelly is not binding for a long-only unlevered book: SR 0.5, vol 16% gives f* = 3.1x; even k=0.25 is 78%. Single-name Kelly is where it goes wrong: alpha 5%, idio vol 30% gives f* = 55%, half Kelly 28%, which is about the concentration the bot reached. With alpha shrunk to 2%, f* = 22%, quarter Kelly 5.5%. A gap budget binds below all of these. Multi-asset Kelly f = inverse(Sigma)*mu has the same error-maximizing problem as Markowitz (section 3).
- Long-short: shorts hedge market beta (they lower rho in the floor) but add idiosyncratic gap risk on the upside, with no cap on loss, plus borrow cost. Apply the same G to shorts, and probably a higher one. Long-short also removes the constraint that regularizes estimation (section 3).

### Gaps
- Browne's papers (e.g. on beating a target or Kelly in the short run) were not read; I can't report what they add.
- Thorp's own statement of the a^(2/k - 1) drawdown result was not retrieved; the formula here is derived and sanity-checks at k=1, but should be checked against a primary source before being quoted as Thorp's.
- No rigorous source found for G by stock type. Estimate it from the bot's own universe: earnings-day move distribution, using say the 99th percentile.

## 3. Optimizers: error maximization, 1/N, shrinkage, BL, min variance, HRP, constraints

### Takeaway
Do not estimate expected returns per stock in an optimizer. Value is reliably added by risk-only methods (constraints, shrinkage, vol weighting), mainly as lower volatility and only sometimes as higher Sharpe; net Sharpe gains against 1/N are usually modest, and the evidence on them conflicts. For a 25-50 name long-only book, the defensible default is capped equal weight or inverse vol, with a capped blend toward min variance only if it clears 1/N in a pre-registered test.

### Cited Findings
**Error maximization**
- Michaud 1989: mean-variance optimizers are "estimation-error maximizers"; estimated performance is optimistically biased. — [Palomar, Portfolio Optimization book](https://bookdown.org/palomar/portfoliooptimizationbook/7.5-MVP-drawbacks.html) (secondary)
- Best and Grauer 1991: with only a budget constraint, weights, mean and variance are extremely sensitive to changes in asset means. With no-short constraints weights remain sensitive, but returns do not. [THEORY] — [EconPapers](https://econpapers.repec.org/RePEc:oup:rfinst:v:4:y:1991:i:2:p:315-42)
- Chopra and Ziemba 1993: errors in means matter roughly 10-11 times more than errors in variances. **Sources disagree on the exact multiple**; original not read — [whiterose paper](https://eprints.whiterose.ac.uk/79158/1/weights_final.pdf); [Palomar](https://bookdown.org/palomar/portfoliooptimizationbook/7.5-MVP-drawbacks.html).

**1/N versus optimizers**
- DeMiguel, Garlappi, Uppal 2009: of 14 models over seven datasets, none is consistently better than 1/N on Sharpe, certainty-equivalent return or turnover. The estimation window for sample mean-variance to beat 1/N, calibrated to US equities, is about 3,000 months for 25 assets and about 6,000 months for 50. Practice uses about 120 months. Extensions for estimation error reduce this only moderately. [OOS + THEORY] — [EconPapers](https://econpapers.repec.org/RePEc:oup:rfinst:v:22:y:2009:i:5:p:1915-1953); [SUFE record](https://academicnewsletter.sufe.edu.cn/info/355050)
- Yuan and Zhou 2024: 1/N is optimal in a one-factor model with diversifiable risk as N grows; estimated rules do not reach the optimal Sharpe when N is large relative to sample size. It can be beaten by blending with estimated rules when N is small, or with anomaly or machine-learning portfolios when N is large, conditional on those being profitable. [THEORY] — [JFQA](https://resolve.cambridge.org/core/services/aop-cambridge-core/content/view/4969319F5B1F3E350FB7FC8A73BA9F65/S0022109023001175a.pdf/why-naive-dollar-1n-dollar-diversification-is-not-so-naive-and-how-to-beat-it.pdf)
- **Conflict.** Kritzman, Page and Turkington 2010: more than 50,000 optimized portfolios outperform 1/N out of sample; 1/N's edge comes from rolling short-sample return estimates, not optimization, and covariance optimization alone adds value. — [CFA Institute](https://rpc.cfainstitute.org/research/financial-analysts-journal/2010/in-defense-of-optimization-the-fallacy-of-1n). Kirby and Ostdiek 2012 also attribute the DeMiguel result "largely" to research design with high estimation risk and extreme turnover. — [Cambridge abstract](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/its-all-in-the-timing-simple-active-portfolio-strategies-that-outperform-naive-diversification/05D18E04B226C6E9B8441482CC92F943). These are authors' positions and are not settled; Kritzman et al. is paywalled and read through abstract and notes only.

**What beats 1/N and by how much**

| Method | Result | Evidence | Note |
|---|---|---|---|
| Vol timing, reward-to-risk timing (Kirby-Ostdiek) | Beat 1/N even at high costs; risk-averse investors would pay about 81-108 bps a year to switch | [OOS], [working paper excerpt](https://www-cambridge-org.ezproxyberklee.flo.org/core/services/aop-cambridge-core/content/view/05D18E04B226C6E9B8441482CC92F943/S0022109012000117a.pdf/its-all-in-the-timing-simple-active-portfolio-strategies-that-outperform-naive-diversification.pdf) | Size from a draft; published figure unconfirmed. Mostly portfolio-sort data, not 25 single stocks |
| Blend, w = (1-d)*w_1/N + d*w_estimated (Tu-Zhou) | T=120, 25 assets, gamma=3: raw rules' utility -81.09%, -7.85%, 1.78%, 1.61%; blends 3.84%, 5.79%, 1.86%, 5.09%; 1/N 3.85% | [SIM], [Tu-Zhou](https://guofuzhou.github.io/TZ_JFE_10.pdf) | Two blends beat 1/N, one ties it and one trails it; assumes a calibrated model with pricing errors of plus or minus 2% |
| Nonlinear shrinkage min variance (Ledoit-Wolf 2017) | Annual SD and Sharpe, 1973-2011. See table below | [OOS], [RFS](https://www.uzh.ch/cmsssl/econ/dam/jcr:ee86799b-f478-4495-b6c5-9e3ee0b07a51/rfs_2017.pdf) | Vol win is large; Sharpe mixed |
| Long-only min variance (Jagannathan-Ma) | About 12% out-of-sample vol vs 17% for equal-weight 500 and 18% for random 25 | [OOS], [NBER](https://www.nber.org/papers/w8922.pdf) | Older sample; vol only; holds only 24-65 names |
| Black-Litterman, sample-based (Bessler et al. 2017) | Higher Sharpe than 1/N, mean-variance, min variance, net of costs | [OOS, multi-asset 1993-2011], [EconPapers](https://econpapers.repec.org/RePEc:taf:eurjfi:v:23:y:2017:i:1:p:1-30) | Asset-class indices, not stocks; numbers not read |
| Garleanu-Pedersen dynamic trading | Net Sharpe about 20% above best static strategy | [OOS-style, futures], [CBS copy](https://research-api.cbs.dk/ws/portalfiles/portal/60191441/lasse_heje_pedersen_et_al_dynamic_trading_acceptedmanuscript.pdf) | Commodity futures, against static optimizers not 1/N |

Ledoit-Wolf 2017 Table 1, 1/N versus nonlinear shrinkage min variance (NonLin); own extraction from the PDF, so check before quoting. [OOS]:

| N | 1/N SD | NonLin SD | 1/N Sharpe | NonLin Sharpe |
|---|---|---|---|---|
| 30 | 20.05 | 14.08 | 0.56 | 0.62 |
| 50 | 19.78 | 12.68 | 0.48 | 0.41 |
| 100 | 19.34 | 11.52 | 0.54 | 0.44 |
| 250 | 18.95 | 10.34 | 0.50 | 0.61 |

In the 30-100 range most relevant to this bot, min variance cuts vol by 30-40% but the Sharpe is often below 1/N, because the return also falls (e.g. N=100: 10.53% vs 5.10%). Ledoit-Wolf's own headline is the volatility win. Table is described as performance of GMV portfolios; I did not confirm cost treatment, and the paper notes monthly updating to limit turnover.

**Shrinkage and constraints**
- Ledoit and Wolf 2004: "nobody should be using the sample covariance matrix for the purpose of portfolio optimization." Shrinkage increases realized information ratio, by about 50% at a 300 bp active target in the tracking-error setting. It reports highest IR in all scenarios. [OOS, 1983-2002] — [Ledoit-Wolf](http://www.ledoit.net/honey.pdf). Formula: Sigma_hat = d*F + (1-d)*S, with F a constant-correlation target.
- **Conflict.** Jagannathan and Ma 2003: under a no-short constraint, the sample covariance matrix performs about as well as factor and shrinkage estimators (about 12% out-of-sample vol for all). Constraints act like shrinkage, trading less sampling error for more specification error. An upper bound of 2% in addition to zero does not significantly change variance. Unconstrained min-variance can involve shorts over 80% of portfolio value. A simple 50/50 average of the one-factor and sample matrices gave 10.34% vs 10.76% for Ledoit's estimator (unconstrained), suggesting the estimated intensity is not worth much. [OOS] — [NBER](https://www.nber.org/papers/w8922.pdf). So Ledoit-Wolf's advantage is larger in tracking-error and unconstrained settings, and smaller in long-only min variance, though Ledoit-Wolf 2017 says that nonlinear shrinkage is significantly better than linear at N of 50 and above, with Sharpe gains of 0.06-0.08 (12-15%) at N of 250-500 — [RFS](https://www.uzh.ch/cmsssl/econ/dam/jcr:ee86799b-f478-4495-b6c5-9e3ee0b07a51/rfs_2017.pdf).

**Hierarchical Risk Parity**
- Lopez de Prado 2016: variance of out-of-sample portfolio returns in his Monte Carlo: CLA 0.1157, IVP (inverse variance) 0.0928, HRP 0.0671. CLA has 72.47% more variance than HRP, and IVP 38.24% more; he implies a 31.3% Sharpe gain over CLA. [SIM, author's own, designed with shocks and correlation structure; expected means are zero] — [HRP paper](https://www.smallake.kr/wp-content/uploads/2020/04/SSRN-id2708678.pdf). Note he compares with CLA and IVP, not 1/N.
- Independent tests are weaker. A CBS master's thesis found lower variance in simulation but HRP behind min variance on risk measures in walk-forward tests — [CBS thesis record](https://research.cbs.dk/en/studentProjects/modern-portfolio-theory-hierarchical-risk-parity/) (not peer-reviewed). A Brazilian journal study found HRP not the best, though equal in some measures, and above the market index — [RBFin](https://periodicos.fgv.br/rbfin/article/download/89848/84802/201368). Marti's experiments on random and realistic matrices: stable, no clear gain over naive risk parity, mixed by setup — [Part II](https://gmarti.gitlab.io/qfin/2018/10/15/hierarchical-risk-parity-part-2.html); [Part III](https://gmarti.gitlab.io/qfin/2019/12/04/hierarchical-risk-parity-part-3.html) (blog). Quantopian forum post: anecdotal and weak — [archive](https://quantopian-archive.netlify.app/forum/threads/hierarchical-risk-parity-comparing-various-portfolio-diversification-techniques).
- Antonov, Lipton and Lopez de Prado 2024: analytically HRP weights are less noisy than Markowitz. Lopez de Prado is a coauthor, so this is not independent, and it speaks to noise rather than to returns or to 1/N — [SSRN](https://papers.ssrn.com/abstract=4748151); [ADIA Lab](https://www.adialab.ae/research-series/overcoming-markowitzs-instability-with-the-help-of-the-hierarchical-risk-parity).
- Portfolio Optimizer's blog post covers the implementation and clustering options, and contains no out-of-sample benchmark — [Portfolio Optimizer](https://portfoliooptimizer.io/blog/hierarchical-risk-parity-introducing-graph-theory-and-machine-learning-in-portfolio-optimizer/).

### Inferences
- Honest ranking for this bot (judgement, from evidence above): (1) hard caps enforced against broker state and capped equal weight, very high value and no estimation; (2) inverse-vol or vol-timing weights, low estimation risk and modest gain; (3) blend of 1/N and shrunk min variance with low weight on min variance, moderate gain in risk and uncertain in Sharpe; (4) HRP as an optional risk-based alternative, no proven edge over (2); (5) Black-Litterman only with a real view process; there is no stock-level evidence here; (6) unconstrained mean-variance on stock signals, no.
- Formulas: Markowitz w = (1/gamma)*inverse(Sigma)*mu. Min variance w = inverse(Sigma)*1 / (1'*inverse(Sigma)*1). Vol timing w_i = (1/sigma_i^2)^eta / sum_j (1/sigma_j^2)^eta (from memory of Kirby-Ostdiek; confirm in the paper). Black-Litterman mu = inverse(inverse(tau*Sigma) + P'*inverse(Omega)*P) * (inverse(tau*Sigma)*pi + P'*inverse(Omega)*Q) (standard form from memory).
- Most of the DeMiguel and Kritzman disagreement goes away if you separate means from covariances: rolling mean estimates are the main problem, and both camps accept that.
- Long-only itself is a regularizer (Jagannathan-Ma, Best-Grauer), so moving to long-short gives up a free shrinkage effect and increases the estimation burden. This is one argument against shorting at this size. 
- Institutional cost and capacity results do not transfer directly to $100k. Impact is negligible, so spread and turnover are the cost, which makes simple rules still cheaper to run.

### Gaps
- Kirby-Ostdiek's published tables and cost levels were not read.
- I found no large, peer-reviewed, independent test of HRP against both 1/N and min variance net of costs on US single stocks. Jain and Jain 2019 ([Risks](https://mdpi.com/2227-9091/7/3/74)) and Raffinot were seen only in fragments, so results are not reported. 
- No net-of-cost estimate specific to a $100k book with 25-50 names exists in these sources. The project should test it.

## 4. Combining signals: equal weights, the forecast combination puzzle, cost-aware trading and no-trade bands

### Takeaway
Equal-weight your signals unless you have a long sample and clear reason not to; estimated weights add noise and bias that usually exceed the gain. Reduce costs with a rule-based buy/hold band and partial trading, as these depend on few parameters and have the strongest evidence.

### Cited Findings
- Claeskens et al. 2016: treating estimated combination weights as random makes the combination biased, E y_c = mu + cov(w, y1 - y2), even when forecasts are unbiased, and increases its variance, so "optimal" weights have no guarantee of beating equal weights or even the individual forecasts. [THEORY + numerical] — [KU Leuven](https://lirias.kuleuven.be/retrieve/373254)
- Timmermann 2006: simple combinations succeed because weighted schemes add parameter estimation error; there are conditions where optimal weights are close to equal, so little is lost. Smith and Wallis 2009 give the finite-sample version: if optimal weights are near equal, a simple average can beat estimated weights. — [Wang et al. review, arXiv](https://arxiv.org/pdf/2205.04216) (secondary)
- Garleanu and Pedersen 2013: the optimal rule is to "aim in front of the target" and "trade partially towards the aim": x_t = (1 - a/lambda)*x_{t-1} + (a/lambda)*aim_t. The trading rate falls with costs and rises with risk aversion. Aim weights more persistent signals higher. Net Sharpe about 20% better than the best static alternative, in commodity futures. Assumes quadratic costs. — [Manuscript](https://research-api.cbs.dk/ws/portalfiles/portal/60191441/lasse_heje_pedersen_et_al_dynamic_trading_acceptedmanuscript.pdf). Scalar rate: a = [-(gamma*(1-rho)+lambda*rho) + sqrt((gamma*(1-rho)+lambda*rho)^2 + 4*gamma*lambda*(1-rho)^2)] / (2*(1-rho)); symbols were stripped in my text extraction, so verify against eq. 9.
- Frazzini, Israel, Moskowitz 2012 (about $1 trillion in live trades, 19 markets, 1998-2011): real costs are many times below literature estimates. Value and momentum benefit most from cost optimization. Short-term reversal does not survive at reasonable size and gains little from optimization. [LIVE] — [AQR](https://www.aqr.com/Insights/Research/Working-Paper/Trading-Costs-of-Asset-Pricing-Anomalies?aqrPDF=1). Secondary: momentum break-even size $52 billion, unverified — [Alpha Architect](https://alphaarchitect.com/the-best-research-paper-ever-written-on-trading-costs/).
- Novy-Marx and Velikov: a buy/hold spread (e.g. buy in the top 10%, sell only on leaving the top 20%) is "the single most effective simple cost mitigation strategy". It needs no model of cost or return. Anomalies with one-sided monthly turnover under 50% mostly survive costs; few with higher turnover do. [OOS on anomaly portfolios] — [NBER](https://www.nber.org/papers/w20721). **Conflict:** they see limited capacity for high-turnover momentum where Frazzini et al. see large capacity. At $100k capacity doesn't matter, but the turnover and cost lesson does. Note that the NBER link is for the same working paper I read from a local copy; check its number before citing.
- DeMiguel et al. 2020: combining characteristics lowers cost because trades net out; see section 1. — [UC3M](https://researchportal.uc3m.es/display/act524892)

### Inferences
- Signal rule: z-score each signal cross-sectionally, cap it, and average with equal weight. The weights then cost zero parameters.
- Band rule (Hypothesis, band size judgemental): enter in the top 10% of the score, exit below the top 20-30%; rebalance a position only when weight drifts more than 25% of target (for example, a 4% target, no trade between 3% and 5%). Test only 2-3 coarse widths.
- Simple rule for partial trades: trade a fixed fraction toward target, e.g. 25-50% per rebalance, when costs are quadratic; at $100k costs are mostly spread (linear), which favors no-trade bands over partial trades. Theory says bands apply under proportional costs (Constantinides, Davis-Norman, from memory; not read).
- Annual cost drag = 2 * one-way annual turnover * cost per side. At 300% one-way turnover and 5 bp per side: 0.30% a year; at 10 bp, 0.60%. These inputs are illustrative. Use the project's measured slippage.
- Frazzini's reversal result is a warning for the mean reversion sleeve, but it applies at institutional size. At $100k, impact is far smaller, so test the sleeve on the project's own measured costs and do not assume the result carries over.

### Gaps
- Timmermann, Smith-Wallis, and the 2018 revision of Frazzini et al. were not read in primary text.
- No direct test found of equal versus fitted signal weights on a retail single-stock bot.

## 5. Statistical optimization discipline, objective function and parameter budget

### Takeaway
On 6-20 years of data, only a handful of independent trials can be afforded, so the bot's 63 parameters cannot all be chosen from a backtest. Optimize a lower confidence bound on net log growth under risk constraints, never win rate, and freeze all but about 3-5 coarse parameters. Count every trial and report deflated results.

### Cited Findings
**Minimum backtest length** [THEORY/SIM]
- Bailey, Borwein, Lopez de Prado, Zhu 2014, skill-less strategies, N independent trials: E[max_N] = sqrt(1/y) * ((1-g)*Z^-1(1 - 1/N) + g*Z^-1(1 - 1/(N*e))), g = 0.5772 (Euler-Mascheroni). MinBTL (years) = [((1-g)*Z^-1(1-1/N) + g*Z^-1(1-1/(N*e))) / E[max_N]]^2 < 2*ln(N) / E[max_N]^2. With 5 years, no more than 45 independent configurations, or you are almost guaranteed an in-sample Sharpe of 1 with expected out-of-sample Sharpe of 0. With 2 years, 7 trials. A longer sample is necessary but not sufficient. Non-independent trials should be reduced to effective N, e.g. by PCA. — [Bailey et al.](https://carmamaths.org/jon/backtest.pdf)
- Same paper: strategies with memory can have negative out-of-sample Sharpe after in-sample selection, not just zero (compensation effects). — [Bailey et al.](https://carmamaths.org/jon/backtest.pdf)

**Deflated Sharpe** [THEORY]
- DSR = Z[(SR - SR0)*sqrt(T-1) / sqrt(1 - skew*SR + ((kurt-1)/4)*SR^2)], SR0 = sqrt(V[SR_n]) * ((1-g)*Z^-1(1-1/N) + g*Z^-1(1-1/(N*e))), all non-annualized. N is the number of independent trials and V the variance across trial Sharpes. Paper's example: annualized SR 2.5, 5 years of daily data, and it fails at 95% with about 90% confidence. It passes at N=46 (0.9505), and N=88 if returns were Normal. — [Bailey and Lopez de Prado](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf). I reproduced 0.90 with N=100, V=1/2 annualized, T=1250, skew=-3, kurt=10; those inputs are my recollection since the extracted PDF stripped them, but they do fit.

**PBO via CSCV** [THEORY/SIM]
- Split the T by N performance matrix into S even blocks, form all C(S,S/2) train and test pairs, find the best configuration in train, and compute its relative rank w in test. Logit: lambda = ln(w/(1-w)). PBO = share of combinations with lambda <= 0. Paper's illustrations: an overfit case with PBO 74%, where 100% of in-sample Sharpes are positive and about 78% of out-of-sample negative; a real strategy case with PBO of 0.04%. — [Bailey et al.](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf)

**CPCV and walk-forward**
- Arian, Norouzi Mobarekeh, Seco 2024: CPCV has lower PBO and better DSR than walk-forward, which shows weaker false-discovery control and more temporal variability. [historical S&P 500 data, per abstract] — [Wikipedia summary and citation](https://en.wikipedia.org/wiki/Purged_cross-validation); [SSRN copy](https://www.scribd.com/document/725401650/SSRN-id4778909). Primary text not read; no figures reported. A single walk-forward gives one path and its variance from the chosen split is not measured — [MQL5 article](https://www.mql5.com/en/articles/21603), weak source.

**Reality Check and SPA**
- White's Reality Check bootstraps the maximum performance over all rules. Hansen's SPA recentres and studentizes, as too many poor and irrelevant rules can drive Reality Check power to zero. — [Hsu and Kuan](https://c.mql5.com/forextsd/forum/211/Re-Examining%20the%20Profitability%20of%20Technical%20Analysis%20with%20Whitets%20Reality%20Check%20and%20Hansen9s%20SPA%20Tes.pdf) (via search excerpt)
- Applied: Sullivan, Timmermann and White are reported to find that technical rules lose power on US indices after the mid-1980s (a secondary excerpt; I did not pin down which paper states it, and did not read the original). Park and Irwin, US futures 1985-2004: the best rules were profitable for only 2 of 17 contracts after correction — [AgEcon](https://ageconsearch.umn.edu/record/19039). **Conflict:** a 2023 study reports some evidence for technical heuristics with stepwise SPA, in-sample — [Springer](https://link.springer.com/content/pdf/10.1007/s11408-023-00433-2.pdf).

**Shrinking backtest Sharpe**
- Harvey and Liu 2015: the 50% haircut is a rule of thumb that is too lenient for low Sharpes and too harsh for high ones. Haircut is almost always more than 50% when SR is below 0.4, and at most 25% when above 1.0. Assumes the HLZ test-count model. [THEORY + empirical] — [Harvey-Liu](https://people.duke.edu/~charvey/Research/Published_Papers/P120_Backtesting.PDF)
- Wiecki et al. 2016 (888 Quantopian algos, at least 6 months out-of-sample): backtest Sharpe predicts out-of-sample with R^2 < 0.025. Volatility and max drawdown predict much better, and more backtests means a larger gap. Non-linear models reach R^2 = 0.17. [OOS] — [Paper](https://c.mql5.com/forextsd/forum/208/All%20that%20Glitters%20Is%20Not%20Gold%20-%20Comparing%20Backtest%20and%20Out-of-Sample%20Performance%20on%20a%20Large%20Cohort%20o.pdf). Caveat: authors were at Quantopian; short out-of-sample window.
- **Conflict:** Suhonen et al., median Sharpe down 73%, as cited in the project report, is a large decay even across strategies with high backtest Sharpes, vs Harvey-Liu's at most 25% for SR above 1. Harvey-Liu only adjusts for multiple testing; Suhonen includes all decay sources — [Alpha Architect](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/).

### Inferences
Own arithmetic.

**Trials vs years.** Skill-less expected maximum Sharpe (the bar to clear before any significance margin). Assumes independent trials and SE about 1/sqrt(y):

| N trials | MinBTL for SR 1 (years) | Bar on 6 years | Bar on 20 years |
|---|---|---|---|
| 2 | 0.3 | 0.21 | 0.12 |
| 5 | 1.4 | 0.49 | 0.27 |
| 10 | 2.5 | 0.64 | 0.35 |
| 20 | 3.6 | 0.78 | 0.43 |
| 45 | 5.0 | 0.91 | 0.50 |
| 100 | 6.4 | 1.03 | 0.57 |
| 500 | 9.3 | 1.25 | 0.68 |
| 1000 | 10.6 | 1.33 | 0.73 |
| 10000 | 14.9 | 1.58 | 0.86 |

The 45 row reproduces the paper. The bars rise slowly in N, which is why hidden trials are easy to underestimate: on 6 years, picking best-of-500 can look like Sharpe 1.25 with no skill. 63 parameters at only 2 values each is 2^63 configurations; effective N is far smaller, since settings are correlated, but unknown.

**DSR on the previously quoted Sharpe 1.13 over 6 years** (from project memory; IEX data, superseded and in-sample; assume zero skew, normal kurtosis, and SD of trial Sharpes 0.5, which is a guess): N=10: DSR 0.80; N=63: 0.45; N=500: 0.17. It does not pass 95% for any N here.

**Bayesian shrink.** Prior SR ~ Normal(0, tau^2), observed SR with standard error SE: E[SR | obs] = obs * tau^2 / (tau^2 + SE^2). Obs 1.13 over 6 years has SE 0.52. tau=0.3 gives 0.28; tau=0.5 gives 0.54. A reasonable sceptic's posterior is about a quarter to a half of backtest, in line with the empirical decay. tau is a judgement.

**Plateaus.** The standard error of a difference in Sharpe between two variants is about sqrt(2*(1-rho_v)/y), with rho_v the correlation between their returns. rho_v 0.9, 20 years: 0.10; 6 years: 0.18. So variants within about 0.35 Sharpe on 6 years, or 0.2 on 20 years, can't be told apart (2 SE). Rule: choose the middle of a broad plateau, and require neighbours at plus or minus 1-2 grid steps to stay within 2 SE. A sharp peak is a rejection. Evidence for this rule is logical rather than empirical; I found no direct test comparing plateau selection with peak selection.

**Objective function** (judgement + math)
- Maximize: lower confidence bound on net log growth, LCB = mean(log(1+r_net))*252 - 2*SE, with r_net under stressed costs (say double measured slippage), subject to hard constraints: max single-name stress loss, sector stress, drawdown limit, and must beat same-universe equal weight, SPY and random-entry placebo.
- Why log growth: g is approx mu - sigma^2/2. It is what compounding delivers and penalizes concentration and volatility, the bot's actual failure. Sharpe ignores scale, so it can't show that doubling a position costs growth, and it hides gap tails. Sharpe remains the better metric for comparing signals when leverage is a free choice, and it feeds DSR. Use Sharpe to test significance, log growth to choose size.
- Conflict: log growth is more sensitive to tail outcomes and therefore has larger sampling error than Sharpe; do not fit to it finely either.
- Why win rate is a bad objective. Expectancy = p*W - (1-p)*L. Break-even p = L/(W+L). For a driftless price, a bracket with target +a and stop -b has P(win) = b/(a+b) and zero expected P&L (optional stopping). A +1%/-9% bracket wins 90% of the time with no edge at all, so win rate can be raised at will by tightening the target and widening the stop. Doing so also increases gap and tail exposure, and the wins are capped. It also ignores size: a bot with a high win rate can still lose heavily if its biggest positions are the losers, as in the report's COP, SLB and NOW finding. Win rate is a diagnostic only.

**Parameter budget** (judgement, derived from the MinBTL table)
- About 20 years of data (consolidated), target trial budget at most 10-20 total, spent across the project's life: 3-5 free parameters, each with 2-3 preset coarse values, and not all crossed.
- Fix the rest by convention or theory: momentum 12-1 month, 200-day trend, monthly rebalance, equal signal weights; if it can't be defended without a backtest, delete it. Report: "Reducing the parameter count is the one design direction the evidence favours consistently", per the project's evidence ([Suhonen via Alpha Architect](https://alphaarchitect.com/looking-at-alternatives-avoid-complexity-and-magical-backtests/); [Falck et al.](https://arxiv.org/pdf/2105.01380)).
- Keep an append-only trial ledger: all configurations ever run, including those from prior work (the existing composite counts toward the budget, and the held-out data has already been looked at, so it's not clean). New clean data can only come from paper or live trading going forward.
- Order: (1) pre-register, (2) test on CPCV/CSCV with purging, report PBO, (3) DSR using the ledger N, (4) SPA against equal weight, (5) walk-forward as a last sanity check, (6) forward paper trade, (7) deploy at reduced size. CPCV path count, from memory: C(N,k)*k/N. Pass bars: PBO below 10-20%, DSR above 95%: conventions, not evidence.

### Gaps
- Primary text of Arian et al., White 2000, Hansen 2005, and Sullivan et al. not read.
- No source gives a formal parameter budget; the numbers here are my inference.
- Whether Bayesian shrink outperforms DSR in practice: nothing found.

## 6. Drawdown math, time under water, CPPI and Grossman-Zhou, tail hedges

### Takeaway
At Sharpe below 1 and equity-like vol, deep and long drawdowns are normal, so an absolute 10% breaker on a fully invested equity book will trip routinely and can strand capital. Control drawdown in advance by lower exposure and position limits. Buying puts has a persistent cost; at this size, smaller positions are the practical tail hedge.

### Cited Findings
- Magdon-Ismail et al. 2004 derive the distribution and expected value of maximum drawdown for Brownian motion with drift, analytic at zero drift and an infinite series otherwise. — [Cambridge](https://www.cambridge.org/core/journals/journal-of-applied-probability/article/on-the-maximum-drawdown-of-a-brownian-motion/F9E3B8A454B020DDEBF0AC3390EF7807); [MathWorks emaxdrawdown](https://www.mathworks.com/help/finance/emaxdrawdown.html)
- Grossman and Zhou 1993: for CRRA utility, the optimal risky holding is proportional to the surplus W_t - alpha*M_t, with M_t running maximum wealth and alpha the fraction that may not be breached. It looks like CPPI (Black-Perold 1987; Grossman-Vila 1989). [THEORY, continuous time] — [IDEAS](https://ideas.repec.org/a/bla/mathfi/v3y1993i3p241-276.html); [NYU seminar page](https://math.nyu.edu/faculty/avellane/sgrossman.html). Extended to n assets by Cvitanic and Karatzas 1994 — [ar5iv](https://ar5iv.arxiv.org/html/1110.6289).
- MacLean, Thorp, Ziemba note practitioners who protect capital cut risk sharply as drawdown grows — [paper](https://www.stat.berkeley.edu/~aldous/157/Papers/Good_Bad_Kelly.pdf).
- AQR (Ilmanen et al. 2021): buying 5% OTM one-month index puts has persistently negative return over 35 years, in all series studied (including longer-dated and further-out puts), against a positive return for multi-asset Trend. Puts make timely gains in sharp falls but give them back buying more expensive puts. They prefer Trend, largely on cost. An index of active tail managers (created 2015) returned around -2% a year, and -8% a year in the 2010s, with possible survivorship. Standalone option hedges may spend most of their allocated capital over a decade such as 2009-19. — [AQR JSI](https://www.aqr.com/-/media/AQR/Documents/Journal-Articles/Journal-of-Systematic-Investing-Vol-1-Issue-1--Tail-Risk-Hedging-AQR.pdf). Caveat: AQR sells trend strategies, a conflict of interest.
- Man Institute: a portfolio hedged with plain S&P puts underperformed by more than 80% from August 2006 to March 2019 — [Man Institute](https://www.man.com/maninstitute/hedge-survival-making-it-to-the-next-crisis). Caveat: the exact hedge scale matters; Man also sells trend.
- **Conflict:** AQR concedes the drag may be offset if a hedge lets an investor take more equity risk, or by skilled active managers. Puts also are more reliable in the very fastest crash: AQR's own tables compare fast and slow events. MSCI's review asks whether hedging paid off — [MSCI](https://www.msci.com/research-and-insights/blog-post/did-hedging-tail-risk-pay-off) (not read in detail). Proponents such as Universa were not reviewed.

### Inferences
Own arithmetic and own Monte Carlo (Gaussian iid daily log returns, 1000 paths, 10 years, vol 15%; SR = annual log drift / vol; no gaps or fat tails, so real outcomes are worse). Closed forms: zero drift E[MDD] = sqrt(pi/2)*sigma*sqrt(T), about 1.2533*sigma*sqrt(T) (0.594 vs 0.581 simulated). Positive drift large-T: E[MDD] = (2*sigma/SR)*Q(SR^2*T/2), Q(x) approx 0.25*ln(x) + 0.49 for large x, an approximation I recalled and checked: SR 1 gives 0.268 vs 0.265 simulated.

| SR | Mean max DD (10y) | 95th pct max DD | Mean longest time under water |
|---|---|---|---|
| 0.0 | 44% | 65% | 6.3 yrs (horizon-limited) |
| 0.3 | 35% | 54% | 4.6 yrs |
| 0.5 | 31% | 46% | 3.6 yrs |
| 0.7 | 27% | 41% | 2.8 yrs |
| 1.0 | 23% | 35% | 1.9 yrs |
| 1.5 | 19% | 28% | 1.3 yrs |

- Log drawdown scales about with vol at fixed Sharpe: SR 0.7 at 10% vol gives mean near 19%; at 6%, near 12%. A 10% breaker at 15% vol sits far under the mean even for a very good strategy; the "absorbing" stranding in the project report is the expected result, and it needs roughly 5% vol or a much wider limit. Drawdown at this level can't distinguish a broken strategy from a normal one, since SR 1.0 still has mean 23%.
- Time-under-water shows the live record can't verify an edge fast: with SR 0.5, a multi-year drawdown is normal. Sharpe's standard error over 1 year is about 1.06.
- Recovery math: a loss L needs L/(1-L) to recover: 10% needs 11.1%, 20% needs 25%, 50% needs 100%.
- CPPI worked example: risky = m*(W - alpha*M). Taking the project report's stored peak $106,015 and alpha 0.85: floor $90,113. Equity $97,269 has cushion $7,156; m=3 gives risky $21,467, 22% invested. Two consequences. First, the rule behaves as near-absorbing: as W nears the floor, risky goes to zero, and with cash near zero yield it may never recover (the same failure as R3 in the report). Second, a gap can break the floor when m*G >= 1: m=3 fails at -33%, m=5 at -20%. The continuous-time theory doesn't cover this. A floor should therefore apply to total book with a low m, and a reset (time-based or partial exposure floor) should be added. That reset makes it non-optimal under the theory, but keeps it from stranding.
- Softer alternative (Hypothesis): scale exposure smoothly, e.g. target_exposure = clip(1 - DD/DD_max, 0.3, 1), with a re-risking rule tied to time or trend, and test it against no scaling. Add it only if it clears the 1/N and placebo bars and counts toward the trial budget.
- Tail hedge at $100k: index put costs, contract size and spread make a monthly program awkward and likely a drag of a few percent. Cheaper defenses, in order: cap names and sectors, reduce gross, avoid holding through earnings at full size, and a month-end trend rule on the core (the report already raises this). Each is testable, and all reduce tails without an option premium. These are judgement, and the size of the drag at retail scale has not been measured.

### Gaps
- The Bailey and Lopez de Prado triple-penance result (time under water about three times the time to max drawdown) was not retrieved; I recall the claim but did not verify it.
- The Q(x) approximation constants are from memory, checked by simulation only for a few values. The exact Grossman-Zhou multiplier was not verified from the primary source; a blog gives one ([skybluerw](https://skybluerw.github.io/posts/drawdown-control/)), unverified.
- AQR's annual Put cost figure was not extracted; Figure 1 values were not in the text layer.
- Retail-scale put hedge costs and fat-tail-adjusted drawdown tables are untested here. Bootstrapping the bot's own returns would give better numbers.
