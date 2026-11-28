# Datasets for edge: shopping list and required project changes

All vendor prices and terms were checked on 2026-11-01 unless stated otherwise. Labels: [Primary] = vendor, regulator or paper page opened directly. [Secondary] = third-party page or search snippet, not confirmed at source. [Unverified] = could not confirm. This is a reading of licence text, not legal advice.

## Can a small trader have a data edge at all?

### Takeaway
Probably not in the sense of knowing something first. A $100/month budget buys data that many other people already have, and the published signals built on it have decayed. What the data can realistically buy is a measurement edge: not trading a strategy that only looks good because of bad data. The second-order possibility is trading small, slow signals in places large funds cannot use, but this bot's 63 mega caps are where the evidence is weakest.

### Cited Findings
- Across 97 published predictors, portfolio returns are 26% lower out of sample and 58% lower after publication. The authors attribute about 32 points of that to publication-informed trading. Declines are larger for stronger predictors, and returns are higher in high-idiosyncratic-risk, low-liquidity stocks. — [McLean & Pontiff 2016](https://www.gwern.net/doc/economics/2016-mclean.pdf) [Primary, abstract read]
- The average anomaly's expected return is about 4 bps per month net of data mining and trading costs. The strongest net at most 10 bps, and combinations about 20 bps. — [Chen & Velikov, JFQA 2023, via search snippet of the published version](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/zeroing-in-on-the-expected-returns-of-anomalies/945133D5A3ECEEAF466AEE91551FD225) [Secondary]
- The signals themselves are mostly real in sample: 98% of reproductions of clearly significant predictors have t-stats above 1.96. — [Chen & Zimmermann](https://papers.ssrn.com/abstract=3604626) [Secondary, snippet]
- Unequal access to satellite data raised information asymmetry without immediately improving price discovery. Sophisticated investors who can afford the data and its processing can trade profitably against individual investors, and individual buying around these reports became less informed. — [Katona, Painter, Patatoukas & Zeng, JFQA 2025](https://resolve.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/on-the-capital-market-consequences-of-big-data-evidence-from-outer-space/2F5F99D68D1F8940F61578F198D6C005) [Secondary, snippet]
- Satellite and consumer-transaction data increased price informativeness by lowering information acquisition costs. — [Zhu, RFS 2019](https://econpapers.repec.org/RePEc:oup:rfinst:v:32:y:2019:i:5:p:2021-2061.) [Secondary, abstract summary]
- The release of parking-lot satellite data reduced fund managers' stock-picking ability in the affected stocks. Few managers, mostly quant funds, use such data effectively. — [Bonelli & Foucault, working paper](https://swlb1.aeaweb.org/conference/2025/program/paper/44sGrR3h) [Secondary]
- Cheap, low-precision signals get into prices earlier and can reduce demand for more precise analysis. — [Dugast & Foucault, JFE 2018](https://econpapers.repec.org/RePEc:eee:jfinec:v:130:y:2018:i:2:p:367-391) [Secondary]
- About 30% of transactional-data subscriptions cost over $150,000 a year, though some alternative data sells for under $25,000 or is free. — [Neudata via Institutional Investor](https://www.institutionalinvestor.com/article/2bsx5x6m2pew8jzgavmyo/corner-office/how-much-are-managers-paying-for-data) [Secondary, article date not confirmed]
- More than a third of hedge funds using alternative data spent over $1 million a year on it (2019). — [Lowenstein Sandler survey via Institutional Investor](https://www.institutionalinvestor.com/article/b1mf7j9918j9lg/How-Much-Are-Managers-Paying-for-Data) [Secondary]

### Inferences
- Evidence on the value of alternative data supports a strong prior: the money goes to whoever gets it first and can process it, and individuals tend to be on the losing side of that trade.
- The realistic small-trader advantages are low market impact, no mandate limits and tolerance for small capacity. Those advantages pay most in less liquid stocks, not in AAPL or JPM.
- **The universe decision comes before any data purchase.** Several signals below are stated to be stronger in small or illiquid stocks. Data bought for a 63-mega-cap bot will often test the wrong population.
- Fixed data cost is a hurdle that scales badly. Sharadar at $499/year is 2.0% of a $25,000 account, 0.5% of $100,000 and 0.1% of $500,000. Account size was not part of this research, so apply the relevant row.
- Chui Twin's loss to consensus over 6 quarters of one company has too few observations to prove much either way, but it does not support a forecasting edge. Its edge against prices remains untested.

### Gaps
- I found no direct measurement of data-edge profitability for individual systematic traders.
- Published net-of-cost estimates reflect their authors' cost assumptions, and I did not check how those apply to a small account.

## Baseline data: SIP vs IEX, survivorship-free prices, point-in-time membership, and WRDS rights

### Takeaway
Three actions matter. First, test whether the free Alpaca plan can backfill SIP daily bars, which would cost nothing. Second, buy a survivorship-free history with S&P 500 membership: Sharadar is the cheapest bundle, and Norgate has the clearest trading licence. Third, use WRDS only for genuine academic work. Its terms rule out building or tuning a personal live bot from WRDS data.

### Cited Findings

**SIP vs IEX**
- Alpaca Free is $0 with IEX only. Algo Trader Plus is $99/month with all US exchanges and real-time OPRA. — [Alpaca data page](https://alpaca.markets/data) [Primary]
- Alpaca's Basic plan restricts only the "latest 15 minutes" of historical data, and its docs give history "since 2016", while the marketing page says "7+ years". — [Alpaca docs](https://docs.alpaca.markets/docs/about-market-data-api) [Primary]
- A staff workaround for the recent-SIP error on the free plan is to leave `end` unset. — [Alpaca forum, Aug 2024](https://forum.alpaca.markets/t/subscription-does-not-permit-querying-recent-sip-data/14751) [Primary forum]
- IEX share is roughly 3-4% of total US equity volume, depending on period and definition. One search summary gave about 4% for Q2 2026, and another gave 3.2% for Q4 2025. — [IEX profile](https://geo.sig.ai/brands/iex-group) [Secondary; exact Q2 2026 source not pinned]
- Off-exchange trading was 50.1% of US volume in July 2026, on 17.42 billion shares of average daily volume. — [Cboe July brief](https://www.cboe.com/insights/posts/market-metrics-that-matter-u-s-cash-equities-july-volume-briefing) [Secondary, snippet]

**Alpaca cannot fix survivorship**
- Alpaca staff said in Dec 2025 that there is no endpoint for historical assets, though one with an `asof` parameter may come. Invalid old symbols are replaced by numbers or suffixes. — [Alpaca forum](https://forum.alpaca.markets/t/delisted-tickers/18227) [Primary forum]
- A user reported that inactive symbols returned no bars. — [Alpaca forum](https://forum.alpaca.markets/t/get-historical-data-for-inactive-stocks/10097) [Secondary, snippet]
- A ticker's bars have been reported as mixing two different companies. — [Alpaca forum, symbol Q](https://forum.alpaca.markets/t/fixing-data-historical-bars-of-symbol-q-are-comprised-of-two-different-stocks/18184) [Secondary, title and snippet]

**Survivorship-free vendors (2026-11-01)**

| Vendor | Price | Delisted coverage | Point-in-time membership | Licence for own-account trading |
|---|---|---|---|---|
| [Sharadar direct](https://sharadar.com/llms.txt) [Primary] | Bundle: 5y $29/mo ($299/yr), 10y $49/mo ($399/yr), full $69/mo ($499/yr) | "Survivorship-bias-free, including delisted securities" | `sp500` table in Bundle; S&P 500 only per [secondary source](https://frontierledger.ai/strategy-backtesting-evaluation/survivorship-bias-free-equity-universes-data-vendors-compared) | **Ambiguous.** [Terms](https://sharadar.com/terms): natural persons, personal use; bars professional or commercial use and trading for others; silent on own-account automated trading. No date shown. |
| [Norgate US Platinum](https://norgatedata.com/stockmarketpackages.php) [Primary] | $346.50/6mo or $630/12mo; Diamond $433.13 or $787.50; not cancellable | Included, back to 1990 (Diamond 1950) | Historical constituents included | **Clearest.** [EULA dated 20261002](https://norgatedata.com/subscribe/eula.php): personal use includes "personal investment or trading, research, backtesting"; no commercial use or redistribution. |
| [EODHD](https://eodhd.com/pricing) [Primary] | EOD $19.99/mo; all-in-one $99.99/mo; 50% student discount for 12 months | Conflicting: [26,000+](https://eodhd.com/financial-apis/landing-delisted/) vs [11,000+ or 12,000+](https://eodhd.com/financial-academy/financial-faq/historical-stock-prices-for-delisted-companies) tickers [Secondary]; reused symbols use an `_old` suffix | Not confirmed | [Terms](https://eodhd.com/financial-apis/terms-conditions) allow non-professional "personal investment activities"; footer says prices are "indicative and not appropriate for trading purposes". |
| [Tiingo](https://www.tiingo.com/about/pricing) [Primary] | Free tier (500 symbols/month, 1,000 requests/day); Power $30/mo; fundamentals extra | Not stated on the pricing page | Not confirmed | "Internal use" for your own personal use. Best as a reconciliation source. |
| [Massive (ex-Polygon)](https://massive.com/pricing) [Primary] | Stocks Advanced $199/mo; Financials $29/mo; lower tiers [$29 and $79, third-party, May 2026](https://qveris.ai/guides/polygon-pricing-optimized/) | Bars exist, metadata sparse per [secondary source](https://frontierledger.ai/strategy-backtesting-evaluation/survivorship-bias-free-equity-universes-data-vendors-compared) | Not confirmed | Individual use only; [professional use needs a business licence](https://massive.com/knowledge-base/article/what-are-the-different-polygon-subscriptions-i-can-use). |
| [Databento](https://databento.com/pricing) [Primary] | Usage-based history; Standard $199/mo; $125 credits | Captures traded symbols; consolidated daily history reportedly starts March 2023 per [secondary source](https://frontierledger.ai/strategy-backtesting-evaluation/survivorship-bias-free-equity-universes-data-vendors-compared) | Not confirmed | Dataset-level terms not verified. Overkill for a daily bot. |

- Sharadar coverage per QuantRocket: fundamentals since 1990, prices since 1998, insiders since 2005, institutions since 2013, 8-K events since 1993, S&P 500 changes since 1957. — [QuantRocket](https://www.quantrocket.com/sharadar/) [Secondary]
- Most commercial vendors do not record delisting returns, including Norgate and Sharadar, so the backtester must assume an exit value. — [Frontier Ledger, updated June 2026](https://frontierledger.ai/strategy-backtesting-evaluation/survivorship-bias-free-equity-universes-data-vendors-compared) [Secondary, low-authority site; test before relying on it]
- The same page reports Shumway & Warther (1999): missing Nasdaq performance-delisting returns average about -55%, against a -30% NYSE/AMEX correction. [Secondary citation; original not opened]

**WRDS and Princeton**
- "The WRDS services are for academic and non-commercial research purposes only." "Users may not use data downloaded from the WRDS database for any non-academic or commercial endeavor." Individual accounts are offered to enrolled PhD, Masters and undergraduate students at subscriber institutions, and access ends when the affiliation ends. Automation is permitted only on the WRDS Cloud server. The Subscription Agreement governs if terms conflict. — [WRDS ToU, last updated 2026-08-25](https://wrds-www.wharton.upenn.edu/users/tou/) [Primary]
- The ToU contains no trading-specific clause. Its general ban is what applies. [Primary, same page]
- Princeton's guide says: "Data is for academic purposes at Princeton University only." It lists Compustat, CRSP, IBES, ISS, MSCI, Markit and others, per the search summary also OptionMetrics and TAQ. New logins can take up to 48 hours. — [Princeton guide](https://libguides.princeton.edu/econ-finance/majorfinancial) [Primary]
- OptionMetrics must support "the teaching & research of Princeton University". IvyDB US runs from January 1996, with WRDS data through August 2025, typically updated each July. Newer data requests go to the contact on the guide. — [Princeton options guide](https://libguides.princeton.edu/econ-finance/options) [Primary]
- Older CRSP subscriber agreements (1998-99) required prior permission for any non-academic or profit-making use. — [archived agreement](https://terpconnect.umd.edu/~wermers/ftpsite/fnce7200/asustock.pdf) [Secondary, archived, possibly superseded]
- Bloomberg at Princeton is also academic-use only, and downloading is "extremely limited". — [Princeton guide](https://libguides.princeton.edu/econ-finance/majorfinancial) [Primary]

### Inferences
- **Treat WRDS as off limits for bot development.** My reading: using CRSP, Compustat, IBES, TAQ or OptionMetrics to select signals, tune parameters or feed a live personal account is a "non-academic endeavor", even with no resale. A real thesis or course paper is allowed. Moving conclusions from such a paper into a personal bot is a grey zone, so ask the Princeton data librarian in writing first. Do not store WRDS extracts in this repo.
- WRDS is also operationally unfit for live use: annual options updates, stale data and loss of access on graduation.
- Open Source Asset Pricing is a usable free map of which signals exist and how they have held up, but [the site does not state a data licence](https://www.openassetpricing.com/). It was last updated 2026-10-28. Check its terms before using it in the project.
- **Sharadar full Bundle is the best first purchase** because one subscription covers prices, delisted names, S&P 500 history, fundamentals, Form 4 and 13F. Email Sharadar to confirm that a personally owned automated account counts as personal use, and keep the reply. If the answer is unclear, Norgate Platinum is the fallback for prices and membership.
- Moving daily research from IEX to SIP should give real volume and consolidated closes, and may extend history from 2020-07 to 2016. Any volume filter or volume-based signal built on IEX volume measures only a small slice of trading.
- `pipeline.py` line 45 passes today's date as `end`, so a SIP request could hit the recent-data error. Leave `end` unset or use the prior session.

### Gaps
- Whether the free plan serves SIP daily bars was not tested. I did not use the project's API keys. A search snippet quoted Alpaca staff saying free users get identical SIP bars older than 15 minutes, but I could not re-locate that thread. A single `feed=sip` call settles it.
- Sharadar's price through Nasdaq Data Link is shown only after login. Sharadar's direct price is the one verified here.
- Whether Princeton's own WRDS subscription includes every dataset, and its Subscription Agreement text, were not available.
- Norgate's operating-system requirements and exact Python access by tier were not confirmed. Check them before buying, because the bot deploys on EC2.

## Fundamentals and events

### Takeaway
SEC EDGAR is free, has real acceptance timestamps and covers most needs: fundamentals, actual earnings release times, Form 4 and filing text. Sharadar saves the parsing work. Estimates and revisions have no verified cheap point-in-time source, so start snapshotting them rather than buying them. Short interest is free, but the trading value in mega caps is unproven.

### Cited Findings

**EDGAR and fundamentals**
- EDGAR APIs need no key. Submissions update typically in under a second and XBRL in under a minute. `companyfacts.zip` and `submissions.zip` are republished nightly at about 3:00 a.m. ET. — [SEC API page](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) [Primary]
- Fair access limit is 10 requests per second, with a declared User-Agent. — [SEC](https://www.sec.gov/os/accessing-edgar-data) [Primary]
- Chui Twin already implements this. `adapters/edgar.py` sets `available_at` to the EDGAR acceptance time for extracted ground truth and to `filed` + 1 day for XBRL facts, and it keeps `accn`. — local file `chui/adapters/edgar.py` lines 9, 144, 247 [Primary]
- Sharadar SF1 separates as-reported (ARQ/ARY) from most-recent-reported (MRQ/MRY) and carries the filing date as `datekey`. — [dev.to comparison](https://dev.to/pickuma/financial-modeling-prep-vs-sharadar-fundamental-data-apis-for-quant-backtests-la2) [Secondary]; [Sharadar says the data is point-in-time without explaining the mechanics](https://sharadar.com/llms.txt) [Primary]
- Massive sells financials at $29/month. — [Massive](https://massive.com/pricing) [Primary]
- Compustat Point-in-Time tracks changes with point dates since 1987 for North America. — [S&P](https://marketplace.spglobal.com/en/datasets/compustat-fundamentals-(8)) [Secondary, vendor page snippet]; quote-based, and the WRDS academic restriction applies to WRDS access.

**Earnings dates**
- `utils/earnings.py` takes the nearest yfinance date, fails open, and blocks entries from 5 days before to 2 days after. — local file lines 12, 29-55; `config/settings.py` lines 30-32 [Primary]
- Vendor dates are also imperfect. When IBES and Compustat disagree, the earlier date is usually right — [DellaVigna & Pollet via later paper](https://informahealthcare.com/doi/abs/10.1080/09638180.2013.782820). Many IBES "announcement dates" are not announcement dates — [Acker & Duck](https://ideas.repec.org/p/bri/uobdis/09-611.html). IBES timestamps run late — [Hoechle et al.](https://ideas.repec.org/p/usg/sfwpfi/201215.html). [All Secondary, snippets]
- After-hours announcements exceed 40% and appear in prices one trading day after the Compustat or IBES date. — [Auckland study](https://researchspace.auckland.ac.nz/handle/2292/9833) [Secondary]
- The earnings announcement premium is large, robust and strong in large-cap stocks. — [Frazzini & Lamont, NBER w13090](https://www.nber.org/papers/w13090) [Secondary, snippet of a primary page]
- A 46-country study also finds a premium, with 9 of 20 testable countries significant, and supports an attention explanation over a risk one. — [Barber et al. 2013](https://lbsresearch.london.edu/id/eprint/391) [Secondary]

**Earnings drift and estimates**
- Post-earnings drift has been non-existent for large stocks since 2006. — [Martineau, CFR 2022](https://cfr.ivo-welch.info/published/papers/martineau2021rest.pdf) [Secondary, snippet]
- 2025 papers dispute this, but a rebuttal reports that removing microcaps (about 3% of market value) makes the drift vanish. — [UCLA Anderson Review](https://anderson-review.ucla.edu/is-post-earnings-announcement-drift-a-thing-again/); [blog on the rebuttal](https://optionpit.com/?p=116424) [Secondary; contested]
- No public price lists turned up for Zacks, Estimize, Visible Alpha or IBES. — [search of vendor pages including LSEG](https://www.lseg.com/en/data-catalogue/company-data/ibes-estimates/estimate-analytics) [Gap in public pricing]
- FMP's list price is reported as $22, $59 and $149/month (another source says $139 for the top tier). Its [own page returned 403](https://site.financialmodelingprep.com/pricing-plans). — [multiples.vc, May 2026](https://multiples.vc/compare/fmp-api-alternatives) [Secondary, Unverified]

**Insiders, 13F, short interest, index changes**
- Opportunistic insider trades earn 82 bps per month value-weighted, routine trades carry no signal, and about 55% of trades are routine. Sample is 1986-2007. — [Cohen, Malloy & Pomorski](https://www.nber.org/papers/w16454) [Secondary, snippets of primary pages]
- Sharadar's Bundle includes insiders and institutional holdings. — [Sharadar](https://sharadar.com/llms.txt) [Primary]
- FINRA short interest is twice monthly, published on the 7th business day after settlement. The API and grid hold 5 rolling years, historical files are downloadable, and corrections show only the latest values. No fee is stated. — [FINRA](https://www.finra.org/finra-data/browse-catalog/equity-short-interest) [Primary]
- Aggregate short interest predicted market returns in 1973-2013, with annual R-squared of 12.89% in sample and 13.24% out of sample and utility gains over 300 bps a year. It is detrended. — [Rapach, Ringgenberg & Zhou, JFE 2016](https://econpapers.repec.org/RePEc:eee:jfinec:v:121:y:2016:i:1:p:46-65) [Secondary]
- A practitioner review found underperformance in 1990-95 and 2000-07 and doubted it beats an index after costs. — [CXO Advisory](https://cxoadvisory.com/short-selling/aggregate-short-interest-and-future-stock-market-returns) [Secondary]
- S&P 500 addition abnormal returns fell from about 7.4% in the 1990s to under 1% in the latest decade. — [Greenwood & Sammon, JF 2025](https://papers.ssrn.com/abstract=4294297) [Secondary, abstract]

### Inferences
- **Replace yfinance for past dates with EDGAR.** 8-K Item 2.02 acceptance time gives a true release time and session (before open, intraday, after close). Item 2.02 mapping is from my own knowledge, so confirm it. Future dates still need a calendar source; snapshot one daily so the bot's knowledge at each date is stored.
- **The earnings filter may be hurting returns.** The bot blocks entries near earnings, and the announcement premium is reported as strong in large caps. Test the filter with accurate dates before paying for any better calendar. The filter's benefit is unproven in the sources I found.
- Drop post-earnings drift as a mega-cap signal, and do not buy estimates for it. Chui's untested edge is the one reason to want consensus: forecast minus consensus against the announcement return. Chui covers two companies, so it needs far more firm-quarters before any data purchase can be justified.
- Form 4 is the cheapest stock-level test, but its evidence ends in 2007 and is not specific to large caps. Index-change trading has decayed, so membership data is for universe construction only.
- Aggregate short interest is at most a slow regime input. Two revised snapshots a month, a contested record and an existing regime filter make it low priority. Snapshot it, because FINRA's corrections overwrite prior values.

### Gaps
- Buybacks and 13F signals: I did not find or evaluate evidence, so make no assumption either way. 13F's 45-day filing lag and Form 4's 2-business-day deadline are from my own knowledge and were not checked.
- No post-2007 large-cap test of opportunistic insider buying was found.
- I found no verified point-in-time status for FMP estimates. Hirshleifer and revision evidence was not found.
- Whether borrow costs can be obtained cheaply was not verified. Markit is institutional, and Princeton's access is academic only.

## Options data: is implied vol, skew or put-call data worth it?

### Takeaway
Options have the strongest published stock-level evidence of any non-price dataset here, but recent work attributes much of the implied-vol-spread signal to stock borrow fees. That makes it a poor fit for a long-only bot in easy-to-borrow mega caps. Run a one-month, roughly $40 test rather than subscribing.

### Cited Findings
- Stocks with relatively expensive calls beat those with relatively expensive puts by 50 bps per week. The authors report a gradual reduction over time, and predictability is larger with high option liquidity and low stock liquidity. — [Cremers & Weinbaum 2010](https://ideas.repec.org/a/cup/jfinqa/v45y2010i02p335-367_00.html) [Secondary, abstract]
- Steepest-smirk stocks underperform flattest-smirk stocks by 10.9% a year risk-adjusted, persisting at least 6 months. — [Xing, Zhang & Zhao 2010](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/what-does-the-individual-option-volatility-smirk-tell-us-about-future-equity-returns/ECFD16BA9ACBDC8D577D1BD866FBEA72) [Secondary, abstract]
- Low put-call ratio stocks beat high-ratio stocks by over 40 bps next day and over 1% next week, using buyer-initiated opening volume. The source is nonpublic information held by option traders. Publicly observable signals predicted for only one or two days and then reversed. — [Pan & Poteshman](https://nber.org/system/files/working_papers/w10925/w10925.pdf) [Secondary, snippet of primary paper]
- Option-implied measures' predictability is consistent with implied vols reflecting stock borrow fees, which are already known to predict returns. — [Muravyev, Pearson & Pollet, JFE 2025](https://ideas.repec.org/a/eee/jfinec/v172y2025ics0304405x25001618.html); [Gies summary, Jan 2026](https://giesbusiness.illinois.edu/news/2026/01/07/study--borrowing-fee-is-the-variable-that-debunks-theory-that-options-predict-future-stock-returns) [Secondary]

**Sources (2026-11-01)**
- ThetaData: Options Value $40/mo (6y, 1-minute), Standard $80/mo (10y, tick), Pro $160/mo (14y). "Individual Personal use only, no redistribution or business use." — [ThetaData](https://www.thetadata.net/pricing) [Primary]
- ORATS: Delayed $199/mo, Live $299/mo, Intraday $599/mo, EOD back to 2007, includes skew, IV rank and earnings history. — [ORATS](https://orats.com/data-api) [Primary]
- Alpaca: Free has the indicative options feed, and $99/mo has OPRA. — [Alpaca docs](https://docs.alpaca.markets/docs/about-market-data-api) [Primary]
- EODHD options add-on: $29.99/mo. — [EODHD](https://eodhd.com/pricing) [Primary]
- Massive: snapshots carry Greeks and IV, and paid tiers exist. — [Massive KB](https://massive.com/knowledge-base/article/what-are-the-different-polygon-subscriptions-i-can-use) [Primary]; option tier prices could not be confirmed.
- OptionMetrics: no public retail price. One government IvyDB US contract was $265,689. — [GovTribe](https://govtribe.com/vendors/optionmetrics-llc-4j4r3) [Secondary]

### Inferences
- Borrow fees should matter little for most of the 63 names, and the bot is long-only. So expect a weak signal in this universe, with the skew result the best remaining candidate as a negative filter. Treat that as a hypothesis, since none of these papers tested this exact universe.
- Test design: one month of ThetaData Options Value, compute daily skew and call-minus-put IV for 63 names from 2020, and test only whether excluding the worst decile improves existing entries. Pre-register one signal to limit overfitting. Check ThetaData's cancellation and data-retention rules first.
- Do not chase the Pan-Poteshman result: its strong form needs buyer-initiated opening volume, and the public form lasted only a day or two and reversed.

### Gaps
- No post-2010 replication of the smirk effect was found, and nothing specific to mega caps.
- Neuhierl's option-characteristics work was not retrieved.
- Cboe DataShop open-close pricing and the start date of Alpaca's options history were not verified.

## Macro and cross-asset

### Takeaway
It is free, so add it, but expect risk control rather than alpha. The one immediate action is using Cboe VIX instead of a realized-vol proxy, and storing your own credit-spread history because FRED now truncates it.

### Cited Findings
- FRED ICE BofA series include only 3 years of observations starting April 2026. — [FRED series notes](https://fred.stlouisfed.org/data/BAMLC1A0C13Y) [Primary via snippet]
- ICE may enforce its rights as third-party beneficiary of FRED's terms. — [FRED graph note](https://fred.stlouisfed.org/graph/?g=1O8Em) [Secondary, snippet]
- FRED's `realtime_start` and `realtime_end` retrieve data as known at past dates (ALFRED vintages). — [FRED API docs](https://fred.stlouisfed.org/docs/api/fred/realtime_period.html) [Primary]
- Cboe offers free daily CSVs for VIX (1990 onward), VVIX, VIX9D, OVX, GVZ and others, without accuracy guarantees. — [Cboe](https://www.cboe.com/tradable_products/vix/vix_historical_data/) [Primary]
- The bot's `VIX_THRESHOLD` is really SPY 15-day realized vol above 0.20. — `config/settings.py` line 68 [Primary]

### Inferences
- Treat macro data as regime and risk input. Most macro series are revised, so use ALFRED vintages or apply release lags. Market series such as VIX and Treasury yields have fewer revision issues.
- Daily-snapshot credit spreads now, or find a longer free substitute. Backtests that need ICE spread history before the rolling window need another licensed source.
- Chui's `adapters/fred.py` already carries `available_at` and can be reused.
- The new regime input must be tested against the existing realized-vol filter. It should not simply be added on top, because each extra filter adds a chance to overfit a sample containing few regimes.

### Gaps
- I did not research evidence that VIX or term-structure filters improve this kind of strategy.
- The Cboe page opened did not list VIX3M, so term-structure sourcing is unconfirmed. Cboe's Terms & Conditions and FRED's full terms were not read.

## Alternative data

### Takeaway
LLM or text reading of SEC filings is the only alternative dataset that is free and worth a serious test. Social and retail-attention data is at best a "don't chase" warning. Institutional alternative data is too expensive and has its value captured early.

### Cited Findings

**Filing text and LLMs**
- Shorting "changers" and buying "non-changers" earned up to 188 bps per month in alpha (over 22% a year), on 1995-2014 filings. There was no announcement effect, and returns came later with news and earnings. — [Lazy Prices, NBER w25084](https://www.nber.org/papers/w25084) [Primary]
- GPT on anonymized statements gave long-short Sharpe ratios of 3.36 equal-weighted and 1.47 value-weighted, falling to 2.84 and 0.95 with 10 bps costs. Value-weighted five-factor-plus-momentum alpha was 0.37% a month (t=2.43). ANN beat GPT value-weighted (Sharpe 1.79). Sample is 1968-2021, with annual June formation, and the authors argue GPT adds value especially in smaller firms. — [Kim, Muhn & Nikolaev](https://arxiv.org/html/2407.17866v2) [Primary, via tool summary of tables]
- That paper's authors argue anonymization limits look-ahead, but OpenAI's stated cutoff may not match the model used. No independent replication was found, and one tracker [lists it as unverified](https://sotaverified.org/papers/financial-statement-analysis-with-large). [Secondary]

**News**
- ChatGPT headline scores predict next-day returns, with predictability in both small and large stocks and stronger in small stocks and bad news. A strategy earned over 300% (150%) at 5 (10) bps round-trip costs, on a sample from Oct 2021 to Dec 2023. — [Lopez-Lira & Tang](https://arxiv.org/html/2304.07619v5) [Secondary, snippets of primary paper]
- Contemporaneous news-return links are better documented than predictive ones, per a 2026 unreviewed preprint. — [RavenPack preprint](https://agentic-sciences.github.io/assets/papers/ravenpack_sentiment_returns.pdf) [Secondary, weak]
- Vendor-sponsored RavenPack strategies report 8.4% annual excess returns from earnings-date changes. — [RavenPack white paper](https://eaccny.com/news/member-news/ravenpack-trading-around-the-earnings-calendar/) [Vendor claim]
- Tiingo News offers 3 months of history on the personal tier, and commercial clients can request up to 15 years. — [Tiingo](https://www.tiingo.com/about/pricing) [Primary]

**Social and retail flow**
- WallStreetBets recommendations predicted returns and cash-flow news before GameStop. That predictability was "eliminated post-GME" as reports shifted to price pressure and attention. — [Bradley et al., RFS 2024](https://econpapers.repec.org/RePEc:oup:rfinst:v:37:y:2024:i:5:p:1409-1459.) [Secondary, abstract]
- Intense Robinhood buying forecasts negative returns: -4.7% average 20-day abnormal return for top stocks bought each day. — [Barber et al., JF 2022](https://ideas.repec.org/a/bla/jfinan/v77y2022i6p3141-3190.html) [Secondary, abstract]
- Retail flow can be identified in public TAQ-based data, and retail investors looked informed at stock level in 2010-2015. — [Boehmer et al.](https://www.wiwi.hu-berlin.de/en/Professorships/bwl/finance/seminars/papers-fin-acc-res-seminars/16w/boehmer.pdf) [Secondary]
- A live test of that method found it identifies 35% of retail trades, mis-signs 28% of those, and gives uninformative imbalances for 30% of stocks. — [Barber et al., JF 2024 via Alpha Architect](https://alphaarchitect.com/subpenny-price-movements/) [Secondary]
- "The Rise of Reddit": a secondary source says Reddit activity pushes retail buying and discourages short selling. Versions differ in title and authors. — [Comparic summary](https://comparic.pl/media-spolecznosciowe-wspieraja-powstawanie-baniek-spekulacyjnych/); [discussion slides](https://abfer.org/media/abfer-events-2024/annual-conference/slides-investment/200524---8-The-Rise-of-Reddit-Discussion.pdf) [Secondary; abstract not found]
- Reddit's Data API terms, reportedly revised July 20, 2026, require a separate agreement for commercial use, at Reddit's sole discretion. — [third-party summary](https://octolens.com/blog/reddit-api-pricing) [Secondary, Unverified: Reddit's own page could not be fetched; rate limits conflict across sources]

**Search attention**
- Higher Google search volume predicted higher prices over the next 2 weeks and a reversal within the year, in Russell 3000 stocks in 2004-2008. — [Da, Engelberg & Gao 2011](https://econpapers.repec.org/RePEc:bla:jfinan:v:66:y:2011:i:5:p:1461-1499) [Secondary, abstract]
- Google's Trends API is an application-based alpha announced July 24, 2025, with limited access, an 1,800-day limit and no announced pricing. — [PPC Land](https://ppc.land/google-opens-alpha-testing-for-new-trends-api-targeting-developers-and-journalists/) [Secondary]

**Paid institutional data**
- Credit cards: see the Neudata cost evidence in the first section. A marketing blog lists YipitData at $50,000+/yr and Second Measure at $30,000+/yr. — [trendsmcp.ai](https://trendsmcp.ai/blog/best-tools-for-alternative-data-hedge-funds-2026) [Secondary, weak]
- Satellite: Katona et al., Zhu, and Bonelli & Foucault above.

### Inferences
- **Filing-change test is the best free idea.** Start with simple text similarity on EDGAR (no LLM cost), use it as a negative filter on long entries, and run it on a survivorship-free universe. Add an LLM reader only if the simple version shows something. Quarterly signals also suit a bot holding up to 45 days. The 22% headline comes from a long-short portfolio over a broad universe, so expect far less from avoiding a few mega caps.
- The GPT paper's high numbers come from long-short equal weighting. Its value-weighted Sharpe of 0.95 after costs is the more relevant upper bound, and a closed-model look-ahead risk remains. Test with `available_at`-filtered filings and a model whose training cutoff precedes the test window, or the backtest is contaminated by design.
- Headline scoring may be real, but this bot acts on daily bars and news gets into prices fast, so the sample's short window and daily horizon make it a later-stage test.
- Chui's GDELT, TSA and sitemap adapters do not justify adding them to this bot until Chui shows an edge against prices. They are KPI-forecast inputs, not validated return signals.
- Social data can only justify a don't-chase rule, and Robinhood-style herding is concentrated in attention stocks, not necessarily in this universe.

### Gaps
- No academic evidence was found for GDELT predicting stock returns. Ke, Kelly & Xiu's text work was not retrieved.
- No independent replication or post-2014 test of Lazy Prices was found.
- Web traffic and job postings were not evidenced in this research. Treat both as unknown, not as worthless. Google Trends sampling noise was not sourced, and the paper's data is old.

## Shopping list: which datasets, in what order, and which to skip?

### Takeaway
Shortest list: Alpaca SIP bars (free if the test passes), Sharadar full Bundle ($69/month or $499/year), EDGAR, FRED/ALFRED and Cboe (all free), plus a FINRA snapshot. That is under $100/month. Nothing on it is an edge by itself. It makes tests of edge believable.

### Cited Findings
Citations for each row are in the sections above. Prices are as of 2026-11-01.

**A. Must-have infrastructure**

| # | Dataset | Cost | Access | Point-in-time quality | Value evidence | Decay | Plug-in |
|---|---|---|---|---|---|---|---|
| 1 | Alpaca SIP daily bars | $0 if test passes | Existing API, `feed="sip"` | Revised by adjustment; store raw + factors | Real consolidated volume and closes | None; not a signal | `_fetch_range` line 46 |
| 2 | Sharadar Bundle, full | $69/mo or $499/yr; 10y $49/mo or $399/yr | API, bulk CSV | Delisted, `sp500`, as-reported fundamentals with filing date; confirm mechanics and licence | Removes survivorship; no delisting returns per secondary source | None; not a signal | New security master, membership and fundamentals tables |
| 3 | SEC EDGAR | $0 | API, nightly zips, 10 req/s | Best here: acceptance timestamps | True release timing | None | Reuse Chui `adapters/edgar.py`; replaces yfinance for past dates |
| 4 | Tiingo free tier | $0 | API | Vendor adjusted | Reconciliation check | None | Nightly sample cross-check |
| 5 | Cboe VIX, FRED/ALFRED | $0 | CSV, API | ALFRED vintages; ICE spreads only 3 years | Risk input; value untested | N/A | Replaces proxy in `VIX_THRESHOLD`, reuse Chui `adapters/fred.py` |
| Alt | Norgate Platinum | $630/yr or $346.50/6mo | Vendor tool | Delisted, historical constituents | Clearest licence | None | If Sharadar's licence reply is unclear |

**B. Possible-edge tests, ranked by evidence per dollar for this bot**

| # | Dataset | Cost | Point-in-time quality | Evidence | Decay and caveat | Plug-in |
|---|---|---|---|---|---|---|
| 1 | Filing text changes (EDGAR) | $0 + engineering | Excellent | 188 bps/mo long-short, 1995-2014 | No post-2014 test found; broad universe | Negative entry filter in `scorer.py` |
| 2 | Earnings-date exposure test (EDGAR) | $0 | Excellent | Premium strong in large caps | Older sample; tests whether the current filter hurts | `utils/earnings.py` and backtest |
| 3 | Form 4 (Sharadar or EDGAR) | Included | Good | 82 bps/mo, 1986-2007 | Evidence ends 2007; not large-cap specific | Opportunistic classifier as score input |
| 4 | Skew and IV spread (ThetaData 1 month) | About $40 once | Good if timestamps kept | Strong historically | Borrow-fee explanation; long-only mega caps likely weak | Negative filter, research only first |
| 5 | LLM reading of statements or filings | LLM API cost | Depends on model cutoff | Value-weighted Sharpe 0.95 after costs | Unreplicated; look-ahead risk | Only after #1 |
| 6 | Aggregate short interest (FINRA) | $0 | Must self-snapshot | Market-level R-squared 13% | Contested; slow | Regime input, low priority |
| 7 | Forward snapshots: earnings calendar, estimates, IV, ICE spreads | $0 | Excellent going forward | None yet | Needs 1-2+ years before use | Append-only `observations` table |

**C. Skip for now: expected gain near zero**
- WRDS data for the bot: prohibited by its terms, and stale. Use it only for academic work.
- Credit cards, satellite, web-traffic vendor panels: unaffordable or unproven, and the value goes to early institutional buyers.
- Reddit and WallStreetBets feeds: predictive value eliminated after GameStop; commercial terms unclear.
- Index-change trading data: effect under 1% in the latest decade; keep membership for universe use.
- Post-earnings drift and estimates feeds on mega caps: no drift since 2006 per Martineau (contested).
- Databento, Massive Advanced, Alpaca Algo Trader Plus, ORATS: not needed by a daily bar bot until a tested strategy needs intraday or live options data.
- RavenPack and Visible Alpha: no public price, and no evidence that they fit this budget.
- GDELT, TSA and sitemaps in the bot: no return evidence found; keep them in Chui until tested against prices.

### Inferences
- **First experiment, before any new signal:** rerun the current composite on a point-in-time universe, such as S&P 500 members at each date with delisted names and a stated delisting-loss assumption. The 14.0% CAGR and Sharpe 1.13 recorded in project memory come from 63 names chosen today, including CRWD, which joined the S&P 500 only during the test window. If the result does not survive, buying signal data is premature.
- Budget: Sharadar at $499/year, plus $40 once for the options test. Do not add a second recurring subscription until one test survives out of sample.
- Multiple-testing guard: seven tests on 6 to 28 years of data produce false positives. Register each test before running it, and count every variation.

### Gaps
- No vendor quality audit was done. Run a delisted-sample test yourself before relying on any vendor's claim, ideally during a first monthly payment.
- CRWD's index-joining history is from my own knowledge and was not checked.
- Sharadar's post-cancellation data rights were not read in detail.

## What must be added to the project?

### Takeaway
The current data layer cannot support an honest test of edge, and it holds a real error today: CRWD's stored prices jump about 4x and then fall about 4x because of split adjustment. Fix the store first. Add a security master, raw prices with separate adjustment factors, point-in-time membership, an `available_at` observation table copied from Chui, and automated data checks.

### Cited Findings

**Read-only checks on local databases (2026-11-01)**
- `data/market_data.db`: 78 symbols, 117,558 rows, last bar 2026-09-04. `data/market_data_10y.db`: 75 symbols, 111,623 rows, 2020-07-27 to 2026-07-01. [Primary]
- **Split error in the live-path database.** CRWD closes at 35.45 on 2023-06-26 and 144.30 on 2023-06-27 (+307%), then 700.04 on 2026-06-26 and 185.65 on 2026-06-29 (-73%). `market_data_10y.db` shows the same dates as a smooth series (35.45 then 36.08; 175.01 then 185.65). The ratio 700.04/175.01 is exactly 4.00, which points to a 4-for-1 split, inferred from the data and not confirmed externally. [Primary]
- These were the only moves above 30% apart from ORCL's +36% on 2025-09-10, which also appears in the 10y database. [Primary]
- Thin dates in both databases: 2021-04-19 (31 symbols), 2021-10-25 (34), 2022-03-08 (33), against about 75 normally. [Primary]
- No duplicate symbol-dates, no impossible high/low rows and no zero volume in the live DB. [Primary]

**Code**
- `pipeline.py` table: `ohlcv(symbol, timestamp, open, high, low, close, volume)` with primary key (symbol, timestamp), so there is no security ID, feed, vendor, ingest time or raw/adjusted distinction (lines 13-16).
- Line 46 uses `adjustment="all", feed="iex"`. Line 92 re-fetches only the last 7 days. Lines 64-66 say adjustments "drift slightly at the seams", which understates a 4x break.
- Line 73 `force_full` does not actually wipe anything in its code path, despite the docstring saying "wipe and refetch", though `INSERT OR REPLACE` would overwrite overlapping rows.
- Lines 54-56 log download errors and return 0, so a failed symbol silently goes stale.
- `validate_data` (lines 117-133) only counts rows, only for `Config.symbols()` (not SPY or ETFs), and would pass the CRWD error.
- `settings.py`: `LOOKBACK_YEARS` defaults to 3 (line 12), the universe is a hardcoded list (lines 109-128), `SECTOR_MAP` is static with today's labels (lines 37-66), and there is no as-of concept.
- Chui's discipline: each observation stores `observed_at` and `available_at`, and backtests use only rows where `available_at <= as_of_date`. — local `chui/CLAUDE.md` line 18 [Primary]

### Inferences
Order of work, smallest first.

1. **Today:** run `force_full` on CRWD, then check every symbol for a day-over-day jump matching a split ratio. Confirm whether the EC2 database has the same error, and review recent CRWD signals, since any indicator with a window crossing those dates saw a false crash. The exact sequence that created the error was not reconstructed: the 7-day tail refetch should have rewritten 2026-06-24 to 06-26 and did not, so investigate this before trusting a fix.
2. **Raw prices plus factors.** `bars_raw(security_id, session_date, o,h,l,c,v, vendor, feed, ingested_at)` and `corp_actions(security_id, ex_date, type, ratio, cash, available_at)`. Compute adjusted series at read time, so a new split cannot leave stitched history. Keep backtest fills, limit prices and share counts on raw prices.
3. **Security master.** `securities(security_id, permaticker or vendor id, name, first_date, last_date, delist_reason)` and `ticker_history(security_id, ticker, start, end)`. This handles reused tickers and renames. Move `SECTOR_MAP` into dated classification rows.
4. **Point-in-time universe.** `index_membership(security_id, index, start, end, available_at)` and `universe_as_of(date)` replacing the static list in research. Live trading can keep a curated list, but its backtest must then be labelled in-sample selection.
5. **Delisting handling.** Store last price, delisting date and reason. Apply a stated loss assumption for performance delistings because most vendors lack delisting returns; run sensitivity at 0%, -30% and -55%. Close the position in the engine on the delisting date, not by a silent end of data.
6. **Observation store, ported from Chui.** `observations(entity_id, source, series, observed_at, available_at, ingested_at, value, unit, source_ref, revision)`, append-only. Provide one reader, `as_of(ts)`, and make the backtester unable to read anything else. Add a test that plants a future row and fails if it leaks. `ingested_at` separates true history from vendor-backfilled history, and any vendor history must carry a conservative lag.
7. **Timestamps.** A daily bar's `available_at` is after that session's close. Earnings use EDGAR acceptance time, fundamentals use filing acceptance, FINRA uses publication date, macro uses ALFRED realtime, and Form 4 uses acceptance. `get_latest_bars` already excludes today's session, which is correct; carry this rule across all sources.
8. **Data-quality gate in `validate_data`.** Check all of `data_symbols()`, against an exchange calendar. Flag missing sessions, partial-universe days, staleness, jumps not explained by a corporate action, adjusted-history breaks, OHLC validity, and volume outliers. Block new entries on failed symbols. The earnings filter's fail-open behaviour should at least be logged and counted.
9. **Vendor reconciliation.** Nightly: compare Alpaca, Sharadar and Tiingo closes on a sample, with split ratios checked on all symbols. Alert on differences over about 25 bps (a starting value, not sourced), and record which vendor is authoritative per field.
10. **Forward snapshots.** Save raw daily copies of the earnings calendar, FINRA, ICE spreads and any later IV or estimates. This costs almost nothing and is the only way to build true point-in-time history for sources that overwrite themselves.
11. **Licence register and separation.** A small file listing each source, its terms link and date, and allowed use. Keep WRDS extracts out of this repo, and do not commit vendor data, given redistribution bans in Sharadar, Norgate and EODHD terms. `data/market_data.db` currently appears as a tracked modified file in git status; review that before adding paid data, especially if the repo is or becomes public.
12. **Config.** Add `DATA_FEED`, `DATA_VENDOR`, `UNIVERSE_MODE` (`curated` or `pit_sp500`), and a sufficiently long `LOOKBACK_YEARS`. Replace the `VIX_THRESHOLD` proxy only after a comparison test.

### Gaps
- Live impact of the CRWD error is unknown. The local database ends 2026-09-04, and I did not inspect the EC2 database or logged signals.
- Whether Alpaca's `adjustment="all"` handled the GE and RTX spin-off and merger events correctly was not confirmed. The GE rows look plausible, but no second source was compared.
- The cause of the three thin dates (IEX outage, ingest failure or other) was not identified.
- Schema names are proposals and have not been implemented or tested. No project files were changed apart from this notes file.
