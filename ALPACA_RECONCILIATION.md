**Broker reconciliation — September 13, 2026**

The downloaded paper-account export completed without reported errors. It contains 93 top-level order records (with bracket children), 361 activities including 282 fill events across 112 filled order IDs, four current positions, and daily portfolio history. The difference between order counts and filled order IDs reflects nested exit legs and partial fills, not necessarily missing orders.

**The account ledger reconciles exactly.** Starting with $100,000, subtracting every buy fill, adding every sell fill, and including $5.24 of recorded fees produces **$19,356.43 cash**, exactly matching the account export. Net fill quantities also match all four current holdings. Activities contain FILL and FEE records only; no subsequent deposit/withdrawal activity is present in the exported launch-to-date window. Cash plus $83,004.69 position value equals **$102,361.12 equity**, or **+2.36112%**. The remaining gain required to reach $114,000 is **11.37041%**. The first fill is March 2, but the original first-run anniversary remains February 25, 2027.

**Repeated purchases are confirmed by separate broker order IDs and actual fills.** These are not duplicated log lines or cumulative quantities mistakenly counted as separate fills.

| Date | Symbol | Quantity in each of two orders | Separation |
|---|---|---:|---:|
| June 9 | JNJ | 44 | 0.04 seconds |
| June 18 | JPM | 31 | 0.38 seconds |
| July 24 | GOOGL | 32 | 18.74 seconds |
| August 17 | SLB | 194 | 19.98 seconds |
| August 17 | COP | 82 | 20.03 seconds |
| August 17 | C | 75 | 20.07 seconds |
| August 17 | EQIX | 9 | 20.18 seconds |
| August 26 | FCX | 131 | 23.28 seconds |
| August 26 | BLK | 8 | 20.33 seconds |

This table flags equal-symbol/equal-quantity buy pairs within 120 seconds; all listed orders filled. They are suspicious repetitions under the intended no-duplicate-entry policy, not a claim that every same-day repeat purchase is inherently invalid. August 17 is particularly clear: a complete four-stock basket was submitted twice. The first basket's IDs match the EC2 journal; the second basket's IDs do not occur there. Both baskets were created before their first fills, so checking held positions alone would not prevent the second submission. Pending buys must count as reserved exposure and cash.

The second basket uses different stop prices despite equal quantities and targets. For example, COP stops are $120.13 and $121.50; SLB stops are $50.57 and $50.87. That weighs against a simple identical-HTTP-payload replay as the sole explanation. It suggests another signal/execution pass or configuration difference, but the export has no originating process or host identity. `source=access_key` establishes API-originated orders, not which program submitted them.

The older application logs provide additional evidence: June 9 contains two interleaved JNJ candidate/submission sequences with both broker IDs, and June 18 contains both JPM submissions from differing executor source line numbers. This is consistent with overlapping historical code executions/versions. The user's current single-process check and confirmation that trading is automated remain valid; neither rules out historical overlapping executions. The precise initiating process remains unproven, and no manual trading is assumed.

**Current position protection is incomplete for the additions.**

| Symbol | Held shares | Shares represented by nonterminal stop legs | Additional shares without matching stop legs | Equity weight |
|---|---:|---:|---:|---:|
| COP | 222 | 164 | **58** | 29.79% |
| SLB | 582 | 388 | **194** | 31.87% |
| TGT | 65 | 65 | 0 | 9.90% |
| TMO | 16 | 16 | 0 | 9.53% |

The uncovered quantities match the September 2 COP and September 1 SLB pyramid fills exactly. Both pyramid orders are simple market buys with no legs. The existing brackets have not been expanded to include them. Their position value at the exported prices is approximately $18,842, about 18.4% of equity. The bot's sampled software exits still apply; these shares are not backed by corresponding broker stop legs in this snapshot.

Important distinction: the open-orders array exposes six limit orders, while the full nested parent orders also contain the six stop legs, each with status `held`. It would be incorrect to conclude that the account has no stops merely by looking at the open-orders array. This report counts the recorded nonterminal conditional stop quantities but does not claim the `held` status guarantees successful activation or execution. Brackets contain conditional legs, and stops do not guarantee an execution price. [Alpaca order documentation](https://docs.alpaca.markets/us/docs/orders-at-alpaca).

**Risk has exceeded the advertised behavior.** COP and SLB are **61.66269%** of equity together. The reconstructed cash ledger reaches **-$51,534.74** in July—worse than the later EC2-only observed minimum. That is a transaction-accounting result, not evidence of a newly observed server incident or a forecast. Fee records carry dates rather than precise transaction timestamps, so cents-level intraday ordering is approximate.

The exported daily equity history reports a maximum peak-to-trough decline of **12.2853%**, from a prior $105,550.24 peak to $92,583.11 at `2026-07-09T00:00:00Z` (July 8 in Eastern time). Daily values can miss larger intraday drawdowns and can reflect broker valuation issues; the price marks behind that trough have not been independently verified. Nonetheless, the broker's reported history itself exceeds 10%, while the deployed state has no saved portfolio peak. The 10% setting is an entry halt, not a guaranteed loss cap.

**Where the $2,361.12 gain comes from.** Current unrealized P&L is approximately **$2,186.11**. Closed trading P&L is approximately **$180.25 before the $5.24 of recorded fees**, leaving about **$175.01 net realized contribution**. These totals are derived from full-account cash/fill reconciliation, not from the bot's incomplete closed-trade log. The account's gains are predominantly still in open positions.

Largest symbol contributions, including any remaining marked position and before account-level fees: GOOGL +$2,068.23; COP +$1,946.11; GS +$1,939.12; JPM +$1,928.19. Largest negatives: HON -$1,547.59; XLK -$1,439.70; EQIX -$984.35; BLK -$704.72. These are descriptive contributions; they do not identify which strategy should be retained or quantify the counterfactual cost of duplicate trades. Duplicate exposure can increase gains as well as losses.

**Implementation priorities now supported by broker evidence**

1. Use deterministic client order IDs for a trading intent and resolve existing orders before any retry; coordinate the account across all potential execution paths.
2. Acquire an atomic execution lock before generating/submitting the batch, not only write a completion file afterward. A host-local lock alone cannot coordinate two machines.
3. Count pending orders and confirmed fills in position/sector exposure and cash reservations. Do not rely on held positions to detect an entry whose fill is still pending.
4. Disable pyramiding until additions pass the normal risk checks and receive reconciled protective quantity. Updating live protective orders requires fresh broker state and a deliberate execution change; none was made in this audit.
5. Repair peak initialization and sector execution, then rerun the faithful backtest and a frozen forward paper test. The existing return record cannot validate the intended strategy while duplicate submissions and different sizing remain part of the actual implementation.

No broker orders, server settings, or production strategy files were changed. The completed evidence is sufficient to prioritize fixes; another process listing alone will not explain historical request origins. If precise origin attribution is needed, retain request IDs, client IDs, process/host identity, strategy version and configuration hash in future order logs, and use the existing broker IDs when investigating historical requests with Alpaca.

Reproduce with `python reconcile_alpaca_audit.py`. Detailed quantities, IDs, symbol contributions and decimal cash checks are saved in `audit_results/alpaca/reconciliation.json`; the reconstructed cash timeline is in `cash_ledger.json`.
