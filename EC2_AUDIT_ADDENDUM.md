**EC2 evidence update — September 12, 2026**

**September 13 broker update:** `ALPACA_RECONCILIATION.md` supersedes the unresolved fill/account portions below. Separate filled order IDs confirm repeated purchases, the cash ledger reconciles exactly to $19,356.43, exported equity is $102,361.12 (+2.36%), and the pyramid additions have no corresponding stop legs. The historical process responsible for the second batches remains unidentified.

**Deployed-code follow-up:** The subsequently supplied `tradingbot-code-audit.tar.gz` was extracted under `audit_results/ec2_code`. All 20 supplied Python/requirements files match the local source text; two files differ only in line endings. This confirms that the reviewed lock, drawdown initialization, pyramid, and broker-order logic exists in the current deployed files. It does not establish which version ran on every earlier date, what code is already loaded in process memory, or the effective environment overrides (`.env` was intentionally excluded).

EC2 state marks both SLB and COP `pyramided: true` and contains neither `__portfolio_peak__` nor `__sector_rebalance__`. Its dates/stops differ from the laptop's reconstructed state: SLB and COP are dated August 17, TMO August 20, and TGT August 20. This resolves the earlier uncertainty about local versus server metadata, but the state contains no order IDs or protective share quantities. It cannot prove which bracket legs remain active at Alpaca.

The user reports all trades are automated on EC2. The process listing shows one current bot PID, matching systemd, with no ubuntu-user crontab. These observations do not establish the cause of historical doubled holdings. The local installed SDK retries certain HTTP errors, including 504, while the broker wrapper omits a deterministic client order ID; this is a possible duplicate-submission mechanism, not a confirmed cause. The supplied journal's observed retry messages concern market-data requests, not proof of retried order submissions.

`export_alpaca_audit.py` is prepared for read-only execution on EC2. It uses GET requests to the fixed paper endpoint to export account equity/cash, positions, nested open/all orders, paginated activities from launch, and daily portfolio history. Credentials are loaded in place and excluded from the export. Syntax and an offline pagination check passed; no API call was made during preparation. Order pagination follows the documented ID cursor, and activity pagination follows the last activity ID. [Alpaca orders](https://docs.alpaca.markets/us/reference/getallorders-1), [Alpaca activities](https://docs.alpaca.markets/us/reference/getaccountactivities-2).

This updates the account and operational findings in STRATEGY_AUDIT.md. The uploaded archive was inspected, then extracted under `audit_results/ec2` without overwriting the local bot logs. No server changes or broker orders were made.

**Updated performance:** The latest timestamped account observation is September 11, 2026 at 19:30:59 UTC (3:30:59 p.m. Eastern): equity **$102,402.48**, cash **$19,356.89**. Against the original $100,000, this is **+2.40%**, assuming no external cash flows or paper-account resets. Reaching $114,000 by February 25, 2027 requires another **11.33%** from that observation, over 167 calendar days. Annualizing the observed balance growth gives approximately 4.47%, a description rather than a forecast. This supersedes the previous September 7 snapshot of +3.94%; it is not a verified September 11 closing balance.

The system journal covers August 13–September 12, not the full period requested in the export command. The application log starts in February but contains older Windows filesystem paths, consistent with copied history. It cannot establish continuous EC2 operation since February. There are equity observations on 22 distinct dates in the journal, including a holiday. Recent scheduled full runs and exit checks appear at approximately the intended Eastern times. Eight systemd starts are recorded; no `Main process exited` or `Failed with result` entries were found in the supplied journal. Starts/stops alone do not prove crashes. The September 12 startup on a Saturday need not produce a trading run.

**1. Actual concentration greatly exceeds the intended initial position caps.**

The final printed holdings show:

| Symbol | Shares | Approximate market value | Approximate share of last logged equity |
|---|---:|---:|---:|
| COP | 222 | $30,411 | 29.70% |
| SLB | 582 | $32,673 | 31.91% |
| TGT | 65 | $10,137 | 9.90% |
| TMO | 16 | $9,826 | 9.60% |

COP and SLB together represent approximately **61.60%** of the last logged equity. Values are reconstructed from rounded average-entry prices and printed unrealized P&L; the holdings and account observations are not guaranteed to be simultaneous. Their approximate sum plus logged cash is consistent with account equity, but obtain broker positions for precise weights.

A hypothetical simultaneous 10% fall in these two positions would subtract about 6.16% of portfolio equity before other positions or any exits. This is a concentration illustration, not a forecast or a model of stop execution. The original two-positions-per-sector rule does not constrain sector dollar weight. The real account therefore cannot be evaluated as though it continuously enforces a 10% position cap.

Evidence: `audit_results/ec2/tradingbot-service.log:25473` and following lines.

**2. Unexplained position growth needs broker-level reconciliation.**

On August 17 the journal records an order for 82 COP shares and one for 194 SLB shares. Later that day it reports 164 COP and 388 SLB—exactly twice those order quantities. The supplied journal does not contain the corresponding additional buys. This is consistent with an additional execution source, retries outside logged order submission, incomplete logs, or other account activity; it does not prove which explanation is correct. The user has been asked whether the laptop, another bot, or manual trading also used the same account.

Independently, pyramiding is confirmed: September 1 at 16:00:19 UTC records +194 SLB at $58.32, and September 2 at 19:30:15 UTC records +58 COP at $137.31. Later holdings match 582 SLB and 222 COP. Thus the earlier finding that pyramiding is absent from the backtest is now a demonstrated execution mismatch, not merely dormant code. The COP addition was reduced by available cash relative to the nominal 50% share addition.

Evidence: service journal lines 2482, 2488, 2887, 2891, 16424–16426, 17855–17857; application log lines 21457–21459 and 22446–22448.

**3. Negative cash is observed, despite the cash-reserve guard.**

The journal reports negative cash on nine dates: August 17, 18, 19, 26, 27, 28, 31, September 1, and September 11. The minimum observed is **-$26,670.93** on August 18. It also reports **-$13,026.97** on multiple later dates and **-$562.66** on September 11.

This demonstrates that the account did not consistently obey a cash-only policy. It does not identify whether a second trading process, pending orders, manual activity, settlement/account adjustments, or a code defect caused every occurrence. Seven journal warnings halt entries because cash is below the floor; 67 candidate-level warnings skip trades that would breach the reserve. These are log-event counts, not distinct opportunities or proven opportunity costs. Do not remove the reserve to address those warnings: first reconcile why the account is overspending or concentrating capital.

**4. Exit-order failures actually occurred.**

On August 14, AMZN's attempted sell of 37 shares failed with `available: 0`. An AVGO sell of 25 shares later failed with the same condition. The executor retained state and retried in later checks. Pending bracket cancellation or an already-executed exit could explain this, but broker order events are required to distinguish them. A submitted cancellation followed immediately by a sell is not a reliable execution protocol.

Do not infer that these failures caused a specific trading loss. Implement cancel acknowledgement, refreshed available quantity, pending-exit tracking, and terminal fill reconciliation. The account's negative cash and unexplained quantity changes make account-wide order idempotency and one execution owner especially important.

**5. The sector sleeve has no logged executions in the supplied journal.**

Sector rankings are printed, but no `Sector rotation:` executor messages or `SECTOR ORDER` records occur. The main code's daily-lock defect provides a concrete explanation consistent with this evidence. Printing a sector leaderboard is not evidence of a rebalance. Historical ETF holdings can come from prior code or other account activity, so their existence does not disprove the lock defect.

**6. Journal timestamps must be interpreted carefully.**

Buffered `print()` output is visibly received hours after adjacent timestamped application log messages. For example, an order submitted around 13:30 UTC can appear as an `ORDER PLACED` summary at 16:00 UTC. This does not prove a 2.5-hour fill delay. Similarly, the final holdings block received at 22:08 UTC cannot be assumed to have been sampled at 22:08. Prefer timestamps embedded by the application logger and broker event timestamps. Configure unbuffered Python output (`-u` or `PYTHONUNBUFFERED=1`) when the service configuration is reviewed.

**Recommended next actions**

1. Establish whether more than one process or manual trader is modifying this account. Retain one intended execution owner and coordinate account-wide pending orders; local lock files cannot coordinate a laptop and EC2.
2. Obtain read-only Alpaca orders, fills, activities/cash flows, portfolio history, and current positions/open protective orders. Match August 17 share doubling and each negative-cash transition before assigning blame or changing allocations.
3. Obtain the actual deployed strategy code, non-secret effective settings, state file, and systemd unit. The logs alone cannot prove that the current EC2 code equals the local checkout. Avoid sharing `.env`, PEM files, or credential-bearing service environment values.
4. Prioritize shared order/risk controls, protection for pyramid quantity, dollar-based sector caps, peak initialization, and the daily sector lock. Keep exits operational during any implementation work. The archive review itself did not stop, restart, or change the bot.
5. Reconcile the corrected implementation against the backtest and then reevaluate the anniversary target. The observations do not support increasing exposure simply to catch up to 14%.

Reproduce extracted metrics with `python audit_ec2.py`. Outputs: `audit_results/ec2/summary.json` and `selected_evidence.txt`. These are based on supplied logs, not a live broker connection.
