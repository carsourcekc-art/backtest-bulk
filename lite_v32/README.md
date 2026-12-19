# Point in time Lite backtest builder

This folder contains code only. Never store historical data, private links,
credentials, or generated artifacts in a public repository. Install Python 3.11+,
DuckDB 1.4+ and PyArrow. Use a private machine / private authorized data mount
for actual runs; a public CI runner is only for synthetic tests.

1. Obtain the validated physical index and its pinned monthly master Parquets.
   Run `project.py SOURCE OUT INDEX PARTITION` for each verified source with
   bounded concurrency. The source checksum and unique row keys are checked.
2. Prepare dated, deduplicated event files by calendar month, including
   `ticker`, `trade_date`, `events`, `major_count`, `ordinary_count`,
   and `dropped_count`. Publication must precede first eligible session. Store
   corporate events only on that first eligible date, not as repeated lookbacks.
3. Test `build_month.py --sample` before a bulk run. Use `queue_months.py`
   for verified inputs and automatic retries. Manage private transfers outside
   the public repository. Keep the per-month JSON as checkpoint evidence.
4. Run `audit.py` on all receipts. Do not publish a complete status unless
   every original stock date is accounted for, including unresolved market cap.
5. Fine-grained pricing history is separated from signal inputs. Never mix
   ex-post split adjusted nominal prices into historical screening thresholds.

Original population comparators in the field audit are intentionally distinct
from accepted point-in-time coverage. Missing is not zero; a blank news cell is
not proof of no news. A cap ratio estimate uses a prior verified anchor from
the same ISIN for at most 14 days and is explicitly labeled. Report coverage
limitations from the supplied dataset rather than claiming universe completeness.
