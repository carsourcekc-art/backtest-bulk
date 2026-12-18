# Blind CSV exports for Instant

The script reads trusted daily Parquet and standardized news archives. The
decision file has no future prices, no forward returns, and no grading.
Keep datasets and output files private. This repository contains code only.

## Run

Python 3.10+ with DuckDB 1.4+:

```sh
python -m pip install 'duckdb>=1.4,<3'
python -m unittest -q test_instant_export
python sample_dates.py --parts '/private/months/*.parquet' --seed 63847 --out /private/dates.txt
python prepare_news.py /private/feed_manifest.json /private/events
python instant_export.py --parts '/private/months/*.parquet' \
  --news '/private/events/*.parquet' --dates /private/dates.txt \
  --out /private/exports --workers 10 --full-news-out /private/full_news
```

Download the exact Parquet files identified by your current private master
index. Choose supported market-session dates in `dates.txt`, one ISO date per
line. The exporter checks that every requested date has a unique stock list.
Use the same original market cap definitions and confirm column meanings
before adapting to any other database. `python prepare_news.py --help`
describes the private input schema; the standardizer keeps only dated headline
metadata and uses the source first eligible day where available.

Micro is $50M to below $300M, small is $300M to below $2B, and mid is $2B
through $10B. Strict cap is preferred. The fallback is restricted to an
explicitly dated estimate marked as not using later data. Historical close
and technicals describe the selected day at the close. Dated fundamentals use
only earlier public filings or releases. Unknown financial values are blank.
The supplied headline archives are not comprehensive. The news window ends
before the signal date and starts 90 calendar days earlier. Repeated titles
and URLs for a stock are removed. The two headline counts indicate if the
size budget trimmed a stock's list. The default cap is 4.4 MB. When
trimming, headlines with major catalyst terms come first. The optional full
news export retains every deduplicated eligible headline from the input feeds.

For an Instant chat, attach the CSV for one date and specify the `cap_group`
to scan. Do not attach later dates in that same ranking request. Large files
can still be hard for a model to scan in full; filter to one cap group for
higher reliability. Review `validation.json` for counts and any failures.
