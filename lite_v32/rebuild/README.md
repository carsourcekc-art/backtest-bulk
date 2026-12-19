# Lite backtest rebuild
The public repository holds code and synthetic checks only. The production runner requires a private working volume, verified master projections and previous monthly CSV pins, and private transport to the destination. Do not pass a private folder ID, credential, ticker-level logs or a real manifest to the public Actions workflow. The GitHub Standard runner tests these scripts with locally generated fictitious inputs; production never uploads artifacts to Actions.

## Production entry point
Specify a new private output directory for each release. Provide a prior release CSV pin index with `file,rows,sha256`, one row for each market cap group and month. Either supply the pinned previous CSVs locally or give the validated reference projection folder and exact cap overlays so the locked baseline can be reproduced. The prior files are checked byte for byte before use. Estimated categories are included untouched, and unresolved rows have their own CSV and Parquet.

The configuration has `types` (new name to SQL type) and `overlays` (objects with `path`, `columns`, optional `replace` for an explicitly approved existing field). Overlay inputs are keyed uniquely by `ticker,trade_date`, named `YYYY_MM.parquet`. Ordinary fills are coalesced only into blanks. Missing dates, cap changes, decreased prior coverage, extra rows, duplicate rows, format differences, invalid event JSON and future news stop the month before it receives a completion receipt.

```sh
python lite_v32/rebuild/run_queue.py --workers 5 --config /private/release.json \
  --pins /private/prior_file_index.csv --baseline /private/baseline-spool \
  --reference /private/previous-lite-reference --caps /private/locked-caps \
  --out /private/new-release --delivery-ledger /private/delivery-receipts
```

Start the worker independently with your process supervisor and restart the same command after interruption. Jobs immediately take available worker slots, reduce concurrency on errors, use bounded retry delays, and resume from verified month receipts. Keep the output on a private volume and watch disk backpressure. The delivery worker reads each atomic month receipt, verifies uploaded size and SHA-256, and only then may clear local spool bytes. Never reassign a published receipt to changed configuration or source inputs; start a new release output directory.

Audit and publish only after verifying all calendar months:
```sh
python lite_v32/rebuild/coverage.py --pins /private/prior_file_index.csv \
  --receipts /private/new-release --delivery /private/delivery-receipts --out /private/audits
python lite_v32/rebuild/extract.py /private/monthly/2023_09_Nano_Mid.parquet \
  --date 2023-09-18 --cap Mid --out /private/instant.csv
```

The extractor also accepts a date range and repeated sector and cap filters. Screening always excludes separate grading data. No assumption is made that a blank event field proves that no event happened.

A machine with an already authorized, owner-only Drive rclone setup can run
`private_rclone_spool.py` concurrently for unattended transport. Set
`REBUILD_CSV_REMOTE` and `REBUILD_PARQUET_REMOTE` privately. The adapter does
not authenticate, grant access, or publish release files. In a connected Dot
run, the private Drive connector can independently fill the same receipt
ledger instead. The build itself never calls a model or a paid data API.

To supervise the entire build on a private runner, `stages.py --plan PLAN
--state PRIVATE_STATE --workers 5` runs local stage commands with durable
receipts, parallel queues and bounded retries. The private plan is a JSON
list of objects with `name`, `argv`, optional `depends`, `cwd`,
`requires_after`, `timeout_seconds` and `tries`. Keep release manifests,
Drive identifiers, input files, credentials and all logs out of Git.
The private transfer stage can be started alongside the month queue; neither
should be configured to depend on the other's completion.

For a transport that limits one file to 100 MiB, set `gzip_at_bytes` to
`104857601` in the private release configuration. Oversize CSVs are stored
as `.csv.gz`, with the logical uncompressed name, size and SHA-256 in the
index. They decompress byte for byte to the validated plain CSV. Parquet
files and CSV screening values are unchanged. Set `extract.py --max-mib 4.4`
to split an Instant export safely on stock-date boundaries.
