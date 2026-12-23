# CSV104 parity

Direct conversion of authoritative 104-column screening Parquet to CSV. No field selection, research, price changes or source overwrite.

Run workflow `CSV 104 field parity` after provisioning the two repository secrets:

* `BACKTEST_DRIVE_CREDENTIALS`: authorized-user OAuth credential JSON with refresh token OR an authorized service-account JSON. Must have read access to the source folders and write access to private staging. Never store this in the repo.
* `BACKTEST_PARITY_CONFIG`: private JSON with keys `sources` (mapping all,A,B,C,D to the corresponding Parquet folder IDs), `output_parent` (private destination parent folder ID), optional `output_name` (default CSV104 Verified Parity). No private IDs in repo or logs.

The automatic preflight checks the inventory, downloads and converts the smallest source, verifies typed round-trip and proves a private Drive upload. Then 24 shards run with up to 12 simultaneous GitHub hosted runners; each handles a disjoint set of partitions, keeps checkpoints as private Drive file properties, and automatically skips previously verified output. Failed shards can be rerun. Final verification compares all 1,095 files to current source checksums, field order, row counts and ABCD partition count reconciliation and uploads a private report. Old CSVs and authoritative Parquet files remain unchanged. Never point prompts at the staging release until final verification succeeds.

Standalone local conversion (without network): `python csv_parity/parquet_csv_parity.py local --input INPUT.parquet --output OUTPUT.csv`. Requires PyArrow. A source with unsupported CSV types, incompatible schema or any round-trip mismatch fails rather than silently losing data.
