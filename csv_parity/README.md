# CSV104 parity

Direct conversion of authoritative 104-column V33 screening Parquet to CSV. No field selection, research, price changes or original file overwrite.

The workflow **reuses the original repository secret `BACKTEST_DRIVE_CONFIG`** (the existing rclone remote named `backtest:`). It discovers the current V33 release and all five source folders automatically. No extra folder configuration is needed with that existing credential. The earlier two-secret authorized-user/service-account JSON route remains an optional fallback only.

On GitHub, launch `CSV 104 field parity` after the original authorized Drive credential is available. The preflight reads all source inventories and performs one genuine 104-column conversion and verified private upload. Forty resumable shards execute with up to twenty standard hosted runners in parallel. Each source is checked against its original fingerprint, converted directly, and round-tripped into all original types; uploads and private receipts are checked by remote MD5. Existing verified files are reused. An immutable private manifest and final report reconcile all 1,095 files, column names/order, row counts, current source fingerprints, and ABCD partition counts.

The separate Drive staging folder is `CSV104 Verified Parity`; source files and established active release pointers remain unchanged. Never point screening prompts at staging until final verification succeeds.

Standalone local conversion: `python csv_parity/parquet_csv_parity.py local --input INPUT.parquet --output OUTPUT.csv`. Requires PyArrow. Unsupported CSV types or any mismatch fail instead of silently dropping or altering fields.

Do not commit credentials, private Drive IDs, source data, reports or private manifests. A missing original secret is an authorization blocker, not a coding error; never expose or export ChatGPT connector tokens.
