# Pinned historical master recovery

**Integrity prerequisite:** An input partition must pass an exact historical ticker/date/CIK comparison against the independently validated historical identity overlay. Preliminary drafts with misordered derived identities must not be used for research. The recovery program now refuses such inputs.

This reusable Python program performs one validated monthly Parquet patch. It reads private input files and evidence from a caller-supplied local directory and emits a separate output and JSON receipt. It never uploads data, changes authentication, modifies the source, guesses missing values, or invokes an AI model.

The supplied evidence is prepared from independently verified dated SEC records and source receipts. All inputs must be transferred privately through your authorized Drive workflow or equivalent. Do not commit evidence, private IDs, data, or credentials to a public repository.

Install dependencies: python -m pip install -r requirements.txt

Prepare the evidence directory with:
* Recovery_Historical_Identity_Overlay.parquet
* Recovery_Historical_Identity_Receipt.json
* SEC_Direct_Official_Financial_Timeline.parquet
* SEC_Direct_Official_Timeline_Receipt.json
* SEC_Insider_Recovered_Daily_Increment.parquet
* SEC_Insider_Recovered_Accession_Assignments.parquet
* SEC_Insider_Recovered_Receipt.json
* Insider_Physical_Partition_Manifest.json
* SEC_BDC_Dated_Daily_Fields.parquet
* SEC_BDC_Qualification_Receipt.json
* BDC_Physical_Partition_Manifest.json

Run:
python recover_partition.py private/input.parquet --expected-sha <exact SHA256> --evidence-dir private/evidence --output-dir private/output

The partition must already contain the existing recovery schema and vendor corrections and have the pinned filename used by its evidence manifest. Use the correct original date and identity metadata. Do not add future data. The program fills only existing canonical financial blanks if equivalent fields are blank, preserves every original non-null value and all unaffected fields, preserves precise source values (does not round unrepresentable decimals), and appends validated incremental insider and BDC fields. Each output is re-read and validated before its receipt is written. Validate the exact output SHA after uploading to a private destination; save all receipts. Do not publish any input/output on a public runner or artifact.

Field coverage: python audit_coverage.py --out private/coverage private/output/*.parquet

Non-null counts include legitimate zeros; they are not a semantic accuracy test. Source-specific columns are allowed to vary by partition. Read full master using union-by-name and preserve the original release.
