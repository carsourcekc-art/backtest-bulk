# Full keyed recovery

Use rebuild_keyed.py for the current recovery release. It processes the untouched original partition, never the preliminary draft. The older recover_partition.py is only an incremental utility and does not replace the full keyed recovery.

Install the pinned project requirements. Restore the actual source evidence using the private manifest and verify each SHA256. Copy evidence_config.example.json to a private config and fill in the actual local paths and SHA256 values. Use the private input pin manifest provided with the recovery checkpoint. Paper or example identifiers are not valid inputs.

Run: python rebuild_keyed.py private/original.parquet --config private/evidence_config.json --pins private/Original_And_Preliminary_Pins.json --out private/output

All sources must be historically qualified before this stage. This writer validates explicit physical ticker/date keys and historical CIK, strict availability date, previous period, exact source releases, original nonnull preservation, and actual written source-key alignment. It will fail on original data/hash mismatch, bad evidence, or accidental duplicate output. The portable script reproduced the exact SHA and complete receipt of a real monthly reference result. Recompute hashes if source evidence is legitimately changed and independently requalified. This version also contains exact historical source pins; for later releases adapt and revalidate the source mapping and pins.

Do not commit private pins, evidence, database files, credentials, or logs. The code-only branch is public; actual evidence and output are in private Drive. Use one serialized physical writer with parallel private transfers as appropriate. Upload only after independent validation, check the expected destination ID and prior hash, confirm the uploaded SHA, save each receipt, and retain original files unchanged.

Use audit_coverage.py on each original and output and keep separate original_coverage and coverage directories. The release audit expects the private pins, receipts stored as Corrected_Progress_N.json, and both independent audit folders adjacent to audit_release.py. Run with --partial only to summarize incomplete work. Without that flag it rejects anything short of the pinned complete 78-part release. Output files and reports remain private.

No model or paid API is used during deterministic bulk processing. This branch does not change existing GitHub schedules, authentication, or daily screener configurations.