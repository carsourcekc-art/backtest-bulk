# Lite source review and original coverage

This code accepts a private physical parquet index with partition, row count, field count and SHA-256 pins. It does not fetch or publish data. Stage one partition at a time from an approved private store and invoke:

```bash
python profile_original.py --index "$PRIVATE_INDEX" --data "$PRIVATE_PARQUET" --partition "$PARTITION" --out "$PRIVATE_RECEIPTS/$PARTITION.json"
```

Receipts are written atomically. Existing matching receipts can be resumed. Raw counts are physical non-null value counts. Populated counts exclude blank or whitespace-only strings, empty list containers and non-finite floats. Numeric zero remains populated. A nonempty list is populated at its container level; this is not an event reconciliation count. No files are silently dropped because their coverage is low.

Then build the individually reviewed source-field audit. A complete audit explicitly requires all pinned physical partitions and verifies that their union is the expected field inventory:

```bash
python review_fields.py --mapping "$PRIVATE_ORIGINAL_MAPPING" --old-coverage "$PRIVATE_PRIOR_SUMMARY" --index "$PRIVATE_INDEX" --profiles "$PRIVATE_RECEIPTS" --out "$PRIVATE_REPORTS" --require-full --release-lineage "$VALIDATED_LINEAGE"
```

The optional release lineage requires `original_field,lite_fields` and should come from the validated output transforms, not from prospective or test joins. For each source field the report records its previous target, conditional target, definitions, evidence requirements, disposition, and physical coverage. For source fields with a partial profile this code intentionally does not print an overall master coverage rate. A conditional candidate is not a claim of successful recovery. The separate year table shows calendar years and original database years, with denominators published in each row.

```bash
python -m unittest test_profile_original
```

The public repo should contain only these code and documentation files. Keep index, source partitions, receipts, mappings, and reports private.
