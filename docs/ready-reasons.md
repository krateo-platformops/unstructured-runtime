---
type: Reference
title: unstructured-runtime — ready-reasons.json field provenance
description: Which fields of docs/ready-reasons.json a local test checks and which are hand-asserted.
resource: github.com/krateo-platformops/unstructured-runtime
tags: [conditions, reasons, registry]
timestamp: 2026-12-05T00:00:00Z
---

# ready-reasons.json: which fields a local test checks

`ready-reasons.json` is a bare array (the registry's row format), so the field provenance lives here.

- Derived and test-checked: `type`, `status`, `reason`, `writer` (`reasons_table_test.go` calls every constructor and compares the returned Type, Status and Reason with the row; the writer is fixed).
- Hand-asserted and checked only cross-repo: `clearsBy`, `why`, `meaning`, `since` (by plumbing's registry).

The local test checks only the SHAPE of `clearsBy` (presence rule, enum), not that the class is right.
