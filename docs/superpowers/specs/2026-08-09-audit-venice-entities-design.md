# Audit Venice Entities in Production Design

## Goal

Add a repeatable, read-only production audit workflow to the repo-local `venice-ops` skill. It identifies latest completed pushes longer than 10 minutes, stores configured below 10 partitions, and enabled compression saving less than 20%, then returns Markdown evidence and approval-gated remediation commands.

## Data Sources

- Controller `/list_stores` and `/store`: store name, configured partition count, current version, configured compression strategy.
- `venice_system_store_push_job_details_store`, keyed by `(storeName, currentVersion)`: duration, records, byte counters, status timeline, and compression strategy used by that push.

Only non-system stores are included. Compression is evaluated only when the push's strategy matches the current store strategy and valid byte counters exist.

## Output And Safety

The report contains summary counts, three focused tables, suggestions, exact unexecuted commands, and an explicit `No changes were made` approval gate. A later mutation requires selected stores/settings, immediate state re-read, explicit data-prod context, and post-change verification.
