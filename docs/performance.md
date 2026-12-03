# Pipeline performance and safe benchmarking

Treat the accepted full rebuild as the correctness reference. Performance work must preserve
the complete output shape, identities, correction and absence history, unknown values,
audit populations and denominators, evidence lineage and tenant isolation.

## The SQL changes

Audit coverage first combines repeated assessments into compact states for each record and
field, then aggregates the scope counts. The states preserve true, false and unknown
eligibility and evaluation. Records appearing in several drill-down segments use a separate
path that deduplicates them across segments for the whole-dataset count. Adding segment
counts together would give the wrong denominator.

Player event counts aggregate matching evidence before joining it to participation rows.
They calculate the contributor union once per participation unit and reuse it across its
counting rules. Repeated participation rows retain their multiplicity; each output row still
has its complete evidence lineage. This does not reduce the persisted lineage contract.

Football-Data odds calculate common parsing expressions once per match or odds cell. Narrow
planner boundaries prevent repeated evaluation of those expressions without materializing
the whole expanded data set. Missing headers, blank cells, explicit nulls, invalid values and
zero retain their distinct meanings. Early parsing must remain safe even for matches that
have no odds cells.

Synthetic smoke cases exercise these distinctions, including duplicate evidence, unknown
flags, segment-spanning records, numeric formatting and phase-specific handicap lines.
The audit cases compare persisted SQL results with independently calculated expectations.

## Measure one change at a time

Use a private isolated PostgreSQL instance and a frozen copy of the input Bronze tables.
Use a separate network and new labelled volume, without provider keys or cache mounts.
Record the image digest, source hashes, PostgreSQL version, input fingerprints and effective
settings. Never use provider acquisition to populate a benchmark repeatedly.

Keep the source-group order, dbt thread count and instrumentation consistent. Run the
original and candidate builds serially, with no overlapping builds, synthetic probes or
large validation queries. Repeat comparisons and describe cache state and maintenance
activity. Validate outputs outside the timed interval. A single model's timing does not
predict the combined pipeline improvement because dbt executes independent nodes together.

For each complete build, retain:

- Total wall time, group and node timings, and the complete expected set of models and tests.
- Per-run differences in database temporary bytes/files, WAL and checkpoint counters.
- CPU counter differences, sampled anonymous memory, file cache, shared memory, swap and
  memory events. A container's total memory charge includes file cache; it is not a direct
  measure of private application memory. A lifetime peak is not a per-run peak.
- Complete table counts and semantic fingerprints with an explicit list of excluded
  execution-provenance columns; exact row and schema comparisons for changed models.
- Independent audit membership, denominator, distinct-union and evidence-parent checks.

Use actual query plans with buffers and WAL for individual factors. Parent plan counters
include child work; do not sum them again. PostgreSQL plan timing and JIT timing are reported
in milliseconds. Counts and hash sums are diagnostics; exact changed-model comparisons and
independent semantic checks provide additional evidence.

## Settings and capacity

Retain the effective settings with every result, including `work_mem`, `shared_buffers`,
`max_wal_size`, JIT, dbt threads, parallel workers and the container's shared-memory limit.
Keep `fsync`, `full_page_writes` and `synchronous_commit` enabled throughout comparisons.

`work_mem` applies to individual operations and can be multiplied by concurrent queries and
parallel workers. A faster isolated query is insufficient evidence of safe whole-pipeline
memory use. Increasing `max_wal_size` can reduce requested checkpoints but requires disk
headroom and a full-run measurement. It is a checkpoint target, not a hard disk-usage cap.
Preserve the previous settings and verify their restoration after a trial.

Do not infer a WSL memory leak from Docker's displayed memory total. Measure anonymous
memory, cache, reclaim behaviour, host headroom and swapping before changing WSL settings.
Keep instrumentation identical when comparing runs; I/O timing collection can add overhead.

## Validation and rollback

Run `just test` and a fresh `just smoke` on the final code. Smoke uses its own synthetic
providers, project and labelled volumes. After deployment, validate the real tenant using
a Dagster run explicitly tagged `plumber/mode=replay`, which skips provider acquisition.
An ordinary pipeline run performs acquisition. Check for an existing run before launching
either kind, and preserve the tenant's schedule and provider refresh guard.

Before a local rollout, retain an immutable tag for the accepted runtime and save the exact
changed SQL files and setting values outside the public repository. Restart Dagster services
only between runs. Roll back by restoring that image and the previous settings, then
recreating the affected services without building a replacement image. Verify effective
settings, service health, schedules and the loaded model catalogue. If outputs need to be
restored, run the established cache-only full rebuild and its tests. Retain the existing
database volume and private cache throughout; a volume reset is not a rollback procedure.

Incremental processing remains a separate change. Payload equality alone cannot establish
that a result is reusable: failed fetches, fresh checks, complete empty scopes, corrections,
absence, reappearance, reference compatibility and rule/model changes can affect outputs.
Any future reuse checkpoint needs dependency-aware invalidation, successful-output checks,
tenant consistency and interruption recovery, validated against the full rebuild.

References: [PostgreSQL resource settings](https://www.postgresql.org/docs/18/runtime-config-resource.html),
[WAL and checkpoint settings](https://www.postgresql.org/docs/18/runtime-config-wal.html),
[JIT decisions](https://www.postgresql.org/docs/18/jit-decision.html),
[I/O timing](https://www.postgresql.org/docs/18/runtime-config-statistics.html),
and [WSL configuration](https://learn.microsoft.com/en-us/windows/wsl/wsl-config).
