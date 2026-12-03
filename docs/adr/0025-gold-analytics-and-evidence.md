# 0025. Gold analytical facts and reproducible evidence

- Status: proposed
- Date: 2026-12-02

Build reusable Gold facts and evidence projections, exposed through governed Cube queries,
to support descriptive exploration and predictive assessments from one analytical foundation.

## Context

Phase 2 provides conformed fixtures, scores, participation, measurements, lineage and audits.
No production Gold model or public metric exists. Argument Settling needs flexible questions,
rankings and follow-up challenges. Market Spotter needs the same evidence with a fixed cutoff.
Current Silver tables can change after corrections; a query hash cannot preserve an old answer.
The existing MCP tool only supports one measure, date ranges and limited grouping.

## Options

1. One model/tool per anticipated question. Simple initially, but duplicates definitions and
   makes novel combinations or evidence challenges require new endpoints.
2. Arbitrary SQL/code from the AI client. Flexible, but bypasses the semantic contract and
   makes isolation, units, denominators and reproducibility difficult to enforce.
3. Grain-defined facts, a governed query interface and immutable evidence snapshots (chosen).

## Decision

- Adopt the target grains, eligibility, measure metadata, temporal semantics and acceptance
  requirements in [the Phase 3 contract](../contracts/football-analytics.md). Individual SQL and
  semantic member specifications follow per implementation slice, before models are added.
- dbt remains the only writer of published Gold relations. Physical models are `fct_`/`dim_`,
  declare every required source under ADR 0020 and test keys and joins. Silver holds and source
  qualifications survive into Gold use decisions. Current and immutable snapshot views differ.
- Cube remains the only analytical read surface. Private cubes expose reviewed measures and
  dimensions through public views. Extend structured queries with compatible filters,
  comparisons, horizons, ranking and evidence lookup; enforce catalogue, row and complexity
  limits server-side. No tenant, SQL or executable expression enters through a tool argument.
- Project approved evidence, populations and coverage from Silver audits into Gold. Do not grant
  `cube_reader` access to Silver, Bronze, private registers or raw payloads. Scope and denominator
  semantics remain those of the audit contract; absent/unknown is not zero.
- Persist exact evidence payloads and membership privately, then publish immutable Gold
  projections. Snapshot ids refer to retained content, not a mutable dbt table or a hash without
  inputs. A rebuild restores those projections idempotently; new evidence creates a new revision.
- LLM explanations reference evidence ids. Claims identify actual prediction drivers separately
  from descriptive context. Challenge filters create child analyses and preserve the original.
- User definitions use a bounded, validated expression vocabulary over approved semantic members.
  Revisions retain formulas, weights and missingness policies. Saving does not imply review or
  predictive validation. Their command persistence is governed by ADR 0027.

This proposal extends the query capabilities of ADR 0010 without replacing the semantic read
boundary of ADR 0009 or the schemas/permissions of ADR 0012. No runtime change is made here.

## Consequences

- Many questions can use a small tool surface, but unsupported statistical operations still
  need explicit implementation. Flexible querying does not mean arbitrary analysis is available.
- Evidence retention costs storage. Snapshot/replay and cross-grain joins need explicit tests;
  retention policy must not delete content still referenced by an assessment.
- Exploratory definitions and model features have separate promotion paths. An interesting
  descriptive finding can remain useful without becoming predictive.
- Gold acceptance is incremental: core descriptive facts first, evidence and persistence next,
  and only then prediction publications. The empty catalogue remains valid until measures ship.
