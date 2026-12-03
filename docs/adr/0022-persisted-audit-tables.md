# 0022. Persisted audit tables per required-source set

- Status: accepted
- Date: 2026-12-01
- Accepted: 2026-12-02, after library equivalence, independent real-data audit checks and replay validation.

Audit evidence and summaries (Phase 2 catalogue models 42-47) are dbt-owned Silver tables, built
once per required-source set from a declared audit catalogue by one generic SQL engine whose
summaries are the `plumber.audit` semantics, checked row by row against the library.

## Context

`plumber.audit` (docs/contracts/audit.md) defines the agreed audit semantics: distinct affected
records over an explicit population at one grain, overlapping rules unioned, open and resolved
apart, null rates with a status for zero or unknown denominators, scopes never pooled. It writes
nothing. Phase 2 needs persisted evidence for every auditable standard rule (85 of the 118 rules)
over the cleaned Silver models, for every tenant, in dbt, without:

- reading a source a tenant does not enable (ADR 0020 supports no optional-source branch: a
  model must declare every source it reads, and refs to disabled models fail at parse);
- a second, conflicting definition of impact in SQL;
- storing per-record x rule x field membership for large datasets (player observations x
  registered fields), or claiming history that is not provable from versioned inputs.

## Options

1. **One set of six tables for every tenant**, unioning every source's evidence. Needs optional
   branches (or absent-table guards), which ADR 0020 rejects.
2. **Summaries computed in Python** (the library) by a Dagster step after dbt. A second runtime
   path outside dbt's lineage, tests and applicability; the warehouse would hold library output
   with no SQL lineage to the rows it summarises.
3. **dbt tables per required-source set, generic engine + declared catalogue** (chosen).

## Decision

Option 3.

- **Audit sets** are the required-source sets that own audit datasets: `ref`, `api`, `fd`,
  `api_ref`, `fd_ref`, `api_fd_ref` (`transform/macros/plumber_audit.sql`). Each set has
  `slv_audit__<set>__{assessments, population_members}` (views) and
  `slv_audit__<set>__{populations, coverage, entries, entry_lineage, rule_impact,
  dataset_impact}` (tables = catalogue models 44, 45, 42, 43, 46, 47). Each model declares its
  set's sources (ADR 0020); a tenant gets exactly the sets its sources allow, and Dagster groups
  them with the other models of the same source set.
- **Each audit dataset belongs to exactly one set**: the union of the sources its rules need
  (e.g. player observations are audited in `api_ref`, because their field rules need the private
  registry). A scope is therefore never split across tables, and the logical model 4x is the
  union of the per-set tables with disjoint scopes. A tenant without a dataset's set has no
  summary for that dataset: an absent row, never a 0%.
- **Catalogue and engine are separate.** `transform/macros/football_audit.sql` declares datasets
  (population relation, grain, collision-safe record id, segments, freshness, parent) and rule
  specs (eligible / evaluated / not-evaluable, outcome, finding, handling, definitions) as SQL
  over the columns the cleaned models already carry; it never re-decides a rule.
  `ref()` is only evaluated inside the requested set's branch. The engine renders the
  assessments (explicit per-record membership, a view), counts populations and coverage with
  three-valued logic (an unknown flag makes a count null, never 0), packs entries (one physical
  row per affected record x rule x resolution; its fields or outcomes are the logical entries),
  and computes rule and dataset impact.
- **Library equivalence.** `plumber_audit_rule_impact` and `plumber_audit_dataset_impact` take
  generic relations; the smoke stack compiles exactly these macros inline over the library's own
  scenario and recomputes every case tenant's persisted sets with `AuditSet`, comparing every
  column, rates against the exact fraction, and affected-record membership.
- **Scopes and clocks.** as_of = build_as_of, the latest valid Bronze snapshot of the set's
  sources (deterministic for an unchanged input state); build_run_id / build_started_at are the
  dbt invocation (the only values a rebuild may change). Whole-dataset, drill-down (competition-
  season, FD scope, record type), field and reconstructed-history scopes are separate.
  Population freshness is the oldest last successful check of the members' required
  contributors, null when any is unknown.
- **History as explicit episodes.** Current scopes persist open rows only. Rules whose outcomes
  are reconstructible from immutable versioned inputs (record absences and reappearances, link
  disagreements and holds, reviewed discrepancy restrictions) also have a `history` scope with
  resolved rows only. A resolved row is the record's set of **closed episodes**: each episode is
  one contiguous condition-true interval over the versioned evidence (rows that only change
  evidence or checks inside it stay the same episode), closed only by a positive clearing
  observation (a present version after an absence; a positive revalidation of a link, whose
  history already evaluates alias and scope-map usability as of each point; a register
  observation at which the discrepancy row is usable and resolved under the SAME usability
  contract as the live models, evaluated as of that observation: the value version current then,
  the declaration its latest read used, the manifest declaration active then, required columns,
  typed fixture id, non-blank attribute, valid flag and resolution). A later compatible read or
  manifest of unchanged values clears at that observation, never at the older value-version
  time; a removal, an incompatible, unknown or stale declaration, or an unusable value never
  clears. Without any register read the history is not evaluable. A run that ends without positive clearing (an absence, a hold,
  an unusable or missing review) is not resolved. Each episode is a logical entry (facet kind
  `episode`) with its exact bounds (the source observation times of its first and clearing
  evidence) and its evidence parents in the entry lineage; several episodes of one record are
  several entries but one affected record and are never merged into one envelope. Earlier closed
  episodes stay in the history scope while the condition is open again in the current scope.
  Reconstruction uses the current rule version. Every other rule says `not_derivable`: no
  resolved row is persisted for it, so nothing reads as "zero historical issues".
- **Lineage.** `entry_lineage` lists, per entry, the record's own parent (exact source version,
  derived row or aggregate key) and, for history entries, each episode's establishing and clearing
  evidence: exact Bronze source versions (an absence version without a payload hash) or the
  derived link-history rows, whose contributors are in the `slv_lineage__*` models. Bounded to
  the build's Bronze input state; no hash stands in for a parent.
- **Invariants as tests.** dbt tests refuse what the library refuses (counts above eligible or
  population, union above population, entries outside the population members, one open version
  per record, one category per rule version, identifier and slug patterns) and check episodes
  (history entries are episodes with ordered bounds, each with its start and clearing evidence).

## Consequences

- 48 audit models (36 tables + 12 views) for a tenant with all three sources; fewer for partial
  tenants. Model count is not a target; the six logical tables exist per set.
- Adding a rule means a catalogue spec plus synthetic cases; adding a dataset means choosing its
  set; the engine and equivalence harness are unchanged.
- The assessments view is recomputed when coverage and entries are built; field-level rules
  expand rows x registered fields inside one query and are never stored per field. Real-data
  build time is validated at private materialization.
- Field segments are per field over the whole dataset; field x competition-season drill-downs are
  not persisted.
- A partial tenant (e.g. API without the reference source) gets the source-level audit sets only;
  rules needing the private registry are not evaluated for it.
- Serving is unchanged: audit tables are Silver, never readable by `cube_reader`; a user-facing
  audit metric would be a Gold model and a Cube view in Phase 3.
