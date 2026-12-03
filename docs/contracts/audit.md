# Audit contract

How Plumber describes audit findings and their impact, and how it compares a reported group
value with a rollup of its components. It covers the **library** (`pipelines/src/plumber/audit/`,
tenant- and source-neutral: it names no provider, dataset or rule) and the **persisted audit
tables** built from it in dbt (catalogue models 42-47 of the Phase 2 cleaning contract,
[ADR 0022](../adr/0022-persisted-audit-tables.md)), whose summaries are the library's
semantics, checked row by row against it.

Status: the library is implemented; the persisted audit tables are implemented for the standard
baseline of the cleaning contract (`docs/contracts/silver-cleaning.md`) and verified with
synthetic data only. They live in `<tenant>_silver` (never readable by `cube_reader`); no Gold
model, metric, cube or view serves them, and the semantic catalogue stays empty. Real-data
validation is a separate step.

## Boundaries

- **In:** typed evidence and denominator contracts, validation of impossible inputs, and
  table-shaped result rows (`as_dict()` gives JSON-compatible values). Plus a comparison
  helper for a reported value beside a caller-supplied rollup.
- **Out (library):** reading Bronze, running rules, choosing severities or quality thresholds,
  computing rollups, inferring identities, filling values, storing or serving rows. Callers
  produce the entries and the counts: the persisted audit tables below are such a caller.
- **References, not payloads.** A record is `RecordRef(source, record_id, version)`;
  evidence is an `evidence_ref` identifier. Identifiers are short, whitespace-free strings
  (`REF_PATTERN`); raw provider data never goes into an audit row. Every identifier, name
  and tenant id is matched against its whole pattern (`fullmatch`), so a trailing newline,
  CR/LF or any other whitespace is refused.
- **Not every entry is an error.** Categories include informational ones (inferred values,
  source/link changes). `outcome` and `handling` are caller-supplied slugs that the library
  passes through without interpreting.

## Evidence

| Contract | Fields | Notes |
|---|---|---|
| `AuditScope` | `tenant`, `dataset`, `grain`, `as_of`, `segment` | `grain` names what one record is (player observation row, distinct person, fixture, event observation...). `as_of` names the selected snapshot. `segment` is an optional drill-down (e.g. league and season). Scopes differing in any field are never pooled. |
| `RecordRef` | `source`, `record_id`, `version` | Distinct counting uses `(source, record_id)` at the scope's grain; `version` is lineage. An open record can't be at two versions in one scope. |
| `AuditRule` | `rule_id`, `version`, `category` | One rule version has one category. |
| `AuditCategory` | `identity_link`, `missingness`, `reconciliation`, `inferred_value`, `representation`, `source_change` | The agreed broad categories; each rule of the cleaning contract has one. |
| `Provenance` | `run_id`, `validated_at` | The validation run; timezone-aware. |
| `AuditEntry` | `entry_id`, scope, rule, record, `outcome`, `handling`, `resolution`, provenance, `evidence_ref` | `resolution` is `open` (current) or `resolved` (historical). |

## Denominators

- `Population(scope, records, members=None, source_last_checked=None)`: how many records of
  that grain exist in the scope. A count, so large populations are never materialised.
  `members` is optional: any container answering `(source, record_id) in members` (a set,
  or an object backed by an index or query). With it, every affected record (open or
  resolved) is checked for membership; without it, only counts are checked unless a rule
  supplies `eligible_members` (below).
- `RuleCoverage(scope, rule, eligible, evaluated, not_evaluable=None, eligible_members=None,
  evaluated_members=None)`: the subset a rule applies to, how much of it was evaluated and
  how much could not be. Any count may be `None` (unknown). A rule without coverage still
  gets rows, with unknown eligible/evaluated denominators. `eligible_members` checks every
  affected record of that rule (open or resolved); `evaluated_members` checks open records
  only.

`membership_checked` on a row is `true` only when every record the row can count was
checked against a member container: the scope's `Population.members` is supplied, or
(without it) **every** rule the row covers has `eligible_members`. For a rule row that is the
one rule; for a dataset row, every selected rule in the scope, for both resolutions. One
rule's container never vouches for another rule's records, so a union including a
counts-only rule is `false`. `evaluated_members` alone does not set the flag (it isn't
applied to resolved entries), and a dataset row with no selected rule and no population
members is `false`. The flag says membership was checked, not that a count is complete.

Refused as `AuditInputError` (never turned into a rate): negative or non-integer counts;
`evaluated` or `not_evaluable` above `eligible`, or their sum above it; `eligible` above the
population; more distinct affected records than the population, the eligible records or,
for open entries, the evaluated records; a union of affected records larger than the
population; an affected record outside a supplied member container; a scope with no
population, or two; duplicate entry ids or coverages; an invalid tenant id; naive datetimes.

## Calculations (`AuditSet`)

`AuditSet(entries, populations, coverage)` validates everything, then:

**`rule_impact()`**: one row per scope × rule × resolution, for every rule with an entry or a
coverage in the scope.

| Column | Meaning |
|---|---|
| `audit_entries` | Entries; repeated entries for one record count here only. |
| `affected_records` | Distinct records. |
| `population_records`, `impact_pct` | `100 × affected / population`. |
| `eligible_records`, `evaluated_records`, `not_evaluable_records` | As supplied (`null` = unknown). |
| `unknown_evaluation_records` | `eligible − evaluated − not_evaluable`, when all three are known. |
| `evaluation_coverage_pct` | `100 × evaluated / eligible`. |
| `affected_of_evaluated_pct` | `100 × affected / evaluated`; open rows only, so a low whole-population percentage can't hide a concentrated problem. |
| `*_status` | `computed`, `zero_denominator`, `unknown_denominator` or `not_applicable`. A rate is `null` unless `computed`: a zero denominator is never shown as 0%. A covered rule with no findings is a legitimate, computed 0%. |
| `outcomes`, `handlings`, `validation_runs`, `first/last_validated_at` | Lineage summary. |
| `source_last_checked`, `membership_checked` | See freshness; whether membership (not only counts) was verified. |

**`dataset_impact(rules=None, categories=None)`**: one row per scope × resolution. Impact is
the **distinct union** of records affected by the selected rules over the population,
never a sum of per-rule percentages. `rule_affected_total` (sum of per-rule distinct counts)
and `records_with_multiple_rules` make the overlap visible. `rules_not_in_scope` lists
explicitly selected rules with no entry or coverage in the scope, and
`rules_with_partial_or_unknown_coverage` those whose evaluation didn't cover their eligible
records. A scope with no selected rule gets status `no_rules`, not 0%.

**`affected_records(scope=None, rule=None, resolution=None)`**: the detail behind a row (the
"link to evidence"): one row per record × rule × resolution with every entry id, record
version, evidence reference, outcome, handling and validation run.

Open and resolved entries are summarised separately: historical entries never add to the
current count, and the current evaluated count is not used as a denominator for resolved
findings. Rows from different tenants, datasets, grains, snapshots or segments are separate
rows; compare them, don't add them. Percentages are floats computed from exact fractions.

## Reported value beside a rollup (`compare`)

`compare(ReportedValue, ComponentRollup) -> ComparisonRow`. Generic: `event` and `group` are
what the caller compares (for football, a fixture and a team; components are players).

- Comparable only when both `MeasureContext`s match on tenant, provider, event, group,
  period, observation scope, measure, unit, definition and `additive`; otherwise
  `not_comparable` with one `<field>_mismatch` reason per field and the differing values.
- The caller declares the aggregation (`sum`, `min`, `max`) on the rollup, and the reported
  value declares which aggregation of its components it corresponds to. Undeclared or
  different: `not_comparable`. `sum` of a non-additive measure (percentages, ratios,
  ratings): `not_comparable` (`sum_of_non_additive_measure`).
- `None` is unknown, never 0: status `unknown`, no difference. A legitimate 0 compares as 0.
- `difference = reported − rollup` (signed), only when `compared`. Values are `int` or
  finite `Decimal` (floats refused). The difference is exact and independent of the
  caller's decimal context (precision, traps, exponent limits, `capitals`): two ints give
  an int; otherwise a `Decimal` with the smaller of the two exponents (`5 − 0.00 = 5.00`),
  returned as an exact string. A difference whose digit span (highest digit of a non-zero
  value down to the smaller exponent, plus a carry digit) exceeds `MAX_DIFFERENCE_DIGITS`
  (1000) is refused (`AuditInputError`), never rounded; two ints are always exact.
- Component counts are disjoint categories: each eligible component is counted in at most
  one of `included_components`, `missing_value_components` and
  `unresolved_identity_components` (a component both unresolved and missing a value goes in
  one, never both). Their sum may not exceed `eligible_components`; any remainder is
  eligible components in none of the three. Overlapping counts are not supported, and an
  overlap that stays within `eligible_components` can't be detected by the library.
- Coverage: `complete` when every eligible component is included, `incomplete` when some are
  missing a value, unresolved or unaccounted for, `unknown` when the eligible count is unknown.
  `reconciliation` is `agrees` / `differs` only with complete coverage; otherwise
  `incomplete`, even when the totals are equal.
- `unresolved_value` (an aggregate of unresolved components) is carried as a separate
  column; it is never added to the rollup or used to explain a gap. The library computes no
  rollup, attributes no residual and infers no identity.

## Freshness

Four times stay distinct and none is derived from another:

| Time | Where |
|---|---|
| Source last checked (last successful source check applicable to the population) | `Population.source_last_checked` → row `source_last_checked`; `null` when unknown |
| Snapshot / as-of selected for the summary | `AuditScope.as_of` |
| Validation (when a rule ran) | `Provenance.validated_at` → `first/last_validated_at` |
| Load/replay and query/answer time | not audit inputs; a replay, rebuild or query never advances any of the above |

## Persisted audit tables (dbt)

[ADR 0022](../adr/0022-persisted-audit-tables.md). One generic engine
(`transform/macros/plumber_audit.sql`) renders a declared catalogue
(`transform/macros/football_audit.sql`: audit datasets and rule specs) into tables per
**audit set** (required-source set: `ref`, `api`, `fd`, `api_ref`, `fd_ref`, `api_fd_ref`). Each
audit dataset belongs to exactly one set, so a scope is never split across tables; the logical
table is the union of the per-set tables.

| Model | Table (`slv_audit__<set>__...`) | Grain | Content |
|---|---|---|---|
| - | `assessments` (view) | rule x record (x field / outcome facet) | explicit eligible / evaluated / not-evaluable membership, outcome, finding flag |
| - | `population_members` (view) | dataset x record | explicit population membership, drill-down segment, freshness of the record's required contributors |
| 44 | `populations` | scope | `population_records` (= the member count), `source_last_checked`, `unknown_freshness_records`, `resolutions`, definition |
| 45 | `coverage` | scope x rule | eligible / evaluated / not-evaluable counts (null = unknown), definitions, `history_availability` |
| 42 | `entries` | affected record x rule x resolution | grain-correct record id and version, category, outcomes, handlings, `facet_details` (the logical entries), `condition_since` + basis, history basis, build provenance |
| 43 | `entry_lineage` | entry x parent | `role` `record`: the exact Bronze source version, or the derived row (model + `row_key`; its contributors in `slv_lineage__*`), or the aggregate key; for history entries also each episode's `episode_start` / `episode_last_condition` / `episode_clearing` evidence (exact source versions or derived link-history rows, with their observation times) |
| 46 | `rule_impact` | scope x rule x resolution | the `RuleImpactRow` columns |
| 47 | `dataset_impact` | scope x resolution x `rule_selection_id` | the `DatasetImpactRow` columns |

- **Scopes**: tenant, dataset, grain, `as_of` = `build_as_of` (the latest valid Bronze snapshot of
  the set's sources: deterministic for an unchanged input state, never a run, replay or query
  time) and segment. Each dataset has a whole-dataset scope, drill-down scopes (competition and
  season, Football-Data scope or record type), one field scope per registered field of its
  field-level rules (`{"field": <registry id>}`), and, where history is derivable, a
  reconstructed-history scope (`{"history": "reconstructed"}`). An entry counts in every scope
  whose segment it matches; scopes are compared, never added.
- **Record ids** follow the grain: version-scoped observation ids (`po:`, `ev:`, `ls:`, `ts:`
  with the version id and ordinals) versus stable entity ids (`fx:`, `cfx:`, `ft:`, `cs:`...). A
  part that is free text (Football-Data record keys and team names, register row keys, source
  scope keys) makes the id `<prefix>:fp:<sha256 of the JSON array of the exact parts>`: never a
  normalised or concatenated text, so keys that differ only in whitespace or separators stay
  distinct; the exact keys stay in the lineage.
- **Denominators** come from the explicit membership with three-valued logic: a record whose
  eligibility or evaluation is unknown (e.g. a field whose registry row is itself held) makes the
  count null (`unknown_denominator`), never 0; an empty population is `zero_denominator`; a
  declared rule with no record has a known 0. `membership_checked` is true because every
  population is supplied with its members and every entry is tested to be a member.
- **Findings**: a rule records an entry for each outcome other than its declared ordinary
  outcomes (`coverage.finding_def`). Informational rules (inferred values, source changes,
  labelled heuristics, cohort markers) record every case they label; their category says they
  are not errors. No severity, threshold or quality score.
- **Selections** (`rule_selection_id`): `all_rules`; `exclude_inferred_and_source_changes`, a
  literal category filter (not an error-only view); `category_<category>` for each category; and
  `declared_rules`, the dataset's explicit rule list (a declared rule absent from a scope is in
  `rules_not_in_scope`; a selection with no rule in the scope is `no_rules`).
- **History**: current scopes persist open rows only; history scopes persist resolved rows only,
  for rules whose outcomes are reconstructible from immutable versioned inputs (record absences
  and reappearances, link disagreements and holds, reviewed discrepancy restrictions), labelled
  `reconstructed_from_versioned_inputs` under the current rule version. A resolved row holds the
  record's **closed episodes** (`episodes`, facet kind `episode`): one contiguous condition-true
  interval each (an evidence- or check-only change inside it is the same episode), closed only by
  a positive clearing observation (a present version after an absence, a positive link
  revalidation, a register observation at which the discrepancy row is usable and resolved
  under the live usability contract evaluated as of that observation: current value version,
  declaration of its latest read vs the manifest declaration active then, required columns,
  typed fixture id, non-blank attribute, valid flag and resolution); an absence, a hold, a
  missing, incompatible or stale declaration, or a missing or unusable value never clears, and
  a later compatible observation of unchanged values clears at that observation's time. Without
  any register read the discrepancy history is not evaluable. Bounds are the source observation times of the first and the clearing
  evidence (never a validation or real-world date); several episodes are several entries of one
  affected record, never one envelope (`condition_since` / `resolved_observed_at` on the entry
  only for a single episode, else `see_episodes`). Closed episodes stay while the same condition
  is open again in the current scope. Every other rule's coverage says `not_derivable`; no
  resolved row is persisted for it.
- **Build provenance** (`build_as_of`, `build_run_id`, `build_started_at`; `validated_at` =
  build start) is the only thing a rebuild of unchanged Bronze may change.
- **Equivalence**: the smoke stack compiles the summary macros inline over the library's own
  scenario, and recomputes every case tenant's persisted sets with `AuditSet` (populations with
  their members, coverage, logical entries), comparing every column, the rates against the exact
  fraction (SQL: Postgres numeric `100 * n / d`, exact for terminating fractions, otherwise at
  least 16 significant digits, never rounded; library: the nearest double), and the
  affected-record membership. dbt tests refuse what the library refuses.

## Serving boundary

Audit tables are Silver: `cube_reader` keeps Gold-only access. A user-facing audit metric is a
later Gold model, private Cube cube and public view with units and denominators, served by MCP
through Cube; serving access is never widened to Bronze, Silver or technical audit storage.

## Tests

- `pipelines/tests/test_audit_impact.py`, `test_audit_comparison.py` (`just test`).
- The synthetic scenario `scripts/smoke/fixtures/sources/plumber_fixtures/audit.py` holds
  hand-computed answers; `just smoke` runs it (`python -m plumber_fixtures.audit`) inside the
  smoke stack's `dagster-code` container and prints every row as a JSON line.
- `scripts/smoke/fixtures/sources/plumber_fixtures/audit_cases.py` (`just smoke`): a synthetic
  audit case tenant built by real acquisition, replay and dbt, the SQL-vs-library equivalence
  over every case tenant's persisted audit tables, and the library scenario through the same
  SQL; the persisted-table invariants are dbt tests (`transform/models/silver/audit/`).
