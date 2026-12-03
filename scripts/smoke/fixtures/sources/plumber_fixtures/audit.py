"""Synthetic audit scenario and an inspectable demonstration of the plumber.audit API.

Every identifier and number here is invented and means nothing: no provider data, no real
tenant, no real dataset. The scenario exists to show and check the calculations.

What: scenario() builds audit entries, populations and coverages over three scopes:
      A  smoke_alpha / synthetic_observations / grain `observation`, 200 records with a
         member set: four rules (an identity rule with a repeated entry, a subset rule with
         partial evaluation coverage and resolved history, an informational inferred-value
         rule with no declared coverage, a rule with zero eligible records) whose affected
         records overlap;
      B  the same tenant and dataset at another grain (`observation_group`), 0 records;
      C  the same dataset and grain for tenant smoke_beta (counts only, no member set).
    comparisons() pairs synthetic reported values with caller-built rollups (agreement,
    legitimate zeros, incomplete coverage with an unresolved component, a difference, an
    unknown value, a period mismatch, a sum of a non-additive measure). EXPECTED_* hold the
    hand-computed answers; check() compares; main() prints every row as one JSON line
    (`kind` = rule_impact, dataset_impact, affected_record, comparison) and exits 1 on any
    mismatch.
Why: an inspectable, synthetic demonstration of the audit library on the same surfaces as the
    other fixtures (docs/adr/0015-test-isolation-and-empty-catalogue.md); it adds no source,
    CLI route, service, tenant or model.
Component: test images only (`test` and `smoke` stages of pipelines/Dockerfile).
Used by: pipelines/tests/test_audit_impact.py, test_audit_comparison.py; `just smoke`, which
    runs `python -m plumber_fixtures.audit` in the smoke stack's dagster-code container.
Uses: plumber.audit.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime

from plumber.audit import (
    Aggregation,
    AuditCategory,
    AuditEntry,
    AuditRule,
    AuditScope,
    AuditSet,
    ComponentRollup,
    MeasureContext,
    Population,
    Provenance,
    RecordRef,
    ReportedValue,
    Resolution,
    RuleCoverage,
    compare,
)

SOURCE = "synthetic"
DATASET = "synthetic_observations"
AS_OF = "snapshot-0001"
SCOPE_A = AuditScope("smoke_alpha", DATASET, "observation", AS_OF)
SCOPE_B = AuditScope("smoke_alpha", DATASET, "observation_group", AS_OF)
SCOPE_C = AuditScope("smoke_beta", DATASET, "observation", AS_OF)

R_IDENTITY = AuditRule("syn.unresolved_ref", "1", AuditCategory.IDENTITY_LINK)
R_RECONCILE = AuditRule("syn.total_mismatch", "1", AuditCategory.RECONCILIATION)
R_INFERRED = AuditRule("syn.forced_fill", "2", AuditCategory.INFERRED_VALUE)
R_MISSING = AuditRule("syn.missing_input", "1", AuditCategory.MISSINGNESS)

CHECKED = datetime(2026, 1, 5, 15, 30, tzinfo=UTC)  # synthetic "source last checked"
RUN_1 = Provenance("run-0001", datetime(2026, 1, 5, 16, 0, tzinfo=UTC))
RUN_2 = Provenance("run-0002", datetime(2026, 1, 6, 16, 0, tzinfo=UTC))


def key(n: int) -> tuple[str, str]:
    return (SOURCE, f"obs-{n:03d}")


def ref(n: int, version: str = "v1") -> RecordRef:
    return RecordRef(SOURCE, f"obs-{n:03d}", version)


def scenario() -> tuple[list[AuditEntry], list[Population], list[RuleCoverage]]:
    members_a = {key(n) for n in range(200)}
    populations = [
        Population(SCOPE_A, 200, members=members_a, source_last_checked=CHECKED),
        Population(SCOPE_B, 0),
        Population(SCOPE_C, 50),
    ]
    coverage = [
        RuleCoverage(SCOPE_A, R_IDENTITY, eligible=200, evaluated=200, not_evaluable=0,
                     eligible_members=members_a, evaluated_members=members_a),
        RuleCoverage(SCOPE_A, R_RECONCILE, eligible=40, evaluated=30, not_evaluable=6,
                     eligible_members={key(n) for n in range(40)},
                     evaluated_members={key(n) for n in range(30)}),
        RuleCoverage(SCOPE_A, R_MISSING, eligible=0, evaluated=0, not_evaluable=0),
        RuleCoverage(SCOPE_B, R_MISSING, eligible=0, evaluated=0, not_evaluable=0),
    ]

    def entry(eid, scope, rule, n, resolution, prov, outcome="flagged", handling="retained"):
        return AuditEntry(eid, scope, rule, ref(n), outcome, handling, resolution, prov,
                          evidence_ref=f"evidence/{eid}")

    o, r = Resolution.OPEN, Resolution.RESOLVED
    entries = [
        # obs-001 is reported twice (two runs): one affected record, two entries.
        entry("a-001", SCOPE_A, R_IDENTITY, 1, o, RUN_1),
        entry("a-002", SCOPE_A, R_IDENTITY, 1, o, RUN_2),
        entry("a-003", SCOPE_A, R_IDENTITY, 2, o, RUN_2),
        entry("a-004", SCOPE_A, R_IDENTITY, 3, o, RUN_2),
        # Subset rule: obs-002 overlaps the identity rule.
        entry("a-005", SCOPE_A, R_RECONCILE, 2, o, RUN_2, handling="excluded_from_metric"),
        entry("a-006", SCOPE_A, R_RECONCILE, 10, o, RUN_2, handling="excluded_from_metric"),
        entry("a-007", SCOPE_A, R_RECONCILE, 11, o, RUN_2, handling="excluded_from_metric"),
        # History: obs-010 was also found (and resolved) earlier; obs-020 is resolved.
        entry("a-008", SCOPE_A, R_RECONCILE, 10, r, RUN_1, outcome="resolved_by_review"),
        entry("a-009", SCOPE_A, R_RECONCILE, 20, r, RUN_1, outcome="resolved_by_review"),
        # Informational: inferred values are not errors. obs-003 overlaps the identity rule.
        entry("a-010", SCOPE_A, R_INFERRED, 3, o, RUN_2, outcome="inferred"),
        entry("a-011", SCOPE_A, R_INFERRED, 50, o, RUN_2, outcome="inferred"),
        # Same record id, other tenant: a different scope, never pooled with scope A.
        entry("c-001", SCOPE_C, R_IDENTITY, 1, o, RUN_2),
    ]
    return entries, populations, coverage


def audit_set() -> AuditSet:
    return AuditSet(*scenario())


# (tenant, grain, rule_id, resolution) -> expected columns
EXPECTED_RULE_ROWS = {
    ("smoke_alpha", "observation", "syn.unresolved_ref", "open"): {
        "audit_entries": 4, "affected_records": 3, "population_records": 200,
        "impact_pct": 1.5, "impact_status": "computed", "evaluation_coverage_pct": 100.0,
        "affected_of_evaluated_pct": 1.5, "unknown_evaluation_records": 0,
        "membership_checked": True},
    ("smoke_alpha", "observation", "syn.total_mismatch", "open"): {
        "audit_entries": 3, "affected_records": 3, "impact_pct": 1.5,
        "eligible_records": 40, "evaluated_records": 30, "not_evaluable_records": 6,
        "unknown_evaluation_records": 4, "evaluation_coverage_pct": 75.0,
        "affected_of_evaluated_pct": 10.0},
    ("smoke_alpha", "observation", "syn.total_mismatch", "resolved"): {
        "audit_entries": 2, "affected_records": 2, "impact_pct": 1.0,
        "affected_of_evaluated_pct": None, "affected_of_evaluated_status": "not_applicable"},
    ("smoke_alpha", "observation", "syn.forced_fill", "open"): {
        "category": "inferred_value", "affected_records": 2, "impact_pct": 1.0,
        "coverage_declared": False, "eligible_records": None,
        "evaluation_coverage_pct": None, "evaluation_coverage_status": "unknown_denominator",
        "affected_of_evaluated_pct": None,
        "affected_of_evaluated_status": "unknown_denominator"},
    ("smoke_alpha", "observation", "syn.missing_input", "open"): {
        "affected_records": 0, "impact_pct": 0.0, "impact_status": "computed",
        "evaluation_coverage_pct": None, "evaluation_coverage_status": "zero_denominator",
        "affected_of_evaluated_pct": None, "affected_of_evaluated_status": "zero_denominator"},
    ("smoke_alpha", "observation_group", "syn.missing_input", "open"): {
        "affected_records": 0, "population_records": 0, "impact_pct": None,
        "impact_status": "zero_denominator"},
    ("smoke_beta", "observation", "syn.unresolved_ref", "open"): {
        "audit_entries": 1, "affected_records": 1, "population_records": 50,
        "impact_pct": 2.0, "membership_checked": False},
}

# (tenant, grain, resolution) -> expected columns, all rules selected
EXPECTED_DATASET_ROWS = {
    ("smoke_alpha", "observation", "open"): {
        "affected_records": 6, "rule_affected_total": 8, "records_with_multiple_rules": 2,
        "audit_entries": 9, "impact_pct": 3.0,
        "rules_with_partial_or_unknown_coverage": ["syn.forced_fill@2",
                                                   "syn.total_mismatch@1"]},
    ("smoke_alpha", "observation", "resolved"): {"affected_records": 2, "impact_pct": 1.0},
    ("smoke_alpha", "observation_group", "open"): {
        "affected_records": 0, "impact_pct": None, "impact_status": "zero_denominator"},
    ("smoke_beta", "observation", "open"): {"affected_records": 1, "impact_pct": 2.0},
}


def comparisons() -> dict[str, tuple[ReportedValue, ComponentRollup]]:
    count = MeasureContext("smoke_alpha", SOURCE, "event-001", "group-a", "full",
                           "all_listed", "widget_count", "count", "widget_count.v1", True)
    share = MeasureContext("smoke_alpha", SOURCE, "event-001", "group-a", "full",
                           "all_listed", "widget_share", "percent", "widget_share.v1", False)
    first_half = MeasureContext("smoke_alpha", SOURCE, "event-001", "group-a", "first_half",
                                "all_listed", "widget_count", "count", "widget_count.v1", True)
    team = RecordRef(SOURCE, "group-a.event-001", "v1")
    s = Aggregation.SUM

    def rep(ctx, value, agg=s, raw=None):
        return ReportedValue(ctx, value, agg, team, raw_state=raw)

    def roll(ctx, value, eligible, included, unresolved=0, unresolved_value=None, missing=0):
        return ComponentRollup(ctx, value, s, eligible, included,
                               missing_value_components=missing,
                               unresolved_identity_components=unresolved,
                               unresolved_value=unresolved_value,
                               rule_id="syn.sum_rollup", rule_version="1",
                               components=tuple(ref(100 + i) for i in range(included)))

    return {
        "complete_agrees": (rep(count, 12), roll(count, 12, 3, 3)),
        "legitimate_zero": (rep(count, 0), roll(count, 0, 2, 2)),
        "incomplete_unresolved": (rep(count, 450), roll(count, 430, 4, 3, unresolved=1,
                                                       unresolved_value=15)),
        "complete_differs": (rep(count, 7), roll(count, 5, 2, 2)),
        "reported_unknown": (rep(count, None, raw="null"), roll(count, 5, 2, 2)),
        "period_mismatch": (rep(count, 12), roll(first_half, 12, 3, 3)),
        "non_additive_sum": (rep(share, 40), roll(share, 40, 2, 2)),
    }


EXPECTED_COMPARISONS = {
    "complete_agrees": {"status": "compared", "difference": 0, "reconciliation": "agrees",
                        "coverage": "complete"},
    "legitimate_zero": {"status": "compared", "reported_value": 0, "rollup_value": 0,
                        "difference": 0, "reconciliation": "agrees"},
    "incomplete_unresolved": {"status": "compared", "difference": 20,
                              "reconciliation": "incomplete", "coverage": "incomplete",
                              "unresolved_value": 15, "unresolved_identity_components": 1},
    "complete_differs": {"status": "compared", "difference": 2, "reconciliation": "differs"},
    "reported_unknown": {"status": "unknown", "difference": None, "reconciliation": None,
                         "reasons": ["reported_value_unknown"], "reported_raw_state": "null"},
    "period_mismatch": {"status": "not_comparable", "difference": None,
                        "reasons": ["period_mismatch"],
                        "context_differences": {"period": ["full", "first_half"]}},
    "non_additive_sum": {"status": "not_comparable", "difference": None,
                         "reasons": ["sum_of_non_additive_measure"]},
}


def _mismatches(label: str, row: dict, expected: dict) -> list[str]:
    return [f"{label}: {k} = {row.get(k)!r}, expected {v!r}"
            for k, v in expected.items() if row.get(k) != v]


def check() -> tuple[list[dict], list[str]]:
    """All demonstration rows (JSON-compatible, with `kind`) and any mismatch messages."""
    audit = audit_set()
    out: list[dict] = []
    failures: list[str] = []
    rule_rows = {(r["tenant"], r["grain"], r["rule_id"], r["resolution"]): r
                 for r in (row.as_dict() for row in audit.rule_impact())}
    for k, expected in EXPECTED_RULE_ROWS.items():
        failures += _mismatches(f"rule_impact {k}", rule_rows.get(k, {}), expected)
    dataset_rows = {(r["tenant"], r["grain"], r["resolution"]): r
                    for r in (row.as_dict() for row in audit.dataset_impact())}
    for k, expected in EXPECTED_DATASET_ROWS.items():
        failures += _mismatches(f"dataset_impact {k}", dataset_rows.get(k, {}), expected)
    selected = audit.dataset_impact(rules=[R_IDENTITY.key, R_RECONCILE.key])
    picked = {(r.tenant, r.grain, r.resolution.value): r.as_dict() for r in selected}
    failures += _mismatches("dataset_impact selected", picked[("smoke_alpha", "observation",
                                                               "open")],
                            {"affected_records": 5, "impact_pct": 2.5,
                             "records_with_multiple_rules": 1})
    lineage = audit.affected_records()
    duplicate = [r.as_dict() for r in lineage if r.tenant == "smoke_alpha"
                 and r.rule_id == "syn.unresolved_ref" and r.record_id == "obs-001"]
    failures += _mismatches("affected_record obs-001", duplicate[0] if duplicate else {},
                            {"entry_ids": ["a-001", "a-002"], "versions": ["v1"],
                             "validation_runs": ["run-0001", "run-0002"],
                             "evidence_refs": ["evidence/a-001", "evidence/a-002"]})
    compared = {name: compare(*pair).as_dict() for name, pair in comparisons().items()}
    for name, expected in EXPECTED_COMPARISONS.items():
        failures += _mismatches(f"comparison {name}", compared[name], expected)

    out += [{"kind": "rule_impact", **r} for r in rule_rows.values()]
    out += [{"kind": "dataset_impact", **r} for r in dataset_rows.values()]
    out += [{"kind": "affected_record", **r.as_dict()} for r in lineage]
    out += [{"kind": "comparison", "case": name, **r} for name, r in compared.items()]
    return out, failures


def main() -> int:
    rows, failures = check()
    print("# plumber.audit synthetic demonstration (invented data; nothing stored)")
    for row in rows:
        print(json.dumps(row, sort_keys=True))
    for failure in failures:
        print(f"FAIL {failure}")
    print(f"# {len(rows)} rows, {len(failures)} mismatches")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
