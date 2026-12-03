"""Tests for plumber.audit.impact: distinct affected records over explicit denominators.

What: runs the synthetic scenario (plumber_fixtures.audit) and checks the calculations it is
    built to exercise: repeated entries don't multiply impact, overlapping rules are unioned,
    scopes (tenant, grain, snapshot, segment) never pool, eligible/evaluated denominators and
    coverage are separate measures, zero and unknown denominators give null rates with a
    status, open and resolved stay apart, lineage is kept, and impossible inputs are refused.
Why: the audit contract (docs/contracts/audit.md) is only useful if its rates can't be wrong
    silently.
Component: unit tests in the pipelines-test container (`just test`). Synthetic data only; no
    database, network, cache or tenant file.
Used by: pytest (testpaths in pipelines/pyproject.toml).
Uses: plumber.audit; scripts/smoke/fixtures/sources/plumber_fixtures/audit.py (on PYTHONPATH
    in the test image).
"""

import json
from datetime import UTC, datetime

import pytest
from plumber_fixtures import audit as fx

from plumber.audit import (
    AuditCategory,
    AuditEntry,
    AuditInputError,
    AuditRule,
    AuditScope,
    AuditSet,
    Population,
    Provenance,
    RateStatus,
    RecordRef,
    Resolution,
    RuleCoverage,
)

SCOPE = fx.SCOPE_A
RULE = fx.R_IDENTITY
OTHER = fx.R_RECONCILE
RUN = fx.RUN_1


def entry(eid, n, *, scope=SCOPE, rule=RULE, resolution=Resolution.OPEN, version="v1",
          prov=RUN):
    return AuditEntry(eid, scope, rule, fx.ref(n, version), "flagged", "retained", resolution,
                      prov)


def rows_by(rows, *fields):
    """Rows keyed by one field's value, or by a tuple of several fields' values."""
    if len(fields) == 1:
        return {getattr(r, fields[0]): r for r in rows}
    return {tuple(getattr(r, f) for f in fields): r for r in rows}


# --- the synthetic demonstration -------------------------------------------------------------


def test_demonstration_matches_hand_computed_answers(capsys):
    rows, failures = fx.check()
    assert failures == []
    assert {r["kind"] for r in rows} == {"rule_impact", "dataset_impact", "affected_record",
                                         "comparison"}
    assert fx.main() == 0
    out = capsys.readouterr().out
    assert "0 mismatches" in out
    for line in out.splitlines():
        if not line.startswith("#"):
            json.loads(line)  # every row line is JSON


def test_rows_serialise_to_json():
    audit = fx.audit_set()
    for row in [*audit.rule_impact(), *audit.dataset_impact(), *audit.affected_records()]:
        json.dumps(row.as_dict())


# --- counting --------------------------------------------------------------------------------


def test_repeated_entries_for_one_record_do_not_multiply_impact():
    audit = AuditSet([entry("e1", 1), entry("e2", 1), entry("e3", 1), entry("e4", 2)],
                     [Population(SCOPE, 10)])
    (row,) = [r for r in audit.rule_impact() if r.resolution is Resolution.OPEN]
    assert (row.audit_entries, row.affected_records, row.impact_pct) == (4, 2, 20.0)


def test_overall_impact_is_a_distinct_union_never_a_sum():
    audit = AuditSet([entry("e1", 1), entry("e2", 2), entry("e3", 2, rule=OTHER),
                      entry("e4", 3, rule=OTHER)], [Population(SCOPE, 10)])
    per_rule = rows_by([r for r in audit.rule_impact() if r.resolution is Resolution.OPEN],
                       "rule_id")
    assert sum(r.impact_pct for r in per_rule.values()) == 40.0  # what must NOT be reported
    (overall,) = [r for r in audit.dataset_impact() if r.resolution is Resolution.OPEN]
    assert overall.affected_records == 3
    assert overall.impact_pct == 30.0
    assert overall.rule_affected_total == 4
    assert overall.records_with_multiple_rules == 1


def test_dataset_impact_selection_by_rule_and_category():
    audit = fx.audit_set()
    no_inferred = [c for c in AuditCategory if c is not AuditCategory.INFERRED_VALUE]
    rows = rows_by(audit.dataset_impact(categories=no_inferred), "tenant", "grain", "resolution")
    row = rows[("smoke_alpha", "observation", Resolution.OPEN)]
    assert row.affected_records == 5  # obs-050 only had the inferred-value entry
    assert "syn.forced_fill@2" not in row.rules
    missing = audit.dataset_impact(rules=[RULE.key, ("syn.never_run", "1")])
    row = rows_by(missing, "tenant", "grain", "resolution")[("smoke_alpha", "observation",
                                                             Resolution.OPEN)]
    assert row.rules == ("syn.unresolved_ref@1",)
    assert row.rules_not_in_scope == ("syn.never_run@1",)


def test_scope_without_rules_has_no_rate_rather_than_zero_percent():
    audit = AuditSet([], [Population(SCOPE, 10)])
    assert audit.rule_impact() == []
    rows = audit.dataset_impact()
    assert [(r.impact_pct, r.impact_status) for r in rows] == [(None, RateStatus.NO_RULES)] * 2


def test_empty_inputs_are_valid():
    audit = AuditSet([], [])
    assert (audit.rule_impact(), audit.dataset_impact(), audit.affected_records()) == ([], [], [])


# --- scopes never pool -----------------------------------------------------------------------


@pytest.mark.parametrize("other", [
    AuditScope("other_tenant", fx.DATASET, "observation", fx.AS_OF),
    AuditScope("smoke_alpha", fx.DATASET, "distinct_person", fx.AS_OF),
    AuditScope("smoke_alpha", fx.DATASET, "observation", "snapshot-0002"),
    AuditScope("smoke_alpha", "other_dataset", "observation", fx.AS_OF),
    AuditScope("smoke_alpha", fx.DATASET, "observation", fx.AS_OF, {"league": "l1"}),
], ids=["tenant", "grain", "snapshot", "dataset", "segment"])
def test_same_record_in_different_scopes_is_never_pooled(other):
    audit = AuditSet([entry("e1", 1), entry("e2", 1, scope=other)],
                     [Population(SCOPE, 10), Population(other, 4)])
    rows = [r for r in audit.dataset_impact() if r.resolution is Resolution.OPEN]
    assert len(rows) == 2
    assert sorted((r.affected_records, r.population_records, r.impact_pct) for r in rows) == [
        (1, 4, 25.0), (1, 10, 10.0)]


def test_segment_accepts_a_mapping_and_is_order_independent():
    a = AuditScope("smoke_alpha", "d", "g", "s", {"season": "s1", "league": "l1"})
    b = AuditScope("smoke_alpha", "d", "g", "s", (("league", "l1"), ("season", "s1")))
    assert a == b and hash(a) == hash(b)
    assert a.columns()["segment"] == {"league": "l1", "season": "s1"}


# --- denominators ----------------------------------------------------------------------------


def test_population_and_evaluated_denominators_are_separate():
    rows = rows_by(fx.audit_set().rule_impact(), "tenant", "grain", "rule_id", "resolution")
    row = rows[("smoke_alpha", "observation", "syn.total_mismatch", Resolution.OPEN)]
    assert (row.affected_records, row.population_records, row.impact_pct) == (3, 200, 1.5)
    assert (row.eligible_records, row.evaluated_records, row.not_evaluable_records,
            row.unknown_evaluation_records) == (40, 30, 6, 4)
    assert row.evaluation_coverage_pct == 75.0
    assert row.affected_of_evaluated_pct == 10.0  # concentrated, despite 1.5% overall


def test_rule_without_coverage_shows_unknown_denominators():
    rows = rows_by(fx.audit_set().rule_impact(), "tenant", "rule_id", "resolution")
    row = rows[("smoke_alpha", "syn.forced_fill", Resolution.OPEN)]
    assert row.coverage_declared is False
    assert row.eligible_records is None and row.evaluated_records is None
    assert row.evaluation_coverage_status is RateStatus.UNKNOWN_DENOMINATOR
    assert row.affected_of_evaluated_status is RateStatus.UNKNOWN_DENOMINATOR


def test_unknown_not_evaluable_leaves_unknown_state_unknown():
    cov = RuleCoverage(SCOPE, RULE, eligible=10, evaluated=7, not_evaluable=None)
    (row, _) = AuditSet([], [Population(SCOPE, 10)], [cov]).rule_impact()
    assert row.unknown_evaluation_records is None
    assert row.evaluation_coverage_pct == 70.0


def test_zero_denominators_are_not_zero_percent():
    cov = RuleCoverage(SCOPE, RULE, eligible=0, evaluated=0, not_evaluable=0)
    open_row, _ = AuditSet([], [Population(SCOPE, 0)], [cov]).rule_impact()
    assert (open_row.impact_pct, open_row.impact_status) == (None, RateStatus.ZERO_DENOMINATOR)
    assert open_row.evaluation_coverage_status is RateStatus.ZERO_DENOMINATOR
    assert open_row.affected_of_evaluated_status is RateStatus.ZERO_DENOMINATOR


def test_evaluated_rule_with_no_findings_is_a_legitimate_zero():
    cov = RuleCoverage(SCOPE, RULE, eligible=10, evaluated=10, not_evaluable=0)
    open_row, _ = AuditSet([], [Population(SCOPE, 10)], [cov]).rule_impact()
    assert (open_row.affected_records, open_row.impact_pct) == (0, 0.0)
    assert open_row.impact_status is RateStatus.COMPUTED
    assert open_row.affected_of_evaluated_pct == 0.0


# --- current vs history ----------------------------------------------------------------------


def test_open_and_resolved_stay_distinct():
    entries = [entry("e1", 1), entry("e2", 1, resolution=Resolution.RESOLVED),
               entry("e3", 1, resolution=Resolution.RESOLVED, prov=fx.RUN_2),
               entry("e4", 2, resolution=Resolution.RESOLVED)]
    rows = rows_by(AuditSet(entries, [Population(SCOPE, 10)]).rule_impact(), "resolution")
    assert (rows[Resolution.OPEN].affected_records, rows[Resolution.OPEN].audit_entries) == (1, 1)
    assert rows[Resolution.RESOLVED].affected_records == 2
    assert rows[Resolution.RESOLVED].audit_entries == 3
    assert rows[Resolution.RESOLVED].affected_of_evaluated_status is RateStatus.NOT_APPLICABLE


def test_resolved_history_may_reference_older_versions():
    entries = [entry("e1", 1, version="v2"),
               entry("e2", 1, version="v1", resolution=Resolution.RESOLVED)]
    AuditSet(entries, [Population(SCOPE, 10)])  # no error


# --- lineage and freshness -------------------------------------------------------------------


def test_lineage_is_retained_per_affected_record():
    rows = fx.audit_set().affected_records(scope=SCOPE, rule=fx.R_RECONCILE.key)
    by = rows_by(rows, "record_id", "resolution")
    assert set(by) == {("obs-002", Resolution.OPEN), ("obs-010", Resolution.OPEN),
                       ("obs-011", Resolution.OPEN), ("obs-010", Resolution.RESOLVED),
                       ("obs-020", Resolution.RESOLVED)}
    row = by[("obs-010", Resolution.RESOLVED)]
    assert row.entry_ids == ("a-008",)
    assert row.evidence_refs == ("evidence/a-008",)
    assert row.outcomes == ("resolved_by_review",)
    assert row.validation_runs == ("run-0001",)
    assert row.source == "synthetic" and row.versions == ("v1",)


def test_validation_time_is_not_source_freshness():
    rows = rows_by(fx.audit_set().rule_impact(), "tenant", "rule_id", "resolution")
    row = rows[("smoke_alpha", "syn.unresolved_ref", Resolution.OPEN)]
    assert row.source_last_checked == fx.CHECKED
    assert row.first_validated_at == fx.RUN_1.validated_at
    assert row.last_validated_at == fx.RUN_2.validated_at
    beta = rows[("smoke_beta", "syn.unresolved_ref", Resolution.OPEN)]
    assert beta.source_last_checked is None  # unknown stays unknown


# --- membership_checked: one rule's container never vouches for another --------------------

M_SCOPE = AuditScope("smoke_alpha", "synthetic_rows", "row", "snapshot-0001")
ROW = {n: ("synthetic", f"row_{n}") for n in range(1, 5)}


def _m_entry(eid, rule, n, resolution=Resolution.OPEN):
    return AuditEntry(eid, M_SCOPE, rule, RecordRef(*ROW[n]), "flagged", "retained",
                      resolution, RUN)


def _m_entries():
    """RULE flags row_1 (open) and row_3 (resolved); OTHER flags row_2 (open) and row_4
    (resolved): one distinct record per rule per resolution."""
    return [_m_entry("m1", RULE, 1), _m_entry("m2", RULE, 3, Resolution.RESOLVED),
            _m_entry("m3", OTHER, 2), _m_entry("m4", OTHER, 4, Resolution.RESOLVED)]


def _cov(rule, *, eligible=None, evaluated=None):
    return RuleCoverage(M_SCOPE, rule, 4, 4, eligible_members=eligible,
                        evaluated_members=evaluated)


ALL_ROWS = set(ROW.values())


def _flags(audit, **select):
    """{resolution: membership_checked} of the dataset rows for M_SCOPE."""
    return {r.resolution: r.membership_checked for r in audit.dataset_impact(**select)}


def _rule_flags(audit):
    return {(r.rule_id, r.resolution): r.membership_checked for r in audit.rule_impact()}


BOTH = {Resolution.OPEN: True, Resolution.RESOLVED: True}
NEITHER = {Resolution.OPEN: False, Resolution.RESOLVED: False}


def test_union_with_a_counts_only_rule_is_not_membership_checked():
    # The reproduced defect: population 2 without members, RULE eligible_members={row_1},
    # OTHER counts only, one distinct open record each.
    audit = AuditSet([_m_entry("m1", RULE, 1), _m_entry("m3", OTHER, 2)],
                     [Population(M_SCOPE, 2)],
                     [RuleCoverage(M_SCOPE, RULE, 1, 1, eligible_members={ROW[1]}),
                      RuleCoverage(M_SCOPE, OTHER, 1, 1)])
    (open_row, _) = audit.dataset_impact()
    assert open_row.affected_records == 2 and open_row.membership_checked is False
    assert _flags(audit, rules=[RULE.key]) == BOTH
    assert _flags(audit, rules=[OTHER.key]) == NEITHER
    assert _flags(audit, categories=[OTHER.category]) == NEITHER
    assert _flags(audit, categories=[RULE.category]) == BOTH
    assert _flags(audit, categories=[RULE.category, OTHER.category]) == NEITHER


@pytest.mark.parametrize("population_members,rule_members,other_members,expected", [
    (None, ALL_ROWS, ALL_ROWS, True),  # every rule has its own container
    (None, ALL_ROWS, None, False),  # mixed: OTHER's records were only counted
    (None, None, ALL_ROWS, False),
    (None, None, None, False),  # counts only
    (ALL_ROWS, None, None, True),  # the population checks every record of every rule
    (ALL_ROWS, ALL_ROWS, None, True),
], ids=["all_rules", "mixed_a", "mixed_b", "none", "population", "population_and_rule"])
def test_dataset_membership_flag_for_member_container_combinations(
        population_members, rule_members, other_members, expected):
    audit = AuditSet(_m_entries(), [Population(M_SCOPE, 4, members=population_members)],
                     [_cov(RULE, eligible=rule_members), _cov(OTHER, eligible=other_members)])
    # Open and resolved unions both contain one record of each rule.
    assert _flags(audit) == {Resolution.OPEN: expected, Resolution.RESOLVED: expected}
    pop = population_members is not None
    assert _flags(audit, rules=[RULE.key]) == {r: pop or rule_members is not None
                                               for r in Resolution}
    assert _flags(audit, rules=[OTHER.key]) == {r: pop or other_members is not None
                                                for r in Resolution}
    rule_flags = _rule_flags(audit)
    for res in Resolution:
        assert rule_flags[(RULE.rule_id, res)] is (pop or rule_members is not None)
        assert rule_flags[(OTHER.rule_id, res)] is (pop or other_members is not None)


def test_rule_without_any_coverage_makes_the_union_unchecked():
    audit = AuditSet(_m_entries(), [Population(M_SCOPE, 4)],
                     [_cov(RULE, eligible=ALL_ROWS)])  # OTHER has entries but no coverage
    assert _flags(audit) == NEITHER
    assert _flags(audit, rules=[RULE.key]) == BOTH


def test_a_counts_only_rule_with_records_in_one_resolution_still_leaves_both_unchecked():
    # OTHER only has a resolved record; the flag is per selection, not per entry, so the open
    # union (only RULE's record) is not presented as checked while OTHER is counts-only.
    entries = [_m_entry("m1", RULE, 1), _m_entry("m4", OTHER, 4, Resolution.RESOLVED)]
    audit = AuditSet(entries, [Population(M_SCOPE, 4)],
                     [_cov(RULE, eligible=ALL_ROWS), _cov(OTHER)])
    assert _flags(audit) == NEITHER


def test_evaluated_members_alone_do_not_set_the_flag():
    # evaluated_members check open entries only, so they can't vouch for resolved ones.
    audit = AuditSet(_m_entries(), [Population(M_SCOPE, 4)],
                     [_cov(RULE, evaluated=ALL_ROWS), _cov(OTHER, evaluated=ALL_ROWS)])
    assert _flags(audit) == NEITHER
    assert set(_rule_flags(audit).values()) == {False}


def test_selected_rule_not_in_scope_does_not_change_the_flag():
    audit = AuditSet(_m_entries(), [Population(M_SCOPE, 4)],
                     [_cov(RULE, eligible=ALL_ROWS), _cov(OTHER)])
    rows = audit.dataset_impact(rules=[RULE.key, ("syn.never_run", "1")])
    assert [r.membership_checked for r in rows] == [True, True]
    assert rows[0].rules_not_in_scope == ("syn.never_run@1",)


def test_no_selected_rule_is_not_membership_checked_without_population_members():
    audit = AuditSet(_m_entries(), [Population(M_SCOPE, 4)],
                     [_cov(RULE, eligible=ALL_ROWS), _cov(OTHER, eligible=ALL_ROWS)])
    rows = audit.dataset_impact(rules=[])
    assert [(r.impact_status, r.membership_checked) for r in rows] == [
        (RateStatus.NO_RULES, False)] * 2


def test_eligible_members_check_resolved_records_too():
    # Why eligible_members may set the flag for resolved rows: they are checked there.
    _expect_error([_m_entry("m2", RULE, 3, Resolution.RESOLVED)], [Population(M_SCOPE, 4)],
                  [_cov(RULE, eligible={ROW[1]})])


# --- impossible inputs -----------------------------------------------------------------------


def _expect_error(entries, populations, coverage=()):
    with pytest.raises(AuditInputError):
        AuditSet(entries, populations, coverage)


def test_rejects_affected_record_outside_population_members():
    _expect_error([entry("e1", 99)], [Population(SCOPE, 2, members={fx.key(0), fx.key(1)})])


def test_rejects_more_affected_than_population_by_counts_alone():
    _expect_error([entry("e1", 1), entry("e2", 2), entry("e3", 3)], [Population(SCOPE, 2)])


def test_rejects_union_larger_than_population():
    _expect_error([entry("e1", 1), entry("e2", 2, rule=OTHER)], [Population(SCOPE, 1)])


def test_rejects_affected_outside_eligible_or_evaluated():
    pop = [Population(SCOPE, 10)]
    _expect_error([entry("e1", 5)], pop,
                  [RuleCoverage(SCOPE, RULE, 2, 2, eligible_members={fx.key(0), fx.key(1)})])
    _expect_error([entry("e1", 5)], pop,
                  [RuleCoverage(SCOPE, RULE, 10, 2, evaluated_members={fx.key(0)})])
    _expect_error([entry("e1", 1), entry("e2", 2)], pop, [RuleCoverage(SCOPE, RULE, 1, 1)])
    _expect_error([entry("e1", 1), entry("e2", 2)], pop, [RuleCoverage(SCOPE, RULE, 5, 1)])


def test_resolved_records_need_not_be_currently_evaluated():
    cov = RuleCoverage(SCOPE, RULE, 10, 0, evaluated_members=set())
    AuditSet([entry("e1", 1, resolution=Resolution.RESOLVED)], [Population(SCOPE, 10)], [cov])


@pytest.mark.parametrize("kwargs", [
    {"eligible": -1, "evaluated": 0}, {"eligible": 5, "evaluated": 6},
    {"eligible": 5, "evaluated": 3, "not_evaluable": 3}, {"eligible": 5, "evaluated": True},
    {"eligible": 5, "evaluated": 1.5},
])
def test_rejects_impossible_coverage_counts(kwargs):
    with pytest.raises(AuditInputError):
        RuleCoverage(SCOPE, RULE, **kwargs)


def test_rejects_eligible_larger_than_population():
    _expect_error([], [Population(SCOPE, 3)], [RuleCoverage(SCOPE, RULE, 4, 4)])


@pytest.mark.parametrize("records", [-1, True, 2.0, None])
def test_rejects_invalid_population_counts(records):
    with pytest.raises(AuditInputError):
        Population(SCOPE, records)


def test_rejects_missing_or_duplicate_population_and_duplicates():
    _expect_error([entry("e1", 1)], [])
    _expect_error([], [Population(SCOPE, 1), Population(SCOPE, 2)])
    _expect_error([entry("e1", 1), entry("e1", 2)], [Population(SCOPE, 10)])
    cov = RuleCoverage(SCOPE, RULE, 1, 1)
    _expect_error([], [Population(SCOPE, 10)], [cov, cov])


def test_rejects_one_rule_version_with_two_categories():
    clash = AuditRule(RULE.rule_id, RULE.version, AuditCategory.MISSINGNESS)
    _expect_error([entry("e1", 1), entry("e2", 2, rule=clash)], [Population(SCOPE, 10)])


def test_rejects_an_open_record_at_two_versions_in_one_scope():
    _expect_error([entry("e1", 1, version="v1"), entry("e2", 1, version="v2", rule=OTHER)],
                  [Population(SCOPE, 10)])


@pytest.mark.parametrize("make", [
    lambda: AuditScope("Bad-Tenant", "d", "g", "s"),
    lambda: AuditScope("pg_tenant", "d", "g", "s"),
    lambda: AuditScope("smoke_alpha", "d", "g", "s", (("k", "a"), ("k", "b"))),
    lambda: RecordRef("synthetic", '{"raw": "payload"}'),
    lambda: RecordRef("synthetic", "x" * 300),
    lambda: Provenance("run-1", datetime(2026, 1, 1)),
    lambda: AuditRule("r", "1", "severity_high"),
    lambda: AuditEntry("e", SCOPE, RULE, fx.ref(1), "flagged", "retained", "closed", RUN),
    lambda: AuditEntry("e", SCOPE, RULE, fx.ref(1), "Flagged!", "retained", "open", RUN),
    lambda: Population(SCOPE, 1, source_last_checked=datetime(2026, 1, 1)),
], ids=["tenant", "pg_tenant", "segment", "payload_ref", "long_ref", "naive_time",
        "category", "resolution", "outcome", "naive_checked"])
def test_rejects_invalid_identifiers_and_states(make):
    with pytest.raises(AuditInputError):
        make()


WHITESPACE = ["\n", "\r\n", "\r", " ", "\t"]


def _variants(good, bad):
    """Trailing, leading and internal placements of a whitespace string."""
    return [good + bad, bad + good, good[:1] + bad + good[1:]]


IDENTIFIER_MAKERS = {
    "scope_tenant": lambda v: AuditScope(v, "d", "g", "s"),
    "scope_dataset": lambda v: AuditScope("smoke_alpha", v, "g", "s"),
    "scope_grain": lambda v: AuditScope("smoke_alpha", "d", v, "s"),
    "scope_as_of": lambda v: AuditScope("smoke_alpha", "d", "g", v),
    "segment_key": lambda v: AuditScope("smoke_alpha", "d", "g", "s", {v: "l1"}),
    "segment_value": lambda v: AuditScope("smoke_alpha", "d", "g", "s", {"league": v}),
    "record_source": lambda v: RecordRef(v, "row_1"),
    "record_id": lambda v: RecordRef("synthetic", v),
    "record_version": lambda v: RecordRef("synthetic", "row_1", v),
    "rule_id": lambda v: AuditRule(v, "1", AuditCategory.MISSINGNESS),
    "rule_version": lambda v: AuditRule("r", v, AuditCategory.MISSINGNESS),
    "run_id": lambda v: Provenance(v, RUN.validated_at),
    "entry_id": lambda v: AuditEntry(v, SCOPE, RULE, fx.ref(1), "flagged", "retained",
                                     "open", RUN),
    "outcome": lambda v: AuditEntry("e", SCOPE, RULE, fx.ref(1), v, "retained", "open", RUN),
    "handling": lambda v: AuditEntry("e", SCOPE, RULE, fx.ref(1), "flagged", v, "open", RUN),
    "evidence_ref": lambda v: AuditEntry("e", SCOPE, RULE, fx.ref(1), "flagged", "retained",
                                         "open", RUN, evidence_ref=v),
}
# A valid value for each field, used as the base for the malformed variants.
IDENTIFIER_GOOD = {"scope_tenant": "smoke_alpha", "scope_dataset": "d", "scope_grain": "g",
                   "scope_as_of": "snapshot-0001", "segment_key": "league",
                   "segment_value": "l1", "record_source": "synthetic",
                   "record_id": "row_1", "record_version": "v1", "rule_id": "syn.rule",
                   "rule_version": "1", "run_id": "run-0001", "entry_id": "e-1",
                   "outcome": "flagged", "handling": "retained",
                   "evidence_ref": "evidence/e-1"}


@pytest.mark.parametrize("bad", WHITESPACE, ids=["lf", "crlf", "cr", "space", "tab"])
@pytest.mark.parametrize("field", list(IDENTIFIER_MAKERS))
def test_identifiers_reject_whitespace_anywhere(field, bad):
    make, good = IDENTIFIER_MAKERS[field], IDENTIFIER_GOOD[field]
    make(good)  # the base value is valid
    for value in _variants(good, bad):
        with pytest.raises(AuditInputError):
            make(value)


@pytest.mark.parametrize("field,value", [
    ("scope_tenant", "ab"), ("scope_tenant", "a" + "b" * 30),
    ("scope_dataset", "a"), ("scope_dataset", "a" * 63),
    ("record_id", "r"), ("record_id", "r" * 256),
    ("record_id", "A0_.:/@#=+-"),
])
def test_identifier_length_boundaries_are_accepted(field, value):
    IDENTIFIER_MAKERS[field](value)


@pytest.mark.parametrize("field,value", [
    ("scope_tenant", "a"), ("scope_tenant", "a" + "b" * 31), ("scope_tenant", "pg_x"),
    ("scope_dataset", "a" * 64), ("record_id", "r" * 257), ("record_id", "_leading"),
    ("record_id", ""),
])
def test_identifiers_beyond_the_boundaries_are_refused(field, value):
    with pytest.raises(AuditInputError):
        IDENTIFIER_MAKERS[field](value)


def test_accepts_timezone_aware_iso_snapshot_ids():
    scope = AuditScope("smoke_alpha", "d", "g", "2026-01-05T22:39:38+00:00")
    Population(scope, 1, source_last_checked=datetime(2026, 1, 5, tzinfo=UTC))
