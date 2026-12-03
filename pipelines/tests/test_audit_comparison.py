"""Tests for plumber.audit.comparison: a reported value beside a caller-supplied rollup.

What: checks compatibility (every context field, declared aggregation, no sums of
    non-additive measures), that null stays unknown and is never coerced to 0, that a
    legitimate 0 compares as 0, that the signed difference appears only when computable,
    that incomplete or unknown coverage never claims agreement or mismatch, that unresolved
    contributions are carried separately and never added, and that lineage is kept.
Why: the agreed rollup requirement (docs/contracts/audit.md): a gap is an audit finding, not
    proof that it belongs to unresolved components.
Component: unit tests in the pipelines-test container (`just test`). Synthetic data only.
Used by: pytest (testpaths in pipelines/pyproject.toml).
Uses: plumber.audit; scripts/smoke/fixtures/sources/plumber_fixtures/audit.py.
"""

import dataclasses
import json
from decimal import (
    MAX_EMAX,
    MIN_EMIN,
    Clamped,
    Context,
    Decimal,
    Inexact,
    Overflow,
    Rounded,
    Subnormal,
    Underflow,
    localcontext,
)

import pytest
from plumber_fixtures import audit as fx

from plumber.audit import (
    Aggregation,
    AuditInputError,
    ComparisonStatus,
    ComponentRollup,
    Coverage,
    MeasureContext,
    Reconciliation,
    RecordRef,
    ReportedValue,
    compare,
)
from plumber.audit.comparison import MAX_DIFFERENCE_DIGITS

CTX = MeasureContext("smoke_alpha", "synthetic", "event-001", "group-a", "full", "all_listed",
                     "widget_count", "count", "widget_count.v1", True)
TEAM = RecordRef("synthetic", "group-a.event-001", "v1")


def reported(value, ctx=CTX, agg=Aggregation.SUM):
    return ReportedValue(ctx, value, agg, TEAM)


def rollup(value, ctx=CTX, eligible=2, included=2, agg=Aggregation.SUM, **kwargs):
    return ComponentRollup(ctx, value, agg, eligible, included, **kwargs)


@pytest.mark.parametrize("name", list(fx.EXPECTED_COMPARISONS))
def test_synthetic_cases(name):
    row = compare(*fx.comparisons()[name]).as_dict()
    json.dumps(row)
    for key, value in fx.EXPECTED_COMPARISONS[name].items():
        assert row[key] == value, key


def test_legitimate_zero_is_compared_not_unknown():
    row = compare(reported(0), rollup(0))
    assert row.status is ComparisonStatus.COMPARED
    assert (row.difference, row.reconciliation) == (0, Reconciliation.AGREES)


@pytest.mark.parametrize("left,right,reasons", [
    (None, 0, ("reported_value_unknown",)),
    (0, None, ("rollup_value_unknown",)),
    (None, None, ("reported_value_unknown", "rollup_value_unknown")),
])
def test_null_is_unknown_never_zero(left, right, reasons):
    row = compare(reported(left), rollup(right))
    assert row.status is ComparisonStatus.UNKNOWN
    assert row.reasons == reasons
    assert row.difference is None and row.reconciliation is None
    assert (row.reported_value, row.rollup_value) == (left, right)


@pytest.mark.parametrize("field,value", [
    ("tenant", "smoke_beta"), ("provider", "other_provider"), ("event", "event-002"),
    ("group", "group-b"), ("period", "first_half"), ("observation_scope", "starters"),
    ("measure", "widget_total"), ("unit", "kilograms"), ("definition", "widget_count.v2"),
])
def test_every_context_field_must_match(field, value):
    other = dataclasses.replace(CTX, **{field: value})
    row = compare(reported(5), rollup(5, ctx=other))
    assert row.status is ComparisonStatus.NOT_COMPARABLE
    assert row.reasons == (f"{field}_mismatch",)
    assert row.context_differences == {field: [getattr(CTX, field), value]}
    assert row.difference is None


def test_sums_of_non_additive_measures_are_refused():
    rating = dataclasses.replace(CTX, measure="rating", unit="score", additive=False)
    row = compare(reported(Decimal("7.1"), ctx=rating), rollup(Decimal("7.1"), ctx=rating))
    assert row.reasons == ("sum_of_non_additive_measure",)
    # A declared non-sum aggregation is the caller's choice and can be compared.
    row = compare(reported(Decimal("7.1"), ctx=rating, agg=Aggregation.MAX),
                  rollup(Decimal("7.1"), ctx=rating, agg=Aggregation.MAX))
    assert row.status is ComparisonStatus.COMPARED


def test_aggregation_must_be_declared_and_match():
    assert compare(reported(5, agg=None), rollup(5)).reasons == ("aggregation_undeclared",)
    assert compare(reported(5, agg=Aggregation.MAX), rollup(5)).reasons == (
        "aggregation_mismatch",)


def test_incomplete_coverage_never_claims_agreement():
    row = compare(reported(10), rollup(10, eligible=3, included=2, missing_value_components=1))
    assert row.status is ComparisonStatus.COMPARED
    assert row.difference == 0
    assert (row.coverage, row.reconciliation) == (Coverage.INCOMPLETE, Reconciliation.INCOMPLETE)


def test_unknown_eligible_count_is_unknown_coverage():
    row = compare(reported(10), rollup(10, eligible=None, included=2))
    assert (row.coverage, row.reconciliation) == (Coverage.UNKNOWN, Reconciliation.INCOMPLETE)


def test_unresolved_contribution_is_shown_but_never_used():
    row = compare(reported(450), rollup(430, eligible=4, included=3,
                                        unresolved_identity_components=1, unresolved_value=20))
    assert row.rollup_value == 430  # not 450
    assert row.difference == 20  # reported - rollup; not "explained" by the 20 unresolved
    assert row.unresolved_value == 20
    assert row.reconciliation is Reconciliation.INCOMPLETE


def test_signed_difference_and_exact_decimals():
    row = compare(reported(Decimal("1.10")), rollup(Decimal("2.35")))
    assert row.difference == "-1.25"
    assert compare(reported(3), rollup(5)).difference == -2


# --- exact differences, independent of the ambient decimal context ---------------------------

# A reference context wide enough for every case below: what an exact subtraction gives.
WIDE = Context(prec=2000, Emax=MAX_EMAX, Emin=MIN_EMIN)


def _same(text, expected):
    """Same value AND same representation (exponent, sign of zero)."""
    return Decimal(text).compare_total(expected) == 0


def test_long_decimal_difference_is_not_rounded_to_28_digits():
    big = Decimal("1234567890123456789012345678.12345")
    assert compare(reported(big), rollup(Decimal("0"))).difference == str(big)
    assert compare(reported(big), rollup(0)).difference == str(big)
    row = compare(reported(big), rollup(Decimal("0.00001")))
    assert row.difference == "1234567890123456789012345678.12344"
    assert row.reconciliation is Reconciliation.DIFFERS


@pytest.mark.parametrize("left,right,expected", [
    (10**40, Decimal("0.01"), "9" * 40 + ".99"),
    (Decimal("0.01"), 10**40, "-" + "9" * 40 + ".99"),
    (5, Decimal("0.00"), "5.00"),
    (Decimal("-0.5"), -1, "0.5"),
    (10**40 + 1, 10**40, 1),  # two ints stay an int
    (-(10**60), 10**60, -2 * 10**60),
])
def test_mixed_int_and_decimal_differences_are_exact(left, right, expected):
    assert compare(reported(left), rollup(right)).difference == expected


@pytest.mark.parametrize("left,right", [
    # signs and cancellation
    ("1.10", "2.35"), ("-1.10", "2.35"), ("1.10", "-2.35"), ("-1.10", "-2.35"),
    ("1.000", "1"), ("100000000000000000000000000000.000000001",
                     "100000000000000000000000000000"),
    ("0", "0"), ("-0", "0"), ("0", "-0"), ("-0", "-0"), ("-0.00", "0E+3"),
    # exponent boundaries: far from 0, but close to each other
    ("1E+999999999", "1E+999999999"), ("3E+999999999", "1E+999999998"),
    ("1E-999999999", "2E-999999999"), ("0E+999999999", "1"), ("1", "0E-900"),
    ("1E+40", "1E-40"), ("1E+500", "1E-498"),
])
def test_decimal_differences_match_unrounded_subtraction(left, right):
    a, b = Decimal(left), Decimal(right)
    row = compare(reported(a), rollup(b))
    assert _same(row.difference, WIDE.subtract(a, b)), (left, right, row.difference)
    expected = Reconciliation.AGREES if a == b else Reconciliation.DIFFERS
    assert row.reconciliation is expected


def test_difference_ignores_a_hostile_ambient_context():
    hostile = Context(prec=2, Emax=5, Emin=-5, capitals=0,
                      traps=[Inexact, Rounded, Overflow, Underflow, Subnormal, Clamped])
    with localcontext(hostile):
        exact = compare(reported(Decimal("1.2345")), rollup(Decimal("0.0001"))).difference
        long = compare(reported(Decimal("1234567890123456789012345678.12345")),
                       rollup(0)).difference
        large = compare(reported(Decimal("1E+10")), rollup(Decimal("0E+10"))).difference
        tiny = compare(reported(Decimal("1E-10")), rollup(0))
        ints = compare(reported(10**30), rollup(1)).difference
    assert exact == "1.2344"
    assert long == "1234567890123456789012345678.12345"
    assert large == "1E+10"  # no Overflow, and `E` even with capitals=0
    assert tiny.difference == "1E-10"  # not flushed to 0 (which would claim agreement)
    assert tiny.reconciliation is Reconciliation.DIFFERS
    assert ints == 10**30 - 1


def test_decimal_output_does_not_depend_on_ambient_capitals():
    with localcontext(Context(capitals=0)):
        row = compare(reported(Decimal("1E+5")), rollup(Decimal("2E+5")))
    assert (row.reported_value, row.rollup_value, row.difference) == ("1E+5", "2E+5", "-1E+5")


def test_difference_too_wide_to_hold_exactly_is_refused_not_rounded():
    assert MAX_DIFFERENCE_DIGITS == 1000
    compare(reported(Decimal("1E+500")), rollup(Decimal("1E-498")))  # span 1000: allowed
    with pytest.raises(AuditInputError):
        compare(reported(Decimal("1E+500")), rollup(Decimal("1E-499")))
    with pytest.raises(AuditInputError):
        compare(reported(Decimal("1E+999999999")), rollup(Decimal("1E-999999999")))
    with pytest.raises(AuditInputError):
        compare(reported(10**1000), rollup(Decimal("0.1")))
    # Two ints are always exact, whatever their size.
    assert compare(reported(10**1000), rollup(1)).difference == 10**1000 - 1


# --- whole-string identifiers ----------------------------------------------------------------


@pytest.mark.parametrize("bad", ["\n", "\r\n", " ", "\t"])
@pytest.mark.parametrize("field", ["tenant", "provider", "event", "group", "period",
                                   "observation_scope", "measure", "unit", "definition"])
def test_context_identifiers_reject_any_whitespace(field, bad):
    good = getattr(CTX, field)
    for value in (good + bad, bad + good, good[:1] + bad + good[1:]):
        with pytest.raises(AuditInputError):
            dataclasses.replace(CTX, **{field: value})


@pytest.mark.parametrize("make", [
    lambda: ReportedValue(CTX, 1, Aggregation.SUM, TEAM, raw_state="null\n"),
    lambda: rollup(1, rule_id="syn.sum_rollup\n"),
    lambda: rollup(1, rule_id="syn.sum_rollup", rule_version="1\r\n"),
])
def test_value_and_rollup_identifiers_reject_trailing_newlines(make):
    with pytest.raises(AuditInputError):
        make()


@pytest.mark.parametrize("tenant", ["ab", "a" + "b" * 30])
def test_context_tenant_length_boundaries_are_accepted(tenant):
    assert dataclasses.replace(CTX, tenant=tenant).tenant == tenant


@pytest.mark.parametrize("tenant", ["a", "a" + "b" * 31, "pg_tenant", "smoke_alpha\n"])
def test_context_tenant_outside_the_platform_rule_is_refused(tenant):
    with pytest.raises(AuditInputError):
        dataclasses.replace(CTX, tenant=tenant)


def test_lineage_is_kept():
    parts = (RecordRef("synthetic", "obs-1", "v1"), RecordRef("synthetic", "obs-2", "v1"))
    row = compare(reported(5), rollup(5, rule_id="syn.sum_rollup", rule_version="1",
                                      components=parts))
    assert row.reported_source == "synthetic:group-a.event-001@v1"
    assert row.rollup_rule == "syn.sum_rollup@1"
    assert row.rollup_components == ("synthetic:obs-1@v1", "synthetic:obs-2@v1")


@pytest.mark.parametrize("make", [
    lambda: reported(1.5),
    lambda: reported(True),
    lambda: reported(Decimal("NaN")),
    lambda: reported(1, agg="avg"),
    lambda: rollup(1, agg="avg"),
    lambda: rollup(1, eligible=2, included=2, missing_value_components=1),
    lambda: rollup(1, eligible=2, included=-1),
    lambda: rollup(1, unresolved_value=3),
    lambda: rollup(1, components=(RecordRef("synthetic", "obs-1"),)),
    lambda: dataclasses.replace(CTX, additive="yes"),
    lambda: dataclasses.replace(CTX, tenant="Not A Tenant"),
])
def test_rejects_invalid_inputs(make):
    with pytest.raises(AuditInputError):
        make()


def test_compare_requires_the_contract_types():
    with pytest.raises(AuditInputError):
        compare({"value": 1}, rollup(1))
