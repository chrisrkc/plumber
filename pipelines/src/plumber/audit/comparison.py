"""Side-by-side comparison of a reported group value with a caller-supplied component rollup.

What: MeasureContext (what a value measures, and where), ReportedValue (a value a source
    reports for a group, e.g. a team figure), ComponentRollup (the caller's aggregate of
    component values, e.g. identified players' figures, with its coverage and unresolved
    components) and compare(), which returns one table-shaped ComparisonRow: comparison
    status and reasons, the signed difference (reported minus rollup) only when computable,
    coverage, and the unresolved/identity metadata carried through.
Why: the agreed rollup requirement (docs/contracts/audit.md): compare only the same tenant,
    provider, event, group, period, observation scope, measure, unit and definition; a missing
    value is unknown, never 0; the caller declares the aggregation and sums of non-additive
    measures (percentages, ratings...) are refused; an equal total over incomplete coverage is
    not a validated reconciliation, and a gap is never attributed to unresolved components.
    This module computes no rollup, infers no identity and fills nothing.
Component: library code in the plumber package (plumber-pipelines image). Generic: "event" and
    "group" are whatever the caller compares (for football, a fixture and a team); no source
    is parsed here.
Used by: plumber.audit (re-exports); pipelines/tests/test_audit_comparison.py; the synthetic
    demonstration scripts/smoke/fixtures/sources/plumber_fixtures/audit.py.
Uses: the standard library; plumber.audit.impact (RecordRef, AuditInputError, row helpers).
"""

from __future__ import annotations

from dataclasses import dataclass, fields
from decimal import Decimal
from enum import StrEnum
from typing import Any

from plumber.audit.impact import (
    AuditInputError,
    RecordRef,
    _count,
    _name,
    _ref,
    _Row,
    _tenant,
)

Number = int | Decimal

# Context fields that must be equal on both sides, in the order reasons are reported.
CONTEXT_FIELDS = ("tenant", "provider", "event", "group", "period", "observation_scope",
                  "measure", "unit", "definition", "additive")


class Aggregation(StrEnum):
    """How component values combine into the group value, declared by the caller."""

    SUM = "sum"  # additive measures only
    MIN = "min"
    MAX = "max"


class ComparisonStatus(StrEnum):
    COMPARED = "compared"  # both values known and compatible: difference computed
    UNKNOWN = "unknown"  # compatible, but a value is unknown (null): no difference
    NOT_COMPARABLE = "not_comparable"  # incompatible context or aggregation: see reasons


class Coverage(StrEnum):
    COMPLETE = "complete"  # every eligible component is in the rollup
    INCOMPLETE = "incomplete"  # some eligible components are missing or unresolved
    UNKNOWN = "unknown"  # the number of eligible components is unknown


class Reconciliation(StrEnum):
    AGREES = "agrees"  # complete coverage, difference 0
    DIFFERS = "differs"  # complete coverage, difference not 0
    INCOMPLETE = "incomplete"  # coverage incomplete/unknown: no agreement or mismatch claimed


# The exact difference of two Decimals can need many digits (1E+500 - 1E-500 needs 1000).
# compare() refuses, rather than rounds, a difference whose digit span (highest digit of a
# non-zero value down to the smaller exponent, plus one carry digit) exceeds this; no real
# measure comes close, and it bounds the work done for absurd exponents.
MAX_DIFFERENCE_DIGITS = 1000


def _number(value: Any, what: str) -> Number | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        raise AuditInputError(f"{what} must be an int, a Decimal or None (unknown)")
    if isinstance(value, Decimal) and not value.is_finite():
        raise AuditInputError(f"{what} must be finite")
    return value


def _difference(left: Number, right: Number) -> Number:
    """left - right, exactly, independent of the ambient decimal context.

    Plain `-` on Decimals rounds to the thread's context precision (28 digits by default) and
    honours its traps and exponent limits, so the result would depend on the caller. Here the
    subtraction is done on integer coefficients aligned to the smaller exponent, and the
    Decimal is built from its (sign, digits, exponent) tuple, which is exact. Two ints give an
    int; anything else a Decimal with the exponent plain Decimal subtraction would pick at
    unlimited precision (e.g. 1.10 - 2.35 = -1.25, 5 - 0.00 = 5.00). Refuses, never rounds,
    a result needing more than MAX_DIFFERENCE_DIGITS digits."""
    if isinstance(left, int) and isinstance(right, int):
        return left - right
    a, b = Decimal(left), Decimal(right)  # exact for ints: no context involved
    ta, tb = a.as_tuple(), b.as_tuple()
    exponent = min(ta.exponent, tb.exponent)
    # Highest digit position of a non-zero operand (adjusted() is context-free).
    tops = [d.adjusted() for d in (a, b) if not d.is_zero()]
    span = (max(tops) - exponent + 2) if tops else 1  # +1 digit for a carry
    if span > MAX_DIFFERENCE_DIGITS:
        raise AuditInputError(
            f"the exact difference needs more than {MAX_DIFFERENCE_DIGITS} digits")

    def scaled(t: Any) -> int:
        coefficient = 0
        for digit in t.digits:
            coefficient = coefficient * 10 + digit
        if coefficient:  # a zero's exponent may be far away; scaling it is pointless
            coefficient *= 10 ** (t.exponent - exponent)
        return -coefficient if t.sign else coefficient

    result = scaled(ta) - scaled(tb)
    # An exact zero is negative only for (-0) - (+0), as in Decimal arithmetic.
    sign = 1 if result < 0 or (result == 0 and ta.sign == 1 and tb.sign == 0) else 0
    return Decimal((sign, tuple(int(c) for c in str(abs(result))), exponent))


def _out(value: Number | None) -> int | str | None:
    """JSON-compatible and exact: ints stay ints, Decimals become strings. str() of a Decimal
    takes the exponent letter's case from the ambient context (`capitals`); it is fixed to
    `E` so the output doesn't depend on the caller's context."""
    return str(value).replace("e", "E") if isinstance(value, Decimal) else value


@dataclass(frozen=True)
class MeasureContext:
    """What a value measures and where. Both sides of a comparison must match on every field.

    event and group are source-qualified identifiers of the compared occasion and group (for
    football: a fixture and a team); observation_scope names which observations count (e.g.
    starters and substitutes who played); definition identifies the measure's definition and
    version. additive says whether values may be summed (counts and amounts: yes;
    percentages, ratios, ratings and averages: no)."""

    tenant: str
    provider: str
    event: str
    group: str
    period: str
    observation_scope: str
    measure: str
    unit: str
    definition: str
    additive: bool

    def __post_init__(self) -> None:
        _tenant(self.tenant, "context tenant")
        _name(self.provider, "context provider")
        for name in ("event", "group", "period", "observation_scope", "measure", "unit",
                     "definition"):
            _ref(getattr(self, name), f"context {name}")
        if not isinstance(self.additive, bool):
            raise AuditInputError("context additive must be a bool")


@dataclass(frozen=True)
class ReportedValue:
    """A value reported for the group (e.g. a team figure). value None means unknown.
    component_aggregation declares how component values relate to it; None means no declared
    relationship, so it is not comparable with any rollup. raw_state keeps the source's own
    state (e.g. `null`, `absent`) for display."""

    context: MeasureContext
    value: Number | None
    component_aggregation: Aggregation | None
    source: RecordRef
    raw_state: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.context, MeasureContext) or not isinstance(self.source, RecordRef):
            raise AuditInputError("reported value needs a MeasureContext and a RecordRef")
        _number(self.value, "reported value")
        if self.component_aggregation is not None:
            try:
                object.__setattr__(self, "component_aggregation",
                                   Aggregation(self.component_aggregation))
            except ValueError:
                raise AuditInputError("component_aggregation must be an Aggregation") from None
        if self.raw_state is not None:
            _name(self.raw_state, "reported raw_state")


@dataclass(frozen=True)
class ComponentRollup:
    """The caller's aggregate of component values (e.g. identified players), already computed.

    value aggregates exactly included_components (valid identity, observed value); None means
    unknown. eligible_components counts every component that should contribute, including
    those with a missing value or an unresolved identity; None means unknown.
    included_components, missing_value_components and unresolved_identity_components are
    disjoint categories: the caller counts each eligible component in at most one of them (a
    component that is both unresolved and missing a value goes in one, never both). Their sum
    may not exceed eligible_components; any remainder is eligible components the caller
    put in none of the three. Overlapping categories are not supported, and the library cannot
    detect an overlap that stays within eligible_components.
    unresolved_value is an optional, separately labelled aggregate of unresolved components:
    it is shown, never added to value or used to explain a difference. rule_id/rule_version
    name the caller's rollup rule; components are lineage references."""

    context: MeasureContext
    value: Number | None
    aggregation: Aggregation
    eligible_components: int | None
    included_components: int
    missing_value_components: int = 0
    unresolved_identity_components: int = 0
    unresolved_value: Number | None = None
    rule_id: str | None = None
    rule_version: str | None = None
    components: tuple[RecordRef, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.context, MeasureContext):
            raise AuditInputError("rollup needs a MeasureContext")
        _number(self.value, "rollup value")
        _number(self.unresolved_value, "rollup unresolved_value")
        try:
            object.__setattr__(self, "aggregation", Aggregation(self.aggregation))
        except ValueError:
            raise AuditInputError("rollup aggregation must be an Aggregation") from None
        eligible = _count(self.eligible_components, "eligible_components", optional=True)
        parts = sum(_count(getattr(self, n), n) for n in (
            "included_components", "missing_value_components", "unresolved_identity_components"))
        if eligible is not None and parts > eligible:
            raise AuditInputError(
                "included + missing-value + unresolved components exceed eligible components")
        if self.unresolved_value is not None and self.unresolved_identity_components == 0:
            raise AuditInputError("unresolved_value given without unresolved components")
        for name in ("rule_id", "rule_version"):
            if getattr(self, name) is not None:
                _ref(getattr(self, name), f"rollup {name}")
        object.__setattr__(self, "components", tuple(self.components))
        if any(not isinstance(c, RecordRef) for c in self.components):
            raise AuditInputError("rollup components must be RecordRefs")
        if self.components and len(self.components) != self.included_components:
            raise AuditInputError("rollup lineage does not match included_components")


@dataclass(frozen=True)
class ComparisonRow(_Row):
    """One reported value beside one rollup (table-shaped). difference = reported - rollup,
    present only when status is `compared`. Context columns are the reported side's;
    context_differences lists any field where the rollup's differs."""

    tenant: str
    provider: str
    event: str
    group: str
    period: str
    observation_scope: str
    measure: str
    unit: str
    definition: str
    additive: bool
    status: ComparisonStatus
    reasons: tuple[str, ...]
    context_differences: dict[str, list[Any]]
    reported_value: int | str | None
    reported_raw_state: str | None
    rollup_value: int | str | None
    aggregation: Aggregation
    difference: int | str | None
    coverage: Coverage
    reconciliation: Reconciliation | None
    eligible_components: int | None
    included_components: int
    missing_value_components: int
    unresolved_identity_components: int
    unresolved_value: int | str | None  # separately labelled; never part of rollup_value
    reported_source: str
    rollup_rule: str | None
    rollup_components: tuple[str, ...]


def compare(reported: ReportedValue, rollup: ComponentRollup) -> ComparisonRow:
    """Compare a reported value with a rollup; never coerces a null, never fills a gap."""
    if not isinstance(reported, ReportedValue) or not isinstance(rollup, ComponentRollup):
        raise AuditInputError("compare() needs a ReportedValue and a ComponentRollup")
    left, right = reported.context, rollup.context
    reasons = []
    differences: dict[str, list[Any]] = {}
    for name in CONTEXT_FIELDS:
        a, b = getattr(left, name), getattr(right, name)
        if a != b:
            reasons.append(f"{name}_mismatch")
            differences[name] = [a, b]
    if rollup.aggregation is Aggregation.SUM and not (left.additive and right.additive):
        reasons.append("sum_of_non_additive_measure")
    if reported.component_aggregation is None:
        reasons.append("aggregation_undeclared")
    elif reported.component_aggregation is not rollup.aggregation:
        reasons.append("aggregation_mismatch")

    if rollup.eligible_components is None:
        coverage = Coverage.UNKNOWN
    elif rollup.included_components == rollup.eligible_components:
        coverage = Coverage.COMPLETE
    else:
        coverage = Coverage.INCOMPLETE

    difference = None
    reconciliation = None
    if reasons:
        status = ComparisonStatus.NOT_COMPARABLE
    elif reported.value is None or rollup.value is None:
        status = ComparisonStatus.UNKNOWN
        if reported.value is None:
            reasons.append("reported_value_unknown")
        if rollup.value is None:
            reasons.append("rollup_value_unknown")
    else:
        status = ComparisonStatus.COMPARED
        difference = _difference(reported.value, rollup.value)
        if coverage is not Coverage.COMPLETE:
            reconciliation = Reconciliation.INCOMPLETE
        elif difference == 0:
            reconciliation = Reconciliation.AGREES
        else:
            reconciliation = Reconciliation.DIFFERS

    rule = None
    if rollup.rule_id is not None:
        rule = rollup.rule_id if rollup.rule_version is None \
            else f"{rollup.rule_id}@{rollup.rule_version}"
    return ComparisonRow(
        **{f.name: getattr(left, f.name) for f in fields(left)},
        status=status, reasons=tuple(reasons), context_differences=differences,
        reported_value=_out(reported.value), reported_raw_state=reported.raw_state,
        rollup_value=_out(rollup.value), aggregation=rollup.aggregation,
        difference=_out(difference), coverage=coverage, reconciliation=reconciliation,
        eligible_components=rollup.eligible_components,
        included_components=rollup.included_components,
        missing_value_components=rollup.missing_value_components,
        unresolved_identity_components=rollup.unresolved_identity_components,
        unresolved_value=_out(rollup.unresolved_value), reported_source=str(reported.source),
        rollup_rule=rule, rollup_components=tuple(str(c) for c in rollup.components),
    )
