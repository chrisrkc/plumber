"""Audit evidence and impact summaries: who is affected, out of how many, at which grain.

What: typed input contracts for audit evidence (AuditScope, RecordRef, AuditRule, Provenance,
    AuditEntry), for denominators (Population, RuleCoverage), and AuditSet, which validates
    them together and returns table-shaped rows:
      - rule_impact():      one row per scope x rule x resolution: distinct affected records,
                            population, impact %, eligible/evaluated/not-evaluable counts,
                            evaluation coverage and affected-of-evaluated %.
      - dataset_impact():   one row per scope x resolution: the DISTINCT UNION of records
                            affected by the selected rules over the population.
      - affected_records(): one lineage row per affected record x rule x resolution (entry ids,
                            versions, evidence references, validation runs).
    Rows are frozen dataclasses with as_dict() (JSON-compatible); nothing is written anywhere.
Why: the agreed audit requirement (docs/contracts/audit.md): impact is distinct affected
    records over an explicit population at one declared grain; overlapping rules are unioned,
    never summed; repeated entries never multiply impact; current (open) and historical
    (resolved) stay apart; zero or unknown denominators give a null rate with a status, never
    a false 0%; impossible inputs are refused rather than turned into invalid rates.
    Different tenants, datasets, grains, snapshots and segments are different scopes and are
    never pooled. No severity or quality threshold is applied: a row describes prevalence,
    and an entry is not presumed to be an error (inferred values and source changes are
    informational categories).
Component: library code in the plumber package (plumber-pipelines image). Tenant-neutral: no
    source, tenant or dataset is named here, and importing it has no side effects.
Used by: plumber.audit (re-exports); pipelines/tests/test_audit_impact.py; the synthetic
    demonstration scripts/smoke/fixtures/sources/plumber_fixtures/audit.py (`just test`,
    `just smoke`).
Uses: the standard library; plumber.tenants.TENANT_ID_PATTERN (tenant ids follow the platform
    rule).
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Collection, Container, Iterable, Mapping
from dataclasses import dataclass, field, fields
from datetime import datetime
from enum import StrEnum
from fractions import Fraction
from typing import Any

from plumber.tenants import TENANT_ID_PATTERN

# Names that become columns or grouping keys (dataset, grain, source, segment keys, outcome,
# handling): lowercase slugs.
NAME_PATTERN = r"^[a-z][a-z0-9_]{0,62}$"
# Identifiers chosen by callers (rule ids, versions, snapshot ids, run ids, entry ids, record
# ids, evidence references): printable, no whitespace, short. References are identifiers, not
# payloads; the length cap keeps raw provider data from being smuggled in as an "id".
REF_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.:/@#=+\-]{0,255}$"

_TENANT = re.compile(TENANT_ID_PATTERN)
_NAME = re.compile(NAME_PATTERN)
_REF = re.compile(REF_PATTERN)
# Validation uses fullmatch, never match: `$` also matches before a final "\n", so with
# match() "row_1\n" would pass as an identifier.


class AuditInputError(ValueError):
    """Audit inputs are invalid or contradict each other (no rate is produced from them)."""


class AuditCategory(StrEnum):
    """The agreed broad audit categories. Detailed category names and rule inventories belong
    to the Phase 2 contract; a rule carries its own id and version for that detail."""

    IDENTITY_LINK = "identity_link"  # identity or link ambiguity
    MISSINGNESS = "missingness"  # missing or unavailable values or records
    RECONCILIATION = "reconciliation"  # comparable values disagree / cannot be reconciled
    INFERRED_VALUE = "inferred_value"  # a value was inferred (informational, not an error)
    REPRESENTATION = "representation"  # representation warning (e.g. identical entries)
    SOURCE_CHANGE = "source_change"  # source or link change (informational)


class Resolution(StrEnum):
    """Current (open) entries and historical (resolved) entries are summarised separately."""

    OPEN = "open"
    RESOLVED = "resolved"


class RateStatus(StrEnum):
    """Why a percentage is or isn't there. Only COMPUTED rows carry a number."""

    COMPUTED = "computed"
    ZERO_DENOMINATOR = "zero_denominator"  # nothing in the denominator: not applicable, not 0%
    UNKNOWN_DENOMINATOR = "unknown_denominator"  # the denominator was not supplied
    NOT_APPLICABLE = "not_applicable"  # the measure does not apply to this row
    NO_RULES = "no_rules"  # dataset impact with no selected rule in this scope


def _tenant(value: Any, what: str) -> str:
    """The platform tenant id rule (TENANT_ID_PATTERN, not starting with pg_), whole string."""
    if not isinstance(value, str) or not _TENANT.fullmatch(value) or value.startswith("pg_"):
        raise AuditInputError(f"{what} is not a valid tenant id")
    return value


def _name(value: Any, what: str) -> str:
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise AuditInputError(f"{what} must match {NAME_PATTERN}")
    return value


def _ref(value: Any, what: str) -> str:
    if not isinstance(value, str) or not _REF.fullmatch(value):
        raise AuditInputError(f"{what} must match {REF_PATTERN}")
    return value


def _count(value: Any, what: str, *, optional: bool = False) -> int | None:
    if value is None and optional:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise AuditInputError(f"{what} must be a non-negative integer")
    return value


def _aware(value: Any, what: str, *, optional: bool = False) -> datetime | None:
    if value is None and optional:
        return None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise AuditInputError(f"{what} must be a timezone-aware datetime")
    return value


def _rate(numerator: int, denominator: int | None) -> tuple[float | None, RateStatus]:
    """100 x numerator / denominator, or a null rate with the reason."""
    if denominator is None:
        return None, RateStatus.UNKNOWN_DENOMINATOR
    if denominator == 0:
        return None, RateStatus.ZERO_DENOMINATOR
    return float(Fraction(100 * numerator, denominator)), RateStatus.COMPUTED


def _jsonable(value: Any) -> Any:
    if isinstance(value, StrEnum):
        return value.value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, frozenset, set)):
        return [_jsonable(v) for v in value]
    return value


class _Row:
    """Mixin for output rows: as_dict() gives JSON-compatible values (enums as strings,
    datetimes as ISO 8601, tuples as lists)."""

    def as_dict(self) -> dict[str, Any]:
        return {f.name: _jsonable(getattr(self, f.name)) for f in fields(self)}  # type: ignore[arg-type]


# --- inputs ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class AuditScope:
    """What a summary is about: one tenant, one dataset at one explicit record grain, one
    selected snapshot or as-of point, optionally one segment (e.g. league and season for a
    drill-down). Two scopes that differ in any field are never pooled.

    grain names what one record is (e.g. a player observation row, a distinct person, a
    fixture, an event observation); records of different grains are not interchangeable.
    as_of identifies the selected snapshot/as-of scope (a snapshot id or an ISO timestamp);
    it is not a source-check, load or query time (see Population.source_last_checked).
    """

    tenant: str
    dataset: str
    grain: str
    as_of: str
    segment: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        _tenant(self.tenant, "scope tenant")
        _name(self.dataset, "scope dataset")
        _name(self.grain, "scope grain")
        _ref(self.as_of, "scope as_of")
        items = self.segment.items() if isinstance(self.segment, Mapping) else self.segment
        segment = []
        for item in items:
            if not isinstance(item, tuple) or len(item) != 2:
                raise AuditInputError("scope segment must be key/value pairs")
            segment.append((_name(item[0], "segment key"), _ref(item[1], "segment value")))
        keys = [k for k, _ in segment]
        if len(set(keys)) != len(keys):
            raise AuditInputError("scope segment repeats a key")
        object.__setattr__(self, "segment", tuple(sorted(segment)))

    def columns(self) -> dict[str, Any]:
        return {"tenant": self.tenant, "dataset": self.dataset, "grain": self.grain,
                "as_of": self.as_of, "segment": dict(self.segment)}


@dataclass(frozen=True)
class RecordRef:
    """A source-qualified reference to one record at the scope's grain: the source name, the
    record's identifier and, optionally, the source version it was evaluated at (payload hash,
    version number...). An identifier, never a payload.

    Distinct counting uses (source, record_id); the version is lineage. Within one scope an
    open record has one current version, so conflicting versions there are refused."""

    source: str
    record_id: str
    version: str | None = None

    def __post_init__(self) -> None:
        _name(self.source, "record source")
        _ref(self.record_id, "record id")
        if self.version is not None:
            _ref(self.version, "record version")

    @property
    def key(self) -> tuple[str, str]:
        return (self.source, self.record_id)

    def __str__(self) -> str:
        base = f"{self.source}:{self.record_id}"
        return base if self.version is None else f"{base}@{self.version}"


@dataclass(frozen=True)
class AuditRule:
    """A rule and the version that produced an entry; the category is part of the rule."""

    rule_id: str
    version: str
    category: AuditCategory

    def __post_init__(self) -> None:
        _ref(self.rule_id, "rule id")
        _ref(self.version, "rule version")
        try:
            object.__setattr__(self, "category", AuditCategory(self.category))
        except ValueError:
            raise AuditInputError("rule category is not an AuditCategory") from None

    @property
    def key(self) -> tuple[str, str]:
        return (self.rule_id, self.version)

    def __str__(self) -> str:
        return f"{self.rule_id}@{self.version}"


@dataclass(frozen=True)
class Provenance:
    """Which validation run produced an entry, and when the rule ran. validated_at is the
    validation time, not the source's last check, a load/replay time or a query time."""

    run_id: str
    validated_at: datetime

    def __post_init__(self) -> None:
        _ref(self.run_id, "provenance run_id")
        _aware(self.validated_at, "provenance validated_at")


@dataclass(frozen=True)
class AuditEntry:
    """One audit finding about one record, as supplied by the rule that produced it.

    outcome and handling are caller-supplied slugs (e.g. outcome `flagged`, `inferred`,
    `held_for_review`; handling `retained`, `excluded_from_metric`); this module does not
    interpret them or attach a severity. evidence_ref points at detailed evidence elsewhere.
    """

    entry_id: str
    scope: AuditScope
    rule: AuditRule
    record: RecordRef
    outcome: str
    handling: str
    resolution: Resolution
    provenance: Provenance
    evidence_ref: str | None = None

    def __post_init__(self) -> None:
        _ref(self.entry_id, "entry id")
        for value, kind, what in ((self.scope, AuditScope, "scope"), (self.rule, AuditRule, "rule"),
                                  (self.record, RecordRef, "record"),
                                  (self.provenance, Provenance, "provenance")):
            if not isinstance(value, kind):
                raise AuditInputError(f"entry {what} must be a {kind.__name__}")
        _name(self.outcome, "entry outcome")
        _name(self.handling, "entry handling")
        try:
            object.__setattr__(self, "resolution", Resolution(self.resolution))
        except ValueError:
            raise AuditInputError("entry resolution must be open or resolved") from None
        if self.evidence_ref is not None:
            _ref(self.evidence_ref, "entry evidence_ref")


@dataclass(frozen=True)
class Population:
    """The denominator of one scope: how many records of the scope's grain exist there.

    records is required (a count, so huge populations are never materialised). members is
    optional: any container answering `(source, record_id) in members` (a set, or an object
    backed by an index or query). When given, every affected record (open or resolved) is
    checked against it; when not, only counts are checked unless a rule's coverage supplies
    eligible_members, and rows say which (membership_checked).
    source_last_checked is the last successful source check applicable to this population,
    if known; it is passed through to rows and never derived from validation or query times.
    """

    scope: AuditScope
    records: int
    members: Container[tuple[str, str]] | None = field(default=None, compare=False, repr=False)
    source_last_checked: datetime | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.scope, AuditScope):
            raise AuditInputError("population scope must be an AuditScope")
        _count(self.records, "population records")
        _aware(self.source_last_checked, "population source_last_checked", optional=True)


@dataclass(frozen=True)
class RuleCoverage:
    """Which part of a scope's population a rule applies to and actually evaluated.

    eligible: records the rule applies to. evaluated: eligible records the rule evaluated.
    not_evaluable: eligible records it could not evaluate (e.g. a required input missing).
    Any count may be None (unknown); the rest of eligible is "unknown evaluation state".
    Optional member containers work as for Population: eligible_members checks every affected
    record of this rule (open or resolved) and sets membership_checked for this rule;
    evaluated_members checks open records only and does not set the flag. A rule without a
    RuleCoverage still gets rows, with unknown eligible/evaluated denominators.
    """

    scope: AuditScope
    rule: AuditRule
    eligible: int | None
    evaluated: int | None
    not_evaluable: int | None = None
    eligible_members: Container[tuple[str, str]] | None = field(
        default=None, compare=False, repr=False)
    evaluated_members: Container[tuple[str, str]] | None = field(
        default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.scope, AuditScope) or not isinstance(self.rule, AuditRule):
            raise AuditInputError("coverage needs an AuditScope and an AuditRule")
        eligible = _count(self.eligible, "coverage eligible", optional=True)
        evaluated = _count(self.evaluated, "coverage evaluated", optional=True)
        not_evaluable = _count(self.not_evaluable, "coverage not_evaluable", optional=True)
        if eligible is not None:
            if evaluated is not None and evaluated > eligible:
                raise AuditInputError(f"{self.rule}: evaluated exceeds eligible")
            if not_evaluable is not None and not_evaluable > eligible:
                raise AuditInputError(f"{self.rule}: not_evaluable exceeds eligible")
            if evaluated is not None and not_evaluable is not None \
                    and evaluated + not_evaluable > eligible:
                raise AuditInputError(f"{self.rule}: evaluated + not_evaluable exceeds eligible")


# --- outputs ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class RuleImpactRow(_Row):
    """One rule's impact in one scope for one resolution state (table-shaped)."""

    tenant: str
    dataset: str
    grain: str
    as_of: str
    segment: dict[str, str]
    rule_id: str
    rule_version: str
    category: AuditCategory
    resolution: Resolution
    audit_entries: int  # entries, which can exceed affected_records
    affected_records: int  # distinct records
    population_records: int
    impact_pct: float | None  # 100 x affected / population
    impact_status: RateStatus
    coverage_declared: bool
    eligible_records: int | None
    evaluated_records: int | None
    not_evaluable_records: int | None
    unknown_evaluation_records: int | None  # eligible, neither evaluated nor not-evaluable
    evaluation_coverage_pct: float | None  # 100 x evaluated / eligible
    evaluation_coverage_status: RateStatus
    affected_of_evaluated_pct: float | None  # 100 x affected / evaluated (open rows only)
    affected_of_evaluated_status: RateStatus
    outcomes: tuple[str, ...]
    handlings: tuple[str, ...]
    validation_runs: tuple[str, ...]
    first_validated_at: datetime | None
    last_validated_at: datetime | None
    source_last_checked: datetime | None
    # True if the population has members or this rule's coverage has eligible_members.
    membership_checked: bool


@dataclass(frozen=True)
class DatasetImpactRow(_Row):
    """Overall impact of the selected rules in one scope for one resolution state: the distinct
    union of affected records. rule_affected_total is the sum of per-rule distinct counts
    (overlaps counted twice) and is shown only to make the overlap visible; it is not impact."""

    tenant: str
    dataset: str
    grain: str
    as_of: str
    segment: dict[str, str]
    resolution: Resolution
    rules: tuple[str, ...]  # selected rules evaluated in this scope ("id@version")
    rules_not_in_scope: tuple[str, ...]  # explicitly selected, but no entry or coverage here
    rules_with_partial_or_unknown_coverage: tuple[str, ...]
    audit_entries: int
    affected_records: int  # distinct union
    rule_affected_total: int
    records_with_multiple_rules: int
    population_records: int
    impact_pct: float | None
    impact_status: RateStatus
    source_last_checked: datetime | None
    # True only if the population has members or EVERY rule in `rules` has eligible_members:
    # a union that can contain a record checked by counts alone is never marked checked.
    membership_checked: bool


@dataclass(frozen=True)
class AffectedRecordRow(_Row):
    """Lineage for one affected record under one rule and resolution state."""

    tenant: str
    dataset: str
    grain: str
    as_of: str
    segment: dict[str, str]
    rule_id: str
    rule_version: str
    category: AuditCategory
    resolution: Resolution
    source: str
    record_id: str
    versions: tuple[str, ...]
    entry_ids: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    outcomes: tuple[str, ...]
    handlings: tuple[str, ...]
    validation_runs: tuple[str, ...]
    first_validated_at: datetime
    last_validated_at: datetime


# --- the set ---------------------------------------------------------------------------------

_RuleKey = tuple[str, str]
_Group = tuple[AuditScope, _RuleKey, Resolution]


class AuditSet:
    """Audit entries plus their denominators, validated together.

    Every scope used by an entry or a coverage needs exactly one Population. Raises
    AuditInputError when inputs are impossible: duplicate entry ids, populations or coverages;
    one rule id/version with two categories; an open record at two versions in one scope;
    more distinct affected records than the population, the eligible or (for open entries)
    the evaluated records; an affected record outside a supplied member container; or eligible
    records exceeding the population.
    """

    def __init__(self, entries: Iterable[AuditEntry], populations: Iterable[Population],
                 coverage: Iterable[RuleCoverage] = ()) -> None:
        self._populations: dict[AuditScope, Population] = {}
        for population in populations:
            if not isinstance(population, Population):
                raise AuditInputError("populations must be Population objects")
            if population.scope in self._populations:
                raise AuditInputError("two populations for one scope")
            self._populations[population.scope] = population

        self._rules: dict[_RuleKey, AuditRule] = {}
        self._coverage: dict[tuple[AuditScope, _RuleKey], RuleCoverage] = {}
        for cov in coverage:
            if not isinstance(cov, RuleCoverage):
                raise AuditInputError("coverage must be RuleCoverage objects")
            self._rule(cov.rule)
            key = (cov.scope, cov.rule.key)
            if key in self._coverage:
                raise AuditInputError(f"{cov.rule}: two coverages for one scope")
            population = self._population(cov.scope)
            if cov.eligible is not None and cov.eligible > population.records:
                raise AuditInputError(f"{cov.rule}: eligible exceeds the population")
            for count, what in ((cov.evaluated, "evaluated"), (cov.not_evaluable, "not_evaluable")):
                if count is not None and count > population.records:
                    raise AuditInputError(f"{cov.rule}: {what} exceeds the population")
            self._coverage[key] = cov

        self._entries: list[AuditEntry] = []
        self._groups: dict[_Group, list[AuditEntry]] = defaultdict(list)
        seen_ids: set[str] = set()
        open_versions: dict[tuple[AuditScope, tuple[str, str]], str] = {}
        for entry in entries:
            if not isinstance(entry, AuditEntry):
                raise AuditInputError("entries must be AuditEntry objects")
            if entry.entry_id in seen_ids:
                raise AuditInputError(f"duplicate audit entry id {entry.entry_id}")
            seen_ids.add(entry.entry_id)
            self._rule(entry.rule)
            population = self._population(entry.scope)
            key = entry.record.key
            if population.members is not None and key not in population.members:
                raise AuditInputError(
                    f"{entry.rule}: affected record {entry.record} is outside its population")
            cov = self._coverage.get((entry.scope, entry.rule.key))
            if cov is not None:
                if cov.eligible_members is not None and key not in cov.eligible_members:
                    raise AuditInputError(
                        f"{entry.rule}: affected record {entry.record} is not eligible")
                if entry.resolution is Resolution.OPEN and cov.evaluated_members is not None \
                        and key not in cov.evaluated_members:
                    raise AuditInputError(
                        f"{entry.rule}: open record {entry.record} was not evaluated")
            if entry.resolution is Resolution.OPEN and entry.record.version is not None:
                known = open_versions.setdefault((entry.scope, key), entry.record.version)
                if known != entry.record.version:
                    raise AuditInputError(
                        f"record {entry.record.source}:{entry.record.record_id} is open at two "
                        "versions in one scope")
            self._entries.append(entry)
            self._groups[(entry.scope, entry.rule.key, entry.resolution)].append(entry)

        for (scope, rule_key, resolution), group in self._groups.items():
            affected = len({e.record.key for e in group})
            rule = f"{rule_key[0]}@{rule_key[1]}"
            if affected > self._populations[scope].records:
                raise AuditInputError(f"{rule}: more affected records than the population")
            cov = self._coverage.get((scope, rule_key))
            if cov is not None and cov.eligible is not None and affected > cov.eligible:
                raise AuditInputError(f"{rule}: more affected records than eligible records")
            if resolution is Resolution.OPEN and cov is not None and cov.evaluated is not None \
                    and affected > cov.evaluated:
                raise AuditInputError(f"{rule}: more open affected records than evaluated records")
        for scope, population in self._populations.items():
            for resolution in Resolution:
                union = {e.record.key for e in self._entries
                         if e.scope == scope and e.resolution is resolution}
                if len(union) > population.records:
                    raise AuditInputError("more affected records than the population")

    def _rule(self, rule: AuditRule) -> None:
        known = self._rules.setdefault(rule.key, rule)
        if known.category is not rule.category:
            raise AuditInputError(f"{rule}: one rule version with two categories")

    def _population(self, scope: AuditScope) -> Population:
        try:
            return self._populations[scope]
        except KeyError:
            raise AuditInputError("no population supplied for a scope in use") from None

    def _membership_checked(self, scope: AuditScope, rule_keys: Collection[_RuleKey]) -> bool:
        """True only when every record the row can count, for every given rule and either
        resolution, is checked against a supplied member container: the scope's population
        members, or else each rule's own eligible_members. One rule's container never vouches
        for another rule's records, and evaluated_members (checked for open entries only) do
        not set the flag. No rules and no population members: False (nothing was checked)."""
        if self._populations[scope].members is not None:
            return True
        return bool(rule_keys) and all(
            (c := self._coverage.get((scope, k))) is not None and c.eligible_members is not None
            for k in rule_keys)

    def _scope_rules(self, scope: AuditScope) -> set[_RuleKey]:
        return ({k for (s, k, _) in self._groups if s == scope}
                | {k for (s, k) in self._coverage if s == scope})

    @staticmethod
    def _sort_key(scope: AuditScope) -> tuple:
        return (scope.tenant, scope.dataset, scope.grain, scope.as_of, scope.segment)

    def rule_impact(self) -> list[RuleImpactRow]:
        """One row per scope x rule x resolution, for every rule with an entry or a coverage in
        that scope (a covered rule with no entry gives a legitimate 0 affected)."""
        rows = []
        for scope in sorted(self._populations, key=self._sort_key):
            population = self._populations[scope]
            for rule_key in sorted(self._scope_rules(scope)):
                rule = self._rules[rule_key]
                cov = self._coverage.get((scope, rule_key))
                for resolution in Resolution:
                    group = self._groups.get((scope, rule_key, resolution), [])
                    rows.append(self._rule_row(scope, population, rule, cov, resolution, group))
        return rows

    def _rule_row(self, scope: AuditScope, population: Population, rule: AuditRule,
                  cov: RuleCoverage | None, resolution: Resolution,
                  group: list[AuditEntry]) -> RuleImpactRow:
        affected = len({e.record.key for e in group})
        impact, impact_status = _rate(affected, population.records)
        eligible = cov.eligible if cov else None
        evaluated = cov.evaluated if cov else None
        not_evaluable = cov.not_evaluable if cov else None
        unknown = None
        if eligible is not None and evaluated is not None and not_evaluable is not None:
            unknown = eligible - evaluated - not_evaluable
        coverage_pct, coverage_status = (_rate(evaluated, eligible) if evaluated is not None
                                         else (None, RateStatus.UNKNOWN_DENOMINATOR))
        if resolution is Resolution.OPEN:
            of_evaluated, of_evaluated_status = _rate(affected, evaluated)
        else:
            # Resolved entries were found by earlier evaluations; the current evaluated count
            # is not their denominator.
            of_evaluated, of_evaluated_status = None, RateStatus.NOT_APPLICABLE
        times = [e.provenance.validated_at for e in group]
        return RuleImpactRow(
            **scope.columns(), rule_id=rule.rule_id, rule_version=rule.version,
            category=rule.category, resolution=resolution, audit_entries=len(group),
            affected_records=affected, population_records=population.records,
            impact_pct=impact, impact_status=impact_status, coverage_declared=cov is not None,
            eligible_records=eligible, evaluated_records=evaluated,
            not_evaluable_records=not_evaluable, unknown_evaluation_records=unknown,
            evaluation_coverage_pct=coverage_pct, evaluation_coverage_status=coverage_status,
            affected_of_evaluated_pct=of_evaluated,
            affected_of_evaluated_status=of_evaluated_status,
            outcomes=tuple(sorted({e.outcome for e in group})),
            handlings=tuple(sorted({e.handling for e in group})),
            validation_runs=tuple(sorted({e.provenance.run_id for e in group})),
            first_validated_at=min(times) if times else None,
            last_validated_at=max(times) if times else None,
            source_last_checked=population.source_last_checked,
            membership_checked=self._membership_checked(scope, [rule.key]),
        )

    def dataset_impact(self, rules: Iterable[tuple[str, str]] | None = None,
                       categories: Collection[AuditCategory | str] | None = None,
                       ) -> list[DatasetImpactRow]:
        """One row per scope x resolution: the distinct union of records affected by the
        selected rules. rules selects (rule_id, version) pairs, categories selects categories;
        both None means every rule in the scope. Scopes are never pooled: compare rows, don't
        add them."""
        selected = None if rules is None else {(str(r[0]), str(r[1])) for r in rules}
        wanted = None if categories is None else {AuditCategory(c) for c in categories}
        rows = []
        for scope in sorted(self._populations, key=self._sort_key):
            population = self._populations[scope]
            in_scope = self._scope_rules(scope)
            chosen = sorted(k for k in in_scope
                            if (selected is None or k in selected)
                            and (wanted is None or self._rules[k].category in wanted))
            missing = sorted(selected - in_scope) if selected is not None else []
            partial = []
            for k in chosen:
                cov = self._coverage.get((scope, k))
                if cov is None or cov.eligible is None or cov.evaluated is None \
                        or cov.evaluated < cov.eligible:
                    partial.append(k)
            for resolution in Resolution:
                per_rule = {k: {e.record.key for e in self._groups.get((scope, k, resolution), [])}
                            for k in chosen}
                counts: dict[tuple[str, str], int] = defaultdict(int)
                for keys in per_rule.values():
                    for key in keys:
                        counts[key] += 1
                union = len(counts)
                if chosen:
                    impact, status = _rate(union, population.records)
                else:
                    impact, status = None, RateStatus.NO_RULES
                rows.append(DatasetImpactRow(
                    **scope.columns(), resolution=resolution,
                    rules=tuple(f"{a}@{b}" for a, b in chosen),
                    rules_not_in_scope=tuple(f"{a}@{b}" for a, b in missing),
                    rules_with_partial_or_unknown_coverage=tuple(f"{a}@{b}" for a, b in partial),
                    audit_entries=sum(len(self._groups.get((scope, k, resolution), []))
                                      for k in chosen),
                    affected_records=union,
                    rule_affected_total=sum(len(v) for v in per_rule.values()),
                    records_with_multiple_rules=sum(1 for n in counts.values() if n > 1),
                    population_records=population.records, impact_pct=impact,
                    impact_status=status, source_last_checked=population.source_last_checked,
                    membership_checked=self._membership_checked(scope, chosen),
                ))
        return rows

    def affected_records(self, scope: AuditScope | None = None,
                         rule: tuple[str, str] | None = None,
                         resolution: Resolution | str | None = None) -> list[AffectedRecordRow]:
        """Lineage rows (the "link to detailed evidence"): one per record x rule x resolution,
        with every entry id, record version, evidence reference and validation run kept."""
        want = None if resolution is None else Resolution(resolution)
        rows = []
        for (s, rule_key, res), group in self._groups.items():
            if (scope is not None and s != scope) or (rule is not None and rule_key != tuple(rule)) \
                    or (want is not None and res is not want):
                continue
            by_record: dict[tuple[str, str], list[AuditEntry]] = defaultdict(list)
            for entry in group:
                by_record[entry.record.key].append(entry)
            r = self._rules[rule_key]
            for (source, record_id), items in by_record.items():
                times = [e.provenance.validated_at for e in items]
                rows.append(AffectedRecordRow(
                    **s.columns(), rule_id=r.rule_id, rule_version=r.version,
                    category=r.category, resolution=res, source=source, record_id=record_id,
                    versions=tuple(sorted({e.record.version for e in items
                                           if e.record.version is not None})),
                    entry_ids=tuple(sorted(e.entry_id for e in items)),
                    evidence_refs=tuple(sorted({e.evidence_ref for e in items
                                                if e.evidence_ref is not None})),
                    outcomes=tuple(sorted({e.outcome for e in items})),
                    handlings=tuple(sorted({e.handling for e in items})),
                    validation_runs=tuple(sorted({e.provenance.run_id for e in items})),
                    first_validated_at=min(times), last_validated_at=max(times),
                ))
        rows.sort(key=lambda r: (r.tenant, r.dataset, r.grain, r.as_of, sorted(r.segment.items()),
                                 r.rule_id, r.rule_version, r.resolution.value, r.source,
                                 r.record_id))
        return rows
