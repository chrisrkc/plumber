"""Cutoff-qualified form membership, independent of any Silver physical schema.

Select N completed fixtures first, retain held/missing measurements inside that
membership, and expose reconstructed evidence explicitly. No model is fitted here.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal


def _aware(value: datetime) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("An unambiguous timezone-aware timestamp is required")


def _instant(value: datetime) -> datetime:
    # Same-zone datetime comparison ignores fold during a repeated DST hour.
    return value.astimezone(UTC)


@dataclass(frozen=True)
class FormObservation:
    fixture_key: str
    team_key: str
    competition_key: str
    season_key: str
    kickoff: datetime
    completed_at: datetime | None
    evidence_available_at: datetime | None
    regular_season: bool
    measurement_use: Literal["usable", "held", "missing"]

    def __post_init__(self) -> None:
        if not all(isinstance(key, str) and key for key in (
            self.fixture_key, self.team_key, self.competition_key, self.season_key,
        )):
            raise ValueError("Source-qualified identities are required")
        _aware(self.kickoff)
        if self.completed_at is not None:
            _aware(self.completed_at)
            if _instant(self.completed_at) <= _instant(self.kickoff):
                raise ValueError("Completion must follow kickoff")
        if self.evidence_available_at is not None:
            _aware(self.evidence_available_at)
            if self.completed_at is not None and _instant(self.evidence_available_at) < _instant(self.completed_at):
                raise ValueError("Completed-fixture evidence cannot predate completion")
        if type(self.regular_season) is not bool:
            raise ValueError("Regular-season eligibility must be established")
        if self.measurement_use not in ("usable", "held", "missing"):
            raise ValueError("Unknown measurement-use state")


@dataclass(frozen=True)
class FormMember:
    observation: FormObservation
    availability: Literal["point_in_time", "reconstructed"]


@dataclass(frozen=True)
class FormWindow:
    requested_count: int
    members: tuple[FormMember, ...]
    excluded: tuple[tuple[str, str], ...]
    current_season_count: int
    prior_season_count: int
    membership_version: str = "form-membership@1"

    @property
    def available_count(self) -> int:
        return len(self.members)

    @property
    def usable_count(self) -> int:
        return sum(member.observation.measurement_use == "usable" for member in self.members)

    @property
    def reconstructed(self) -> bool:
        return any(member.availability == "reconstructed" for member in self.members)


def select_form_window(
    observations: tuple[FormObservation, ...], *, team_key: str,
    competition_key: str, target_fixture_key: str, target_season_key: str,
    target_kickoff: datetime, cutoff: datetime, count: int,
    current_season_only: bool = False, allow_reconstructed: bool = False,
) -> FormWindow:
    """Return newest-first membership with deterministic source-qualified key ties.

    The completion and availability timestamps must precede the cutoff strictly.
    Unknown/late availability is excluded unless reconstructed analysis is explicitly
    requested. Reconstructed membership cannot be presented as a recorded forecast.
    The caller must provide one version per fixture from a declared input snapshot.
    """
    _aware(target_kickoff)
    _aware(cutoff)
    if _instant(cutoff) >= _instant(target_kickoff):
        raise ValueError("Prediction cutoff must precede target kickoff")
    if type(count) is not int or count < 1:
        raise ValueError("A positive window length is required")
    if type(current_season_only) is not bool or type(allow_reconstructed) is not bool:
        raise ValueError("Explicit boolean window policies are required")
    if not all(isinstance(key, str) and key for key in (
        team_key, competition_key, target_fixture_key, target_season_key,
    )):
        raise ValueError("Target identities are required")
    seen: set[str] = set()
    candidates: list[FormMember] = []
    excluded: list[tuple[str, str]] = []
    for row in observations:
        if row.fixture_key in seen:
            raise ValueError("Duplicate fixture versions require upstream resolution")
        seen.add(row.fixture_key)
        reason = None
        if row.fixture_key == target_fixture_key:
            reason = "target_fixture"
        elif row.team_key != team_key or row.competition_key != competition_key:
            reason = "outside_scope"
        elif not row.regular_season:
            reason = "not_regular_season"
        elif current_season_only and row.season_key != target_season_key:
            reason = "outside_current_season"
        elif _instant(row.kickoff) >= _instant(cutoff) or row.completed_at is None or _instant(row.completed_at) >= _instant(cutoff):
            reason = "not_completed_before_cutoff"
        if reason:
            excluded.append((row.fixture_key, reason))
            continue
        known = row.evidence_available_at is not None and _instant(row.evidence_available_at) < _instant(cutoff)
        if not known and not allow_reconstructed:
            excluded.append((row.fixture_key, "availability_not_established_before_cutoff"))
            continue
        candidates.append(FormMember(row, "point_in_time" if known else "reconstructed"))
    # Two stable sorts avoid host timestamp conversions and keep tie policy explicit.
    candidates.sort(key=lambda member: member.observation.fixture_key)
    candidates.sort(key=lambda member: _instant(member.observation.kickoff), reverse=True)
    members = tuple(candidates[:count])
    excluded.extend((m.observation.fixture_key, "outside_requested_window") for m in candidates[count:])
    current = sum(m.observation.season_key == target_season_key for m in members)
    return FormWindow(count, members, tuple(sorted(excluded)), current, len(members) - current)
