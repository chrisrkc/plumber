"""Wholly synthetic Phase 3 arithmetic and temporal-membership cases; never shipped."""

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo


PRICE_CASES = (
    ("0.3", "3.5", "1/20", True),
    ("0.3", "3.499999999999999999", "499999999999999997/10000000000000000000", False),
    ("0.3", "3.500000000000000001", "500000000000000003/10000000000000000000", True),
    ("0", "10", "-1", False),
    ("1", "2", "1", True),
    ("0.5", "2", "0", False),
    ("0.5", "2.1", "1/20", True),
)
INVALID_PRICES = (
    ("-0.1", "2"), ("1.1", "2"), ("NaN", "2"), ("sNaN", "2"),
    ("Infinity", "2"), ("0.5", "NaN"), ("0.5", "-Infinity"),
    ("0.5", "1"), ("0.5", "0"), ("0.5", "-2"),
    ("1E-19", "2"), ("0.5", "1E+19"),
)
VALID_VECTORS = (("0.5", "0.3", "0.2"), ("1", "0", "0"), ("0", "0", "1"))
INVALID_VECTORS = (("0.5", "0.3", "0.3"), ("0.5", "0.3", "0.199999999999999999"),
                   ("-0.1", "0.5", "0.6"), ("NaN", "0.5", "0.5"))

CUTOFF = datetime(2026, 8, 15, 12, tzinfo=UTC)
TARGET_KICKOFF = CUTOFF + timedelta(hours=2)
TARGET = dict(team_key="team:synthetic-a", competition_key="competition:synthetic",
              target_fixture_key="fixture:target", target_season_key="season:new",
              target_kickoff=TARGET_KICKOFF, cutoff=CUTOFF)


def observation(fixture="fixture:a", days=1, **overrides):
    kickoff = CUTOFF - timedelta(days=days)
    row = dict(fixture_key=fixture, team_key=TARGET["team_key"],
               competition_key=TARGET["competition_key"], season_key="season:new",
               kickoff=kickoff, completed_at=kickoff + timedelta(hours=2),
               evidence_available_at=kickoff + timedelta(hours=3),
               regular_season=True, measurement_use="usable")
    row.update(overrides)
    return row


WINDOW_ROWS = (
    observation("fixture:newest", 1, measurement_use="held"),
    observation("fixture:middle", 2, measurement_use="missing"),
    observation("fixture:older", 3, season_key="season:old"),
    observation("fixture:oldest", 4, season_key="season:old"),
)

DUBLIN = ZoneInfo("Europe/Dublin")
DST_TARGET = {**TARGET, "cutoff": datetime(2026, 10, 26, 12, tzinfo=UTC),
              "target_kickoff": datetime(2026, 10, 26, 14, tzinfo=UTC)}
DST_ROWS = (
    observation("fixture:earlier-instant", kickoff=datetime(2026, 10, 25, 1, 45, tzinfo=DUBLIN, fold=0),
                completed_at=datetime(2026, 10, 25, 3, tzinfo=DUBLIN),
                evidence_available_at=datetime(2026, 10, 25, 4, tzinfo=DUBLIN)),
    observation("fixture:later-instant", kickoff=datetime(2026, 10, 25, 1, 30, tzinfo=DUBLIN, fold=1),
                completed_at=datetime(2026, 10, 25, 3, tzinfo=DUBLIN),
                evidence_available_at=datetime(2026, 10, 25, 4, tzinfo=DUBLIN)),
)
