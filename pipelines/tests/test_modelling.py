"""Phase 3 pure-domain regressions, using synthetic fixture states only.

Run in pipelines-test; no database, provider, secrets or private cache is required.
Expected boundary results are explicit rather than calculated by the implementation.
"""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal, localcontext
from fractions import Fraction

import pytest
from plumber_fixtures.modelling_cases import (
    CUTOFF, DST_ROWS, DST_TARGET, INVALID_PRICES, INVALID_VECTORS, PRICE_CASES, TARGET,
    VALID_VECTORS, WINDOW_ROWS, observation,
)

from plumber.modelling.prices import calculate_price, validate_probability_vector
from plumber.modelling.windows import FormObservation, select_form_window


@pytest.mark.parametrize("probability,odds,expected,passes", PRICE_CASES)
def test_price_return_boundary(probability, odds, expected, passes):
    result = calculate_price(Decimal(probability), Decimal(odds))
    assert result.expected_net_return == Fraction(expected)
    assert result.return_gate_passes is passes


@pytest.mark.parametrize("probability,odds", INVALID_PRICES)
def test_invalid_price_inputs_fail_closed(probability, odds):
    with pytest.raises(ValueError):
        calculate_price(Decimal(probability), Decimal(odds))


@pytest.mark.parametrize("value", [0.5, 1, True, None, "0.5"])
def test_price_never_coerces_non_decimal_inputs(value):
    with pytest.raises(ValueError):
        calculate_price(value, Decimal("2"))


def test_independent_price_figures_and_zero_probability():
    result = calculate_price(Decimal("0.3"), Decimal("3.5"))
    assert result.break_even_probability == Fraction(2, 7)
    assert result.fair_decimal_odds == Fraction(10, 3)
    assert result.minimum_decimal_odds == Fraction(7, 2)
    zero = calculate_price(Decimal("0"), Decimal("10"))
    assert zero.fair_decimal_odds is None and zero.minimum_decimal_odds is None
    assert not hasattr(result, "suggestion")


def test_decimal_context_does_not_round_a_failing_quote_into_pass():
    with localcontext() as context:
        context.prec = 2
        result = calculate_price(Decimal("0.3"), Decimal("3.499999999999999999"))
        assert result.return_gate_passes is False
        assert result.expected_net_return < Fraction(1, 20)


@pytest.mark.parametrize("vector", VALID_VECTORS)
def test_complete_probability_vectors(vector):
    assert sum(validate_probability_vector(*(Decimal(v) for v in vector))) == 1


@pytest.mark.parametrize("vector", INVALID_VECTORS)
def test_invalid_vectors_are_not_silently_normalised(vector):
    with pytest.raises(ValueError):
        validate_probability_vector(*(Decimal(v) for v in vector))


def rows():
    return tuple(FormObservation(**row) for row in WINDOW_ROWS)


def test_window_retains_held_and_missing_without_seeking_more_usable_rows():
    window = select_form_window(rows(), count=3, **TARGET)
    assert [m.observation.fixture_key for m in window.members] == [
        "fixture:newest", "fixture:middle", "fixture:older",
    ]
    assert window.requested_count == window.available_count == 3
    assert window.usable_count == 1
    assert (window.current_season_count, window.prior_season_count) == (2, 1)
    assert ("fixture:oldest", "outside_requested_window") in window.excluded


def test_current_season_policy_exposes_short_window():
    window = select_form_window(rows(), count=5, current_season_only=True, **TARGET)
    assert window.available_count == 2 and window.requested_count == 5
    assert window.usable_count == 0 and window.prior_season_count == 0


@pytest.mark.parametrize("available", [None, CUTOFF, CUTOFF + timedelta(seconds=1)])
def test_unknown_or_late_availability_requires_explicit_reconstruction(available):
    row = FormObservation(**observation(evidence_available_at=available))
    real = select_form_window((row,), count=5, **TARGET)
    reconstructed = select_form_window((row,), count=5, allow_reconstructed=True, **TARGET)
    assert real.available_count == 0
    assert reconstructed.available_count == 1 and reconstructed.reconstructed
    assert reconstructed.members[0].availability == "reconstructed"


@pytest.mark.parametrize("completion", [None, CUTOFF, CUTOFF + timedelta(seconds=1)])
def test_incomplete_or_simultaneous_completion_cannot_leak(completion):
    row = FormObservation(**observation(completed_at=completion, evidence_available_at=None))
    window = select_form_window((row,), count=5, allow_reconstructed=True, **TARGET)
    assert window.available_count == 0


def test_target_scope_and_regular_season_exclusions():
    cases = (
        observation(TARGET["target_fixture_key"]),
        observation("fixture:other-team", team_key="team:other"),
        observation("fixture:other-competition", competition_key="competition:other"),
        observation("fixture:playoff", regular_season=False),
    )
    window = select_form_window(tuple(FormObservation(**r) for r in cases), count=5, **TARGET)
    assert window.available_count == 0
    assert len(window.excluded) == 4


def test_reordered_inputs_give_identical_membership_and_exclusion_order():
    first = select_form_window(rows(), count=3, **TARGET)
    second = select_form_window(tuple(reversed(rows())), count=3, **TARGET)
    assert first == second


def test_equal_historical_kickoffs_have_explicit_key_tie_order():
    a = FormObservation(**observation("fixture:a"))
    b = FormObservation(**observation("fixture:b"))
    assert select_form_window((b, a), count=1, **TARGET).members[0].observation.fixture_key == "fixture:a"


def test_duplicate_versions_require_upstream_resolution():
    with pytest.raises(ValueError, match="Duplicate"):
        select_form_window((rows()[0], rows()[0]), count=5, **TARGET)


@pytest.mark.parametrize("count", [0, -1, True, 1.5])
def test_invalid_window_size(count):
    with pytest.raises(ValueError):
        select_form_window(rows(), count=count, **TARGET)


def test_cutoff_must_precede_target_and_be_timezone_aware():
    with pytest.raises(ValueError):
        select_form_window(rows(), count=5, **{**TARGET, "cutoff": TARGET["target_kickoff"]})
    with pytest.raises(ValueError):
        select_form_window(rows(), count=5, **{**TARGET, "cutoff": CUTOFF.replace(tzinfo=None)})


def test_inconsistent_evidence_and_completion_are_rejected():
    with pytest.raises(ValueError):
        replace(rows()[0], evidence_available_at=rows()[0].kickoff)
    with pytest.raises(ValueError):
        replace(rows()[0], completed_at=rows()[0].kickoff)


def test_repeated_dublin_hour_orders_by_actual_instant():
    candidates = tuple(FormObservation(**row) for row in DST_ROWS)
    window = select_form_window(candidates, count=1, **DST_TARGET)
    assert window.members[0].observation.fixture_key == "fixture:later-instant"
