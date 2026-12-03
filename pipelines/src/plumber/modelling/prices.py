"""Exact regulation-time price arithmetic from football-analytics.md section 6.

This computes the return gate only. It cannot issue a value suggestion: released
model, coverage, scenario and sensitivity gates belong to the assessment policy.
Fractions preserve exact comparisons independently of the caller's Decimal context.
"""

from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction


RETURN_THRESHOLD = Fraction(1, 20)
CALCULATION_VERSION = "price-arithmetic@1"


@dataclass(frozen=True)
class PriceArithmetic:
    probability: Fraction
    decimal_odds: Fraction
    break_even_probability: Fraction
    expected_net_return: Fraction
    fair_decimal_odds: Fraction | None
    minimum_decimal_odds: Fraction | None
    return_gate_passes: bool
    calculation_version: str = CALCULATION_VERSION


def _exact(value: Decimal) -> Fraction:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("A finite Decimal is required")
    # Bound conversion work. There is no implicit float conversion or rounding.
    if len(value.as_tuple().digits) > 38 or abs(value.as_tuple().exponent) > 18:
        raise ValueError("Decimal exceeds the supported precision")
    return Fraction(value)


def calculate_price(probability: Decimal, decimal_odds: Decimal) -> PriceArithmetic:
    """Use exact supplied decimals; zero probability has no finite fair/minimum price.

    Input precision: at most 38 coefficient digits and exponent magnitude 18.
    Decimal odds must already be normalised and exceed one. Formatting is a separate
    operation and must never feed rounded values back into this gate.
    """
    p, d = _exact(probability), _exact(decimal_odds)
    if not 0 <= p <= 1:
        raise ValueError("Probability must be between zero and one")
    if d <= 1:
        raise ValueError("Decimal odds must exceed one")
    expected = p * d - 1
    return PriceArithmetic(
        probability=p,
        decimal_odds=d,
        break_even_probability=1 / d,
        expected_net_return=expected,
        fair_decimal_odds=1 / p if p else None,
        minimum_decimal_odds=(1 + RETURN_THRESHOLD) / p if p else None,
        return_gate_passes=expected >= RETURN_THRESHOLD,
    )


def validate_probability_vector(
    home: Decimal, draw: Decimal, away: Decimal,
) -> tuple[Fraction, Fraction, Fraction]:
    """Initial exact-vector contract: all three values in [0,1], exact sum one.

    A future model release may specify a tested tolerance/normalisation method.
    This foundation does not silently normalise or repair malformed predictions.
    """
    values = tuple(_exact(value) for value in (home, draw, away))
    if any(not 0 <= value <= 1 for value in values) or sum(values) != 1:
        raise ValueError("A complete normalised probability vector is required")
    return values
