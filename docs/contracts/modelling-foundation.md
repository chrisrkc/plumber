# Phase 3 pure calculation foundation

Implementation slice: `plumber.modelling`. Implements independent calculation rules
from [football analytics](football-analytics.md), sections 5–6, following the module
boundary proposed in [ADR 0026](../adr/0026-predictive-model-lifecycle.md).
No assets, schedules, model releases, services or public metrics are activated.

## Form membership v1

Input grain is one already-resolved fixture version for one team, with source-qualified
fixture/team/competition/season identities, timezone-aware kickoff/completion and
evidence-availability timestamps, established regular-season eligibility and measurement
use state. A caller supplies a declared immutable snapshot; the helper does not create
one or infer historical availability from today's Silver tables.

Prediction cutoff strictly precedes target kickoff. A member must have completed strictly
before cutoff; the target and other teams/competitions are excluded. Availability must
also precede cutoff. Unknown or late availability is excluded by default. Explicit
reconstructed analysis may include it, with per-member and window-level labels; it is
never evidence of a genuinely recorded forecast. Completion/availability ordering is
validated. Unknown timestamps, naive datetimes and duplicate fixture versions fail closed.

Choose the newest N eligible completed fixtures before inspecting measurement usability.
Held/missing measurements stay inside membership; no older replacement pads the denominator.
Ties sort by source-qualified fixture key. Expose requested, available and usable counts,
current/prior-season membership, excluded fixture keys/reasons and reconstructed status.
Current-season-only is explicit. Callers must bound/filter large input populations and
preserve source/lineage references alongside these membership keys.

## Price arithmetic v1

Accept finite `Decimal` inputs only: at most 38 coefficient digits and exponent magnitude
18. Probability lies in [0,1]; already-normalised decimal odds exceed one. Internally use
exact rational arithmetic, independent of global Decimal precision. No display rounding
affects the inclusive `p*d-1 >= 1/20` gate. Return break-even probability, expected net
return, fair odds and qualifying odds. At zero probability fair/qualifying odds are absent.
This is a numerical return gate, not a released assessment or value recommendation.

The initial probability-vector validator requires all three values and an exact sum one.
It never renormalises malformed inputs. Any future model tolerance/normalisation policy
must be versioned and tested separately. Odds-format parsing, model fitting, coverage and
sensitivity decisions, immutable storage, Gold publication and MCP tools remain later slices.

## Verification

Synthetic states live only in `scripts/smoke/fixtures/sources/plumber_fixtures/modelling_cases.py`.
`pipelines/tests/test_modelling.py` covers independent threshold values, low Decimal precision,
invalid/nonfinite inputs, probability vectors, membership coverage, season transitions,
reconstruction, time boundaries, duplicate versions and order invariance. No provider,
database or private-data access is required. Full `just test` and fresh isolated `just smoke`
remain integration gates before this slice ships; a focused unit pass alone is not release acceptance.
