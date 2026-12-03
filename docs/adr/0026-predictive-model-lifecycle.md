# 0026. Versioned predictive models outside the serving layer

- Status: proposed
- Date: 2026-12-02

Train and validate models in a Python package orchestrated by Dagster, and run assessments with
immutable feature snapshots and reviewed model releases rather than conversational adjustments.

## Context

Market Spotter assesses supplied regulation-time 1X2 prices, with optional lineup scenarios.
The estimate must be independent of those prices initially and its reasons inspectable.
Current provider history begins at first acquisition, so a reconstructed historical feature
is not necessarily what could have been observed before that historical fixture.

## Options

1. Let the LLM infer probabilities and explanations from retrieved statistics. Does not provide
   reproducible fitted estimates, calibrated probabilities or a controlled model lifecycle.
2. Train/infer inside MCP or Cube. Couples serving to training, dependencies and model state.
3. Versioned modelling package, Dagster training and an assessment worker (chosen).

## Decision

- Add modelling code as a separate domain module in the Python pipeline package initially,
  with shared pure inference/calculation functions usable by the worker. Package boundaries
  may later change; do not duplicate implementations in serving. No new dependency is added here.
- Dagster orchestrates training, validation and baseline feature/prediction preparation per
  tenant. The CLI uses the same functions. Inapplicable tenants have no such assets or schedules.
  Training has no reason to contact providers or resolve provider secrets.
- Gold supplies stable, cutoff-qualified feature inputs. Training can access the warehouse in
  its trusted pipeline context; online workers obtain approved features through the semantic
  read path. Feature transformations and calibration are versioned, with training/serving parity
  tested. Never treat mutable current views as immutable historical feature snapshots.
- Start with league-frequency, Elo and Poisson benchmarks. Chronological evaluation, fixture
  grouping, train-only preprocessing/calibration and separate feature-selection holdouts are
  required. Record reconstructed and truly observed pre-match evaluations separately.
- A private release manifest binds code, dependencies, training membership/cutoffs, feature and
  definition versions, fitted artifact checksum, calibration, validation results, supported
  competitions/scenarios and decision/evidence policy. Persist artifacts privately with checksums;
  a database manifest plus private persistent files is sufficient initially. No external model
  registry is required. Rollback chooses an earlier release for new assessments, never rewrites
  previous forecasts. Record the requested release, if explicit, and the release bound at job
  claim time; retries retain that binding even if the active release subsequently changes.
- Promotion is an explicit reviewed release. Exploratory profiles, matchup effects, manager
  changes, availability and game-state adjustments cannot alter probabilities until supported
  by an evaluated release. Show unsupported scenarios honestly; do not invent numerical deltas.
- Infer with a fixed model, snapshot and assumptions. No retraining or parameter tuning inside a
  conversation. The worker persists outputs and evidence before publication under ADR 0027.
- Use `p * d - 1 >= 0.05` as the expected-return gate, plus the release's concrete evidence and
  robustness gates. The release must specify these gates and validated thresholds before it
  can suggest value. Preserve all supported H/D/A probabilities and assessed quotes, including
  abstentions. Predetermined sensitivity variants are not a search for a qualifying result.
- Evaluate calibration and proper probability scores across eligible fixtures, and hypothetical
  selection returns separately. Freeze scenario/main-assessment selection and settlement rules.
  Report duplicates/correlation within fixtures and unverified price availability. Outcome,
  official result and actual bookmaker settlement are separate concepts.

The full input/output and failure semantics are in
[the Phase 3 contract](../contracts/football-analytics.md).

## Consequences

- An initial team model can ship without claiming player-sensitive predictions. More ambitious
  product features are capability-gated, not approximated by LLM reasoning.
- Additional private artifact/snapshot storage and validation are required. No training data,
  fitted artifacts, user inputs or research results belong in the public repo or test fixtures.
- Feature snapshots and publication add pipeline dependencies; separate baseline and result
  publication jobs avoid cyclic training/assessment scheduling.
- This design does not demonstrate predictive performance. Data acceptance, concrete gate
  selection and synthetic/temporal validation precede a release that makes suggestions.
