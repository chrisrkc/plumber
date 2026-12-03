# Football analytics contract (Phase 3 design)

Status: **implementation in progress**. The first current descriptive projection and metrics
are specified in [fixture outcomes](fixture-outcome.md); predictive releases and durable
assessment publication remain unimplemented. This records the agreed product behaviour and the
proposed interfaces for Gold, the semantic layer and predictive assessment. Phase 2 private-data
acceptance remains a prerequisite for relying on Silver. This document itself activates no
application service or predictive model; each implementation slice has separate acceptance gates.

Decisions: [ADR 0025](../adr/0025-gold-analytics-and-evidence.md),
[ADR 0026](../adr/0026-predictive-model-lifecycle.md),
[ADR 0027](../adr/0027-application-commands-and-assessment-state.md).
Upstream contracts: [Silver](silver-cleaning.md), [audits](audit.md),
[Football-Data](football-data.md), [API-Football](api-football.md).

## 1. Product scope

**Argument Settling** answers descriptive questions, supports comparisons and rankings, and
lets the user inspect and challenge the evidence. It offers alternative interpretations when
ambiguity materially changes the answer. Otherwise it answers with visible, editable defaults.
A requested concept that is not measurable is identified as such; any proxy is labelled.

**Market Spotter** assesses one or more user-supplied prices for an identified upcoming fixture.
Initially only covered, eligible regular-season league fixtures and regulation-time
home/draw/away markets are supported. Extra time, shootouts, playoffs, in-play assessment,
other markets, automatic odds scanning and bet placement are outside the first release.
Competition eligibility is configured and reviewed, never inferred from an unknown round.

Answers start with a short finding, supporting figures and a material qualification. Definitions,
fixture evidence, counterevidence and limitations can be expanded. Hosting and multi-user
authentication are separate future decisions; the initial service remains local and tenant-bound.

## 2. Ownership and interfaces

| Component | Owns | Does not own |
|---|---|---|
| Silver | Identity, source meanings, participation, roles, periods, gates, lineage and audits | Product scores or price suggestions |
| dbt Gold | Eligible analytical facts, immutable published snapshots, reusable feature inputs and evidence projections | Fitting models or writing application commands |
| Cube | Public measure definitions, units, approved dimensions, joins, filters and analytical reads | Application writes, model training or arbitrary user expressions |
| Modelling package | Feature transformations, training, calibration, inference, validation and versioned decision policy | Conversational persuasion or unreviewed feature promotion |
| Application service and worker | Definitions, requests, scenarios, durable results, job lifecycle and publication coordination | Provider acquisition or direct client access to warehouse tables |
| MCP | Validated transport to Cube and, once ADR 0027 is implemented, application commands | SQL, warehouse credentials, metric definitions or prediction logic |
| AI client | Clarification, explanation, evidence navigation and scenario requests | Inventing measures, numerical adjustments or causal conclusions |

The initial interfaces are capabilities, not fixed tool names: discover definitions; query and
compare; inspect evidence; save/version a definition; request assessment; retrieve status and
published assessment. Every analytical read is through a public Cube view. Queries are bounded,
catalogue-validated and structured; tenant and SQL are never tool arguments. Follow-up queries
retain the original query and reference it as a parent.

## 3. Gold relation families and grains

Names below are design targets. Physical schemas, columns and individual metric specifications
must be supplied with each implementation slice; these are not placeholder production models.
Every Gold relation has a tested grain key and explicit source applicability (ADR 0020).

| Family | Logical grain | Required semantics |
|---|---|---|
| `dim_football_*` | Source-qualified entity key, with version or validity interval when attributes change | Fixtures, teams, players, competitions and seasons; names never keys; no career-wide team assignment |
| `fct_fixture_outcome` | Data snapshot x fixture x score period | Played score and oriented outcome with eligibility; official result remains a separate concept |
| `fct_team_fixture_performance` | Data snapshot x fixture x team x period x measurement definition | Attacking/defensive measures, opponent, venue orientation, value-use and coverage |
| `fct_player_fixture_performance` | Data snapshot x fixture x team x player x period x measurement definition | Confirmed participation, minutes, role, observed/inferred status and measurement eligibility |
| `fct_fixture_market_benchmark` | Data snapshot x linked fixture x market x selection x phase x bookmaker/aggregate x line when applicable | Eligible historical prices, source and limitations; no invented capture time or settlement |
| `fct_team_fixture_features` | Feature snapshot x target fixture x team x feature definition/version x horizon | Cutoff-qualified historical inputs, historical opponent strength, membership and freshness |
| `fct_analytics_evidence` | Evidence snapshot x evidence item | Population, evaluated/eligible counts, unknowns, exclusions, source/rule references and claim role |
| `fct_analytics_evidence_members` | Evidence snapshot x evidence item x member key x membership role | Contributing and excluded fixtures/observations with reasons; no aggregate join fanout |
| `fct_fixture_prediction` | Assessment x scenario x outcome | One normalised home/draw/away probability vector per supported scenario |
| `fct_price_assessment` | Assessment x scenario x supplied quote | Price, probability reference, expected return, qualifying price, gates and decision |
| `fct_prediction_evaluation` | Frozen evaluation release x assessment/forecast x evaluation rule | Outcome association, scoring and hypothetical settlement with evaluability status |

Wide performance marts may be derived from the measurement facts. Do not mix periods or provider
definitions to achieve one row per team. Gold cannot promote a held Silver measurement or an
inactive research variant into a usable value. Card candidates do not by themselves establish
a dismissal sequence. Detailed game-state statistics require suitably timed evidence; event
timestamps cannot reconstruct possession or shots by game state.

Historical outcomes/performance and upcoming prediction targets have different eligibility
rules. Historical inputs require eligible completed play; a scheduled target is expected to
have no outcome or match statistics. Do not exclude all upcoming targets by reusing the
completed-performance gate. Cancelled, already-started, ambiguous-status or out-of-scope targets
return an explicit unsupported/not-eligible result under the initial pre-match policy.

Current analytical views may select the newest published snapshot. Assessment evidence and
evaluation always address a specific immutable snapshot. Published snapshots must not be lost
when ordinary dbt tables are rebuilt: retain the materialised payloads in private durable storage
and support idempotent restoration of the Gold projection.

## 4. Definitions, comparisons and populations

Every measure has an id/version, description, unit, value kind (observed, derived, estimated),
grain, compatible dimensions, aggregation rule, period, eligibility, missingness behaviour,
required sources and lineage. Rates expose numerator and denominator; per-90 uses eligible
minutes, not an average of appearance rates. Duel win percentage uses eligible wins and attempts
from compatible definitions. Unknown is never zero. Aggregate provider values and incomplete
player rollups remain distinguishable.

Rankings expose appearances, minutes, eligible/evaluated observations, coverage, minimum-sample
policy and ties. Total contribution and contribution per 90 are different definitions. Role
comparisons distinguish nominal and performed role. Formation is not a synonym for playing style.
Provider ratings and xG retain their source qualifications. Aggregate shots cannot establish
shot-level xG; novel estimated measures need appropriate inputs and independent validation.

Saved user definitions are a bounded, typed expression over approved catalogue members, filters,
normalisations and explicit weights. No executable code or arbitrary SQL is accepted. Definition
revisions are immutable; compatibility, dimensions, missingness and denominator semantics are
validated server-side. Unsupported operations return a capability limitation. Saving a definition
does not make it platform-reviewed or a validated predictive feature, and never modifies a model.

Findings carry separate statuses for descriptive evidence, exploratory hypothesis and validated
predictive use. Exploration records compared windows, cohorts and alternatives so a selected
pattern is not presented as a pre-specified test. Associations and model attributions are not
causal effects. Multiple perspectives may be shown without an overall winner.

## 5. Time, form and availability

Track these separately: fixture/event time, provider observation/check time, data publication,
feature cutoff, assessment creation and user-supplied information time. Prediction cutoffs precede
kickoff; same-time or ambiguously ordered fixtures cannot contribute their outcomes to each other.
Historical opponent strength is the strength available before that historical fixture, never final
league position or a rating computed with later results.

Expose last five, last ten, season-to-date and longer-term horizons, with home/away comparisons.
Each window has deterministic ordering, membership, requested and available counts, dates,
current/prior-season counts, missing fixtures and eligibility reasons. Select the most recent
N in-scope completed fixtures first; report unusable measurements within that membership rather
than silently extending a window until N usable observations are found. These overlapping windows
are not independent samples. Current-season-only analysis is an explicit alternative.

Show raw results, opponent-adjusted performance and separate attacking/defensive trends. The
predictive weights of horizons are validated, not selected during conversation. Season boundaries
do not reset strength automatically: expose inherited evidence, gaps and known changes. A full
window is not proof of reliable prediction. Home/away and manager-change windows can be sparse;
manager changes require reliable dated evidence not currently supplied by the source contracts.

The default lineup assumption is the latest usable starting XI from a covered league fixture,
with date, age, coverage and representativeness over five/ten matches. If it is incomplete or
unresolved, report that; do not silently substitute the strongest or most frequent XI. It is not
a confirmed upcoming lineup or evidence that every player is available. The current acquisition
scope does not supply injuries/transfers; missing recent appearances prove neither. Cup workload,
availability and the complete schedule outside covered leagues remain unknown.

User-provided lineups, formations and availability information carry source, supplied/observed
times and confirmation state. Resolve identities, flag conflicts/unknown players and retain a
before/after scenario. Sparse-history players may use only validated role/team fallbacks, with
disclosed uncertainty. Scenario inputs affect probabilities only if the released model supports
them; otherwise return descriptive context or an unsupported-scenario reason, without adjustment.

Red-card context considers strength, time, score and numerical balance when established by
eligible evidence. Retain the match result. Do not automatically excuse a strong side, exclude
the match or assert a precise adjustment. Numerical/game-state adjustments require validation.

## 6. Market Spotter calculation and decision

Accept one or more distinct quotes (including multiple bookmakers), identify home/draw/away and
normalise supported odds formats to exact decimal odds `d > 1`. Require an unambiguous fixture
and market; reject unsupported or malformed inputs. Preserve the supplied representation.
Bookmaker and observed time are optional; missing details mean availability is unverified.

The initial model estimates all three outcome probabilities independently of the supplied price.
A later model incorporating market information is a separate reviewed release. A complete,
compatible three-price set may support a labelled margin-removal method; partial quotes do not.
Do not combine unrelated bookmakers/times into a claimed single-book market margin. Historical
pre-closing/closing prices have no precise capture timestamp; closing odds cannot be assumed
available at an earlier forecast cutoff. Apply the Silver bookmaker and registry eligibility gates.

For each supplied quote, with model probability `p` in [0, 1]:

- Break-even probability: `1 / d`.
- Expected net return per unit: `p * d - 1`.
- Fair decimal odds: `1 / p`, undefined/infinite when `p = 0`.
- Minimum decimal odds for the policy: `1.05 / p`, unavailable when `p = 0`.
- Return gate: `p * d - 1 >= 0.05`, inclusive, evaluated before display rounding.

The threshold is **5% expected net return**, not five percentage points of probability. It is
model-estimated, not guaranteed profit. Minimum qualifying odds do not assert bookmaker price
increments or execution. Normalised probabilities sum to one within a tested numerical tolerance.
The policy declares numerical precision/tolerance; it cannot round a failing quote into a pass.

| Decision | Requirements |
|---|---|
| `potential_value` | Return gate passes, required evidence gates pass and released sensitivity checks support an unconditional assessment |
| `conditional_potential_value` | Return and evidence gates pass for an explicit supported assumption, but the result depends on unconfirmed information |
| `no_clear_suggestion` | Return below threshold, required gate fails/is unknown, unsupported context or material unresolved sensitivity |

Each released policy specifies concrete gates for coverage, data/lineup age, training-domain
support, sparse players and sensitivity, with validated thresholds and failure reasons. Until
these are specified and tested, the release cannot issue value suggestions. Do not invent a
universal sample-size cutoff or qualitative confidence score. Early-season fixtures can qualify
if their evidence meets the policy. Material missing evidence cannot be bypassed by a large edge.

Show all qualifying supplied selections separately, including their dependence within one
fixture. Never force a best bet, combine them into an independent accumulator or imply capital
allocation. Output probability, supplied price, expected return, fair/qualifying odds, model/data
versions, supporting and opposing evidence, material gaps and scenario sensitivity. A failure
returns explicit reasons, distinguishing insufficient edge from insufficient evidence.

## 7. Evidence, immutability and replay

Each claim references a structured evidence item: definition/version, canonical query, filters,
window/population membership, numerator/denominator, exclusions and unknowns, source observation
references, data snapshot, freshness and any model attribution method/version. Label whether it
actually influenced the probability or is additional descriptive context. A statistical
association or feature attribution cannot be presented as proof of causation or a guaranteed result.

An assessment pins fixture/orientation, target kickoff as known, prediction cutoff, quote inputs,
lineup assumptions, feature payload/hash, feature/definition/rule/code/model/calibration/policy
versions, evidence payloads and sensitivity results. Keep parent assessment/scenario relationships.
A hash or query alone is not replayable evidence: retain exact inputs, membership, outputs and
the artifacts needed to reproduce them privately. Raw provider payloads remain inaccessible to
clients; Gold evidence exposes only approved fields and opaque lineage identifiers.

Later corrections, new prices and new lineups produce new revisions, never rewrite a completed
assessment. Exploration creates child analyses. One designated main assessment per request is
distinguished from hypothetical scenarios; selection for evaluation follows a frozen rule, never
the scenario that later looks best. Record unavailable/unsupported/no-suggestion cases as well.

## 8. Validation and evaluation

Begin with Elo and Poisson benchmarks and league-frequency baselines. Fit preprocessing,
opponent adjustments, model parameters and calibration only on allowed training inputs. Use
chronological training/validation/test periods, group all rows/scenarios of a fixture together,
and reserve later data from feature selection. Final holdouts are not repeatedly mined for new
features. Matchup/profile effects must improve on team strength on unseen matches before use.

Label historical data `reconstructed` unless point-in-time availability can be established.
Distinguish reconstructed tests, genuinely recorded pre-match forecasts and hypothetical user
scenarios in every evaluation. Historical odds comparisons are not claims of executable returns.
Evaluate probabilities with log loss/Brier score and calibration diagnostics, by league, season
stage and relevant coverage cohorts, with sample sizes and uncertainty. Evaluate selected quotes
separately using one hypothetical unit per qualifying quote; report within-fixture dependence
and alternative main-assessment selection rules explicitly. No stakes or bankroll optimisation.

Played outcome, official result and bookmaker settlement remain separate. Hypothetical returns
require a versioned settlement convention, with postponed, cancelled, abandoned or disputed
fixtures pending/not evaluable until the convention applies. Do not infer actual bookmaker
settlement from Silver official-result candidates. Evaluation corrections are new releases;
original forecasts and their information cutoffs remain immutable. Publish failed/abstained
assessments and coverage so results cannot be selected from winners alone.

## 9. Delivery and acceptance

1. **Descriptive foundation:** concrete Gold model/metric specifications, core facts and approved
   coverage projections; catalogue discovery and bounded queries with evidence identifiers.
2. **Inspectable analysis:** reproducible evidence drill-down, comparisons, rankings, saved
   definitions and child analyses. Command persistence requires ADR 0027 implementation.
3. **Predictive baseline:** immutable feature snapshots, chronological benchmarks, private model
   artifacts, release manifests and explicit validated evidence/decision policies.
4. **Market Spotter:** command lifecycle, idempotent publication, price assessment, supported
   scenarios, sensitivity and evaluation. Player/matchup/manager features are capability-gated;
   an initial team model must report their absence rather than simulate their effect.

Before each slice ships, implement concrete schemas and capability declarations; no empty
placeholder metric. Synthetic unit and smoke cases must cover grains/fanout, applicability,
tenant isolation, held/null/zero values, windows spanning seasons, temporal leakage and simultaneous
fixtures, snapshot replay after corrections, unsupported scenarios, evidence membership,
threshold boundaries, probability vectors, retry/publication failures and settlement distinctions
as applicable. `just test` and a fresh isolated `just smoke` must pass. Private acceptance checks
coverage and operational cost separately, without provider re-downloads or public data fixtures.
