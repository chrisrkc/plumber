# Current fixture outcome metrics, definition 1

Retrospective descriptive foundation for Phase 3. Implements sections 3–4 of
[football analytics](football-analytics.md). No prediction or bookmaker settlement.

`fct_fixture_outcome` is a current projection with one candidate per conformed fixture
and regulation score period. Every conformed fixture stays in the evaluated population,
including scheduled, unknown-scope, held and missing-score fixtures. There is one
left join to the regulation played-score row; duplicates fail dbt key tests rather than
being deduplicated. Team/competition/fixture keys are source-qualified.

Eligibility requires reviewed regular-season scope, completed regulation play, usable
home/away orientation, usable played score and oriented outcome, valid nonnegative goals
and a known home/draw/away outcome. No fallback to Football-Data or official results occurs.
Half-time, cumulative extra-time and shootout scores do not enter this definition.
Extra-time-completed fixtures are outside this first narrow completed-regulation definition.
Ineligible scores/outcomes are null in the analytical projection; observed zero remains zero.

Public view `football` exposes:

| Measure | Definition | Unit |
|---|---|---|
| evaluated_fixtures | All current conformed fixture candidates | fixtures |
| eligible_fixtures | Candidates meeting every eligibility gate | fixtures |
| excluded_fixtures | Evaluated minus eligible | fixtures |
| home_wins, draws, away_wins | Eligible fixtures by played regulation outcome | fixtures |
| played_goals | Sum of eligible home plus away regulation goals | goals |

Use the same filter/time population for numerators and denominators. Counts describe
coverage and outcomes, not predictive confidence or quality. Goal sums over no eligible
values remain SQL null rather than converting unknown to zero. A zero-fixture count is
distinct from a known zero-zero score. Group/filter dimensions include competition,
season, oriented team keys, kickoff, eligibility and approved evidence identifiers.

`evidence_id` identifies the current combined fixture/score input fingerprints and
definition version. Lineage keys refer to the current Silver parents. These are navigation
references, not durable snapshot storage: `projection_kind=current_rebuild` explicitly
disallows treating this table as immutable historical assessment evidence. Later corrections
may change rows. Immutable publication/retention remains a separate Phase 3 slice.

Cube's private cube reads Gold only. Its public view is visible only when the authenticated
tenant's mounted config enables API-Football, Football-Data and reference. Cube derives this
after merging the image's committed platform source defaults under each listed source;
defaults alone never add sources. It derives the
capability itself and overwrites any token claim. Disabled/malformed configs fail closed;
capability changes select a different compiled model/cache namespace. The Python loader
remains the full config validator. No client-supplied tenant argument or new DB grant exists.
