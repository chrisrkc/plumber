# Silver cleaning contract (standard Phase 2 baseline)

Generic rules for the Silver layer built from versioned Bronze (ADR 0017). This document holds
platform rules and public source-field meanings only; a tenant's private registers, evidence,
aliases and review decisions live in its reference folder (ADR 0019), never here.

Status: the standard baseline is implemented and verified with synthetic data: the
**source-conformed** stage, the **conformed fixture** stage (team crosswalk, fixture links and
their history, conformed fixtures, played scores, official results; section "Conformed
football"), **participation, measurements and events** (participation and roles, standard
inferences such as inferred completed passes and goalkeeper saves fills, period-qualified event
counts, rollups), the **monitoring and timing** models (structural pairs, shot cohorts,
cross-version event matching, research timing labels), the complete normalised **lineage**
(catalogue model 41) and the **persisted audit tables** (catalogue models 42-47,
docs/contracts/audit.md, ADR 0022). Empirical research variants stay inactive; real-data
validation is a separate step; Gold waits for Phase 3.

## Applicability

A model runs for a tenant only if the tenant enables every source it reads (ADR 0020). A
tenant without API-Football has no `slv_api_football__*` tables, and nothing reads a source the
tenant doesn't have. The conformed football models (`slv_football__*`,
`slv_lineage__football_contributors`) read all three of `api_football`, `football_data` and
`reference` and declare exactly those: a tenant with fewer has none of them (no optional
branches), while each enabled source's own models are still built. Models of other source sets
(participation and measurements: API-Football + reference; registered Football-Data values:
Football-Data + reference; registry rules: reference) declare exactly theirs; the lineage and
audit tables exist once per source set (`slv_lineage__*`, `slv_audit__<set>__*`).

## Model classes and lineage

| Class | Meaning | Lineage columns |
|---|---|---|
| S | one row from one source version (provider or reference) | `provider`, `source_record_type`, `source_scope_key`, `source_record_key`, `version_id`, `payload_hash`, `version_first_observed_at`, `record_last_checked_at` plus the observation key (ordinals, section, header) |
| L | Bronze-ledger derived (checks, file headers) | snapshot / fetch ids and times |
| D | derived from several source rows | `row_key`, `derivation_rule` (`rule@version`), `contributors` (one entry per distinct contributor, see below), `input_set_hash` (sha256 of the sorted contributor version ids: the value-version set), `input_observation_fingerprint` (also over the successful checks that decided the result: an unchanged recheck can change a derivation without a new version), `contributor_count`, `oldest_contributor_last_checked_at`, `unknown_required_contributor_count`; no payload hash of its own (an absence contributor has none either) |

Contributor schema (every derived model, so a lineage table is a plain union): `role`,
`provider`, `source_record_type`, `source_scope_key`, `source_record_key`, `version_id`,
`payload_hash`, `check_basis`, `last_checked_at`, `last_check_snapshot_id`. Each entry is an
observation: identical observations reached through several parents are one entry (roles joined
with `+`), while the same version under two different checks stays two entries with their exact
check tuples. `input_set_hash` covers the distinct versions; `input_observation_fingerprint`
every observation, each encoded as a JSON array (collision-safe), roles excluded. A value
version (provider record, register row, register declaration) has a version and a payload hash; an
absence transition a version and no hash; a **scope contributor** (the complete scope check a
negative or uniqueness result depends on, such as "no FD row" or "no alias row") neither, only
its check. The API fixture score rows (one value version each) also carry their fixture's
eligibility context (`context_row_key`, `context_input_set_hash`, `context_*` freshness), and
`slv_lineage__football_contributors` lists both, so the closure of everything that controls a
score's use is explicit.

Clocks stay separate: `version_first_observed_at` (when a value version first appeared),
`record_last_checked_at` (the latest **successful** check of the record, unchanged checks
included: valid snapshots whose records include it, partial ones included) and
`scope_last_complete_check_at` (the latest complete snapshot covering the scope) with
`scope_last_valid_check_at` (the latest valid snapshot with member rows or covering the scope:
an authoritative empty read, such as a header-only register, is a valid and complete check).
Failed fetches and replays never advance them. A failed fetch has no parsed body, so failures
can be attributed to a scope only through the logical key of its last complete check:
`same_key_failed_checks_since_complete` counts only those (`failure_attribution =
same_logical_key_only`); a scope never seen complete has `unknown_no_complete_check` and null
counts, never a false zero. An unknown check time stays null; a derived row with
any unknown required contributor check has unknown (null) freshness, never the minimum over
the known ones.

Current models read current versions and exclude absent records; version models keep every
version, including `absent` transitions. An absent transition has no payload, so its
`payload_hash` is null; every other version has one (tested).

## Values

Every measured or typed field keeps `<f>_raw` (the source value, as JSON), `<f>` (typed) and
`<f>_state`:

| State | Meaning |
|---|---|
| `absent_key` | the key (or its parent, or a CSV header) is missing |
| `null` | JSON null |
| `blank` | empty or whitespace-only string / CSV cell |
| `invalid` | wrong shape (object, array, or a boolean where a number belongs) |
| `cast_failed` | present but not an exact value of the target type (`1,5`; `12.5` for an integer; out of range; an impossible date or UTC offset such as `+99:99`; more decimal places than Postgres `numeric` holds) |
| `percent_sign_missing` | a percent field whose value lacks its `%` marker (`"56"`, or a bare JSON number): kept raw, typed value held |
| `zero` / `positive` / `negative` | observed number (zero is never missing) |
| `text_present` / `true` / `false` | other present values |

Casts are exact: integers only from integral values in range, decimals and odds as
unconstrained `numeric`, percent strings keep the displayed number (`"55%"` → 55, unit
percent; never multiplied or divided), dates and times only from the declared format. No
rounding, capping, clipping, filling or defaulting; a failed cast keeps the raw value. Every
text cast is checked first with Postgres's own input validation (`pg_input_is_valid`) inside
the branch that casts, so a value that only looks valid is a state, never a failed build and
never a truncated value.

Each registered field has a typed target, unit, value kind, `definition_status` and
`use_status` (for example `held_definition` for fields whose meaning is not established,
`raw_only` for unregistered fields). Unregistered fields are kept raw (for example
`extra_stats_raw`, `extra_columns_raw`, `unregistered:<slug>` statistic types) and never
typed by guess.

## Observations and identity

Observation keys are version-scoped: a new detail version gives new observation rows. Array
positions are keys (`event_ordinal`, `team_block_ordinal`, `player_ordinal`, `section` +
`slot_ordinal`, `stat_ordinal`); nothing is deduplicated. Repeated identical events stay
separate rows with `identical_representation_count`; two statistics blocks for one player
hold that observation's typed statistics (`stats_shape_state`); a duplicate statistic type
or team block is flagged (`stat_key_count`, `team_block_count`), never merged. A team block
for a team that is not in the fixture is `not_in_fixture`.

A positive provider id is a source-qualified reference (`player_ref` with
`player_ref_provider`); `0`, negative, null, absent or malformed ids stay unresolved
(`identity_state`), each observation on its own. Names, shirt numbers and codes are
descriptive, never keys.

## API-Football

- **Fixture (merged list + detail, class D).** Competition, season, round and teams come
  from the list record (detail only when the list record is missing; a team disagreement is
  held for review). Kickoff, status, referee and venue come from whichever record had the
  later successful check (ties go to the detail; an unknown check time never outranks a known
  one). Scores come from the detail; list scores only when the detail is missing
  (`score_source`). Whole-fixture score holds (`score_hold_reason`): the newer list's status
  class differs from the detail's, or the record is absent from the current complete list
  (kept, detail retained; the absence is a lineage contributor). Score conflicts are
  period-qualified in the score model: each period compares its list and detail blocks
  (`score_comparison`: `agree` for the same JSON values, `agree_equivalent_encoding` for
  different JSON with the same exact integers such as `1` and `"1"`, otherwise `disagree`; an
  absent key is never equal to any value, including a string that spells one), and only a
  period whose newer list block disagrees is held (`period_hold_reason = newer_list_differs`),
  so a half-time conflict never holds full time.
  Both values stay in the version model (the list's side, with key presence per side, is also
  kept on a conflicting period row); `*_outcome` columns record agree / disagree / list_only /
  detail_only. Every other current list record with the same fixture id (another list scope)
  is a contributor (`api_list_candidate`) and `list_candidate_scope_keys` lists their scopes;
  more than one makes the API identity ambiguous for linking.
- **Time.** `kickoff_utc` comes from the provider's epoch timestamp; whether it is the
  scheduled or actual kickoff is unknown (`kickoff_meaning`). The raw date string and the
  provider's timezone label are kept. Event times are relative (elapsed, extra, ordinal); no
  wall-clock instant is derived.
- **Status and round.** Status classes: FT completed_regulation, AET
  completed_after_extra_time, PEN completed_after_shootout, NS scheduled, AWD awarded, ABD
  abandoned; any other code is `unseen_code` and held. Round: `Regular Season - <n>` is
  regular with round number n; any other label is `unrecognized` and held until a reviewed
  label mapping exists.
- **Score periods** stay separate: halftime, regulation (`score.fulltime`),
  after_extra_time_cumulative (`goals.*`, only for AET/PEN), extratime_raw
  (`score.extratime`, meaning unverified: held) and shootout (`score.penalty`, unit
  shootout_penalties, never added to goals). Not applicable only from an established status.
- **Feeds** (events, lineups, statistics, players) are described by shape: detail_missing,
  absent_key, null, invalid, empty, non_empty. Whether an empty feed means "nothing
  happened" is not decided here.
- **Player statistics** come from `statistics[0]` and are typed only with exactly one block.
  Minutes as reported (no cap or fill). Ratings keep their native precision: a nonzero
  observed rating is `rating_usable` as a provider estimate (scale unverified, no calibration),
  a zero is kept and `rating_zero_unresolved` (held from standard averages and rankings, no
  claim about what it means), anything else `rating_unknown`;
  `passes.accuracy` is a typed count (an inferred completed-pass count, never a percent);
  provider estimates (xG, goals prevented) are signed numbers with unverified scale.

## Football-Data

- Matches keep `Date`, `Time` as they arrived. A two-digit year takes the century that puts the
  date in the file's season (start year or the next); an impossible date is `cast_failed`.
  A candidate UTC kickoff is derived only under an explicit `Europe/London` assumption, with
  `fd_clock_assumption_state` (`assumed_unambiguous`, `local_time_ambiguous`,
  `local_time_nonexistent`, `no_date`, `no_time`), `fd_dst_transition_day` and whether
  Europe/Dublin gives the same instant. The source clock is never replaced, and never read
  in a league-country zone.
- Team statistics: one row per match, side and registered header; a header missing from the
  file is `absent_key`, distinct from a blank cell and from an observed zero.
- Odds: long format, one row per match version and price header present in the file. The
  header grammar gives bookmaker family, market (1x2, asian_handicap, over_under), selection,
  phase (`pre_closing` or `closing`, never "opening") and line. An Asian handicap price takes
  its own phase's line (`AHh` pre-closing, `AHCh` closing); a missing or malformed line holds
  it. Avg and Max are market aggregates, never executable prices. No capture time,
  availability or settlement is claimed. Prices `<= 1` are flagged and kept. Pinnacle prices
  (families PS and P) dated on or after 2025-07-23 are flagged, kept, and excluded from
  default benchmarks (as are Pinnacle prices with an unknown date). Headers outside the
  grammar stay raw. File headers are kept per snapshot with their classes.

## Conformed football

Models `slv_football__*` (all three sources). API-Football is the anchor and the primary source;
Football-Data is a provider-qualified comparison; nothing is filled across providers.

- **Competition scope map** (`slv_football__competition_scopes`): an FD scope
  (`<division>/<season start>`) maps to an API competition-season only through a reviewed
  `competition_scopes` register row (active, reviewed, positive competition id, scope key equal
  to division/season start, season start equal to the API season year, no other valid row
  mapping another FD scope to the same competition-season). Never inferred from team overlap,
  scores or configuration order; every other state (`no_mapping_row`, `season_mismatch`,
  `ambiguous_target`, ...) stays reviewable.
- **Team crosswalk** (`slv_football__team_crosswalk`, FD team name x FD scope): candidates are
  the API team list of the mapped competition-season (list membership is not regular-season
  participation). First the unique normalised exact name (lower case, Latin accents folded,
  punctuation and space runs collapsed; letters outside the folding table kept, so it can fail
  to match but never merges); two or more API teams with that form are a `collision`. Then a
  usable reviewed `team_aliases` row (active under its declaration, status active, reviewer and
  date, positive target in the competition-season list), which can also resolve a collision; an
  alias contradicting a unique exact match is `conflict_exact_alias`. Otherwise `unmatched`,
  `alias_retired`, `alias_target_not_in_scope`, `alias_not_usable` or `scope_not_mapped`. Raw
  names are kept; nothing fuzzy, score- or date-based.
- **Links** (`slv_football__fixture_links`, `slv_football__fixture_link_history`; ADR 0021):
  one link per API fixture (`lnk:<fixture_id>`) and per FD record without an established link.
  A new link needs the same competition-season, both FD names mapped to the API home and away
  teams in that order, FD `Date` equal to the UTC calendar date of `kickoff_utc` (taken at UTC,
  whatever the session time zone), exactly one candidate on both sides and an unambiguous API
  identity. Kickoff time and scores are diagnostics only (`date_diagnostic`,
  `time_diagnostic` against the London-assumed FD instant, `score_diagnostic`). Outcomes:
  `linked`, `api_only` (no counterpart: informational), `fd_only` (with its reason, e.g.
  `orientation_reversed`, `date_disagrees`, `home_team_not_mapped`), `ambiguous`,
  `held_for_review`. An established pair is kept across schedule changes
  (`revalidation_state`: `new_link`, `revalidated`, `current_disagreement` with its reason,
  `cleared_after_revalidation`); a changed competition-season or team identity, an absent or
  ambiguous source record, or the FD record matching another fixture (`reassignment_conflict`)
  holds it for review and never re-links automatically; a mapping that can no longer be
  evaluated (alias removed or held) keeps it with `team_mapping_unavailable` only if the last
  known identity evidence agreed: after known counterevidence it stays held
  (`identity_conflict_unresolved`) until a positive revalidation. History is evaluated at every
  relevant Bronze observation point (version observations and successful checks, per
  competition-season, including team list absences and the team list's complete-scope checks:
  a team removed from a complete list, or every team of a complete empty list, ends its
  candidacy at that observation; ADR 0021); rows carry the input version ids and the alias
  review, and `valid_from` is always such a point. A history row is emitted when the state or
  any relevant input or evidence changes: selected versions, mapped teams and mapping states,
  the candidate keys and count, every candidate with its versions (selected or not), the API
  fixture's own version set and, for a single candidate, its own other candidates and any
  established pair of the counterpart (reverse uniqueness); compared as a JSON array, never a
  delimiter-joined string. Those compared fixtures and FD records (`compared_fixture_ids`,
  `compared_fd_keys`) are contributors. A retained link's contributors include the observations
  of its establishing evaluation (`origin_*`) next to the current ones.
- **Conformed fixtures** (`slv_football__fixtures`, one per current API fixture: future,
  non-regular, held and unlinked ones included). `round_category`: regular from the standard
  `Regular Season - <n>` label; non_regular (or regular) only from a usable reviewed
  `round_classifications` row for that competition-season and exact label; a reviewed row
  contradicting a standard label is `classification_conflict`; anything else unknown. A label
  is never classified outside its competition-season. Default regular comparisons take only
  `regular_comparison_state = included_regular`; non-regular fixtures can be included
  deliberately. `status_eligibility` (status only) and `performance_use_state` (adds explicit
  source holds: ambiguous API identity, absence from the list, team disagreement, older detail;
  and an open reviewed discrepancy of the status); awarded and abandoned matches are never
  ordinary completed performance. Open reviewed discrepancies restrict only the affected use
  (`home_away_use` for orientation, `disputed_attributes`); unusable discrepancy rows restrict
  their attribute as review unknown; raw teams are never patched, matches never reversed.
  `status_possibly_stale` flags a scheduled fixture whose kickoff passed after its status' last
  check.
- **Played scores** (`slv_football__played_scores`, fixture x period): the API value is the
  played value. FD half time and full time are compared for linked fixtures
  (`cross_provider_comparison`: `agree`, `disagree`, `single_source_api`,
  `not_applicable_no_fd_period`, `not_comparable_status`, `not_comparable_concept` for FD full
  time against API regulation of an extra-time match, `not_comparable_missing_value`). An
  unexplained disagreement holds that period only (`held_cross_provider`); a regulation
  disagreement whose FD value equals a verified official result is explained. Shootout
  penalties never count as goals (`counts_as_goals`). `played_value_use` gives the first reason
  a value is not usable (not applicable, held definition, scheduled, awarded/abandoned, unknown
  status, missing or invalid value with no fallback, source or cross-provider hold); `outcome`
  (the played outcome) only for usable goal periods. `played_value_use = usable` is about the
  value only: standard oriented uses of the outcome go through `outcome_use_state`, which also
  requires an eligible `performance_use_state` (so an open or unknown status discrepancy and
  source holds apply) and unrestricted `home_away_use`.
- **Official results** (`slv_football__official_results`, fixture x evidence row): only an
  active, reviewed register row with a recognised concept (`official_result`,
  `score_at_interruption`), `authority_verified` level, typed values and an effective date is
  `verified`; `secondary_report` is a candidate; conflicting verified rows, unknown fixtures or
  concepts and invalid rows are held, never dropped or applied. Played, verified official and
  provider-reported values stay separate concepts (`played_relation`: e.g.
  `explained_concept_difference`; `fd_relation`: e.g. `fd_official_aligned`). A verified result
  never changes the played score or the fixture's performance eligibility, gives no settlement
  (`settlement_state` is always `unknown_no_settlement_source`) and no earlier availability:
  `observed_since` is the register row's first observation, `effective_date` the decision's date
  (`availability_basis = retrospective_reference_observation`).

## Participation, measurements and events

Models `slv_football__*` reading API-Football and the reference registers (and
`slv_football__fd_value_uses` reading Football-Data and the reference registers); the private
field registry rules (`slv_football__registry_fields`) read the reference registers only.

- **Registry gates** (`slv_football__registry_fields`, R-REG-01): each row of the private
  register `field_registry` is bound to source data by provider and source path through a
  generic catalogue (the provider paths of the source macros); the register's documentation
  columns never suppress a correctly defined field (`binding_note`); one active row per
  provider path is supported (several are all held, never one picked). `allowed_states` are the
  recorded states (a value outside them is `held_unexpected_state`); `usable_states` (optional
  column) are the states admitted for standard use: when the register declares the column, each
  row's list is used as written and a blank list holds the field (`held_usable_states_missing`,
  no inheritance); only when the column is not declared does the default `allowed_states` ∩
  {zero, positive, true, false, text_present} apply (`usable_states_source`
  `default_undeclared_column`). Diagnostic states (absent_key, null, blank, invalid,
  cast_failed, percent_sign_missing) are never usable. Tokens the runtime target cannot record hold the
  field (`held_state_vocabulary_mismatch`). The scope predicate is a conjunction of
  `provider =`, `source_record_type =`/`IN`, `status_short =`/`IN`, `fd_season_start =`/`IN`,
  `in_assessed_scope('<set>')` and `fd_header_present('<header>')`, parsed by fixed patterns into
  typed columns and never executed; anything else is held with its raw text. Per value
  (`<field>_use`): `usable`, the row's restricted use status (`held_definition`, `held_cohort`,
  `role_restricted`, `inferred`, `benchmark_restricted`, ...), `held_<reason>` or
  `unknown_<state>`; a held definition, cohort or raw-only field keeps that hold for every value,
  missing ones included. A logical inference needs a positive admission of the field
  (active, in scope, recorded state, an explicitly admitted use status), never just the absence
  of known hold names. Typed source values are never overwritten.
- **Fixture use context** (`slv_football__fixture_use_context`, API-Football + reference): the
  one shared per-use policy of a fixture: status eligibility, explicit source holds (several
  current list records, absence from the current list, list/detail team disagreement, a newer
  list status class), open or review-unknown status disputes (`performance_use_state`,
  `performance_eligible`) and orientation restrictions (`home_away_use`). The conformed fixtures
  and every participation, measurement, event and rollup use read it: a raw completed label
  alone never authorises an inference, per90, starter credit or count after known contrary
  evidence; an orientation restriction constrains oriented (home/away) uses only, never
  team-keyed provider totals; provider facts stay.
- **Participation** (`slv_football__player_participation`, fixture x team x positive provider
  player reference): lineup slots, statistics rows, substitution references and card events side
  by side (`evidence_categories`), XI over bench counted once, card-only never an appearance,
  the same id for both teams of a fixture held (`held_membership_conflict`); anonymous
  observations are never merged or matched by name or number. Reported minutes kept (no cap,
  fill or rounding) with context flags; the per90 gate and starter credit also need the team in
  the fixture, no membership conflict, one statistics row (per90) and an eligible fixture.
  `person_ref` differs from the provider reference only through an `identity_mappings` row that
  is active, verified, reviewed (reviewer, date), evidenced, without counter-evidence, with
  positive distinct ids and a supported scope containing the fixture
  (`competition=<id>/season=<year>` or `fixture=<id>`); unsupported or missing scopes,
  unreviewed rows, counter-evidence and several in-scope targets are held, rows outside the
  scope do not apply, candidates and rejected rows never merge; `player_ref` is always kept. **Roles** (`slv_football__player_roles`): nominal role from the
  lineup then statistics position; performed role `emergency_gk_verified` only from an active,
  valid, reviewed `role_evidence` row of that fixture, team and API player id (unknown start
  minute stays unknown). **Player-team-seasons** are transfer safe (one row per team).
- **Measurements** (`slv_football__team_measurements`, `slv_football__player_measurements`,
  `slv_football__fd_value_uses`): the gated source values plus the standard derivations:
  `saves_clean` (observed for a keeper context; an inferred 0 only from a reliable observed team
  0 with an eligible participating keeper, a usable statistics row, a resolved reference, a
  completed fixture and no contradicting keeper value; otherwise `not_filled_<reason>`),
  `passes_completed_inferred` (passes.accuracy as an inferred count where registered) and
  `passes_completion_pct_inferred` (operands promoted to numeric before any arithmetic, so no
  integer overflow; Postgres numeric division: terminating ratios exact, non-terminating ones at
  Postgres's division scale; never further rounded, clipped or capped; zero denominator not
  applicable; completed > total flagged unclipped and not usable), rating use (zero held,
  native precision, explicit usable states), role-aware conceded use. Percent values need the
  `%` marker. Football-Data prices keep their validity flag apart from the gate.
- **Events** (`slv_football__event_observations`, `_event_feeds`, `_team_event_counts`,
  `_player_event_counts`, `_card_candidates`): period-qualified counts by explicit counting
  rules (`count_rule_id`, one period scope and one variant each): raw (default; identical
  representations and rescinded cards kept) and adjusted (rescinded cards excluded) are separate
  rules; exact-duplicate elimination is an inactive research rule. Periods from the observed
  time shapes: up to 90 (stoppage included) regulation, 91-120 extra time on AET/PEN, shootout
  markers only on PEN; unknown, inconsistent or ambiguous minutes make the affected scopes
  unknown, never partial. A usable feed with no matching event is a recorded 0; an absent,
  empty (without reviewed evidence) or unusable feed is unknown. A matching event with an
  unknown or foreign team, a malformed event or an unrecognised detail holds the whole count;
  unresolved actors count for their team only; own-goal and assist person counts are held;
  card candidates never assert a dismissal sequence.
- **Rollups** (`slv_football__team_rollup_comparisons`): provider team figure beside the
  identified-player sum, same provider/fixture/team/period/measure/definition only, with the
  population, identified, unresolved, missing, observed and inferred portions; values of
  unresolved observations are shown apart (`unresolved_known_sum`) and never added to the
  identified total, so the unallocated gap stays visible; membership conflicts and fixture
  source holds are explicit; agreement or difference only with complete coverage; a saves inference made from the same team value is
  labelled agreement by construction; no residual attribution and no cross-provider fallback.
- **Research** (`slv_research__*`): empirical null-to-zero variants are not active (empty
  table); research counting rules are listed inactive with no value.

## Monitoring, timing and lineage

- **Structural pairs** (`slv_football__structural_pairs`, R-SCOPE-05; three sources): per
  competition-season, the observed REGULAR membership (teams of regular fixtures only; a team
  seen only in non-regular rounds or a league team list does not count), the internal
  expectation n(n-1) of oriented pairs, the exact missing and repeated oriented pairs and teams
  playing twice in one round. Flags only: nothing is invented, reversed or removed, and nothing
  certifies an external schedule or league table (that reconciliation is backlog). Not
  evaluable when the competition-season's fixture list has no valid complete check or a regular
  fixture lacks a team id. Its lineage is every conformed fixture of the competition-season
  (regular or not, with their round-classification evidence) plus the list scope check: the
  totals and the exclusion of non-regular fixtures depend on all of them.
- **Shot cohorts** (`slv_football__team_shot_cohorts`, R-SEM-06): per fixture x team, which team
  arithmetic the players' shots.total sum matched (`team_on_plus_off`, `team_total`, `both`,
  `neither`), only from complete typed components (a null component is never read as 0:
  `not_comparable_components_incomplete`). A cohort marker for the held cross-cohort shot policy
  (R-SEM-07), not a definition.
- **Cross-version event matching** (`slv_api_football__event_version_matches`, R-EVENT-13; API
  only): each current event of a changed detail is linked to the previous payload version's
  event with the same exact representation and occurrence rank (`matched_by_fingerprint_heuristic`,
  with the ordinal shift) or `unmatched`; every row is `heuristic_link_flagged`. Silver still
  rebuilds events from the current version; nothing is patched.
- **Research timing labels** (R-TIME-04/05) on the version models (`slv_api_football__fixture_versions`,
  `slv_football_data__match_versions` and the current matches): `observed_vs_kickoff`
  (`observed_before_kickoff`, `observed_after_kickoff`, or `not_applicable` without a payload or a
  kickoff instant) and `research_availability`: `verified_pre_decision` only when the version
  was first observed strictly before the kickoff cutoff on a verified clock (the API kickoff,
  `kickoff_basis`), `retrospective_association` at or after it, otherwise `unknown`. The
  Football-Data clock is a labelled Europe/London assumption, so an FD version before its assumed
  kickoff stays `unknown` (never verified). No lag is assumed (`assumed_lagged_availability` is
  never assigned) and backfilled history is never certified point-in-time. Odds rows take their
  match version's label.
- **Lineage (catalogue model 41)**: every derived model's contributors are normalised in a
  lineage model of its source set (`slv_lineage__football_contributors`,
  `__player_contributors`, `__fd_values_contributors`, `__registry_contributors`,
  `__api_contributors`, `__fd_contributors`); relations not flattened into contributors are
  explicit parent rows: `slv_lineage__player_parents` (measurement row -> its registry field set
  and use-context row) and `slv_lineage__registry_parents` (field set -> each exact member
  registry rule row and version). `registry_rows_hash` only checks the listed members; it never
  stands in for them.
- **Persisted audits** (`slv_audit__<set>__*`, catalogue models 42-47): see
  docs/contracts/audit.md.

## Reference registers

Register rows (ADR 0019) are typed like other values, enums validated (`<col>_valid`).
A row is usable (`is_active`) only if its register is declared in the latest valid manifest
and the row's last successful read used exactly that declaration. A register removed from the
manifest keeps its rows current in Bronze but they are `removed_from_manifest`; rows read
under an older declaration are `held_declaration_changed` until a successful read under the
new one; nothing is relabelled. Schema versions are exact numerics (any version the manifest
accepts is representable), with the raw label kept. Observed and active declarations, schema
versions, the
declaration version and the manifest snapshot are columns, so a manifest-only change is
visible even when no cell changed.

Registers used by the conformed stage (generic schemas; rows are private): `team_aliases`,
`competition_scopes` (key `fd_scope_key`: `fd_division`, `fd_season_start`, `competition_id`,
`season_year`, `mapping_version`, `status` active/retired, `reviewer`, `reviewed_at`,
`evidence_ref`), `round_classifications` (key `competition_id`, `season_year`, `round_raw`:
`round_class` regular/non_regular, `classification_version`, `status`, `reviewer`,
`reviewed_at`, `evidence_ref`), `fixture_discrepancies` and `official_result_evidence` (concept
`official_result` or `score_at_interruption`). Validity beyond types and enums (reviewed, in
scope, unique) is applied by the conformed models, which also read register rows as of each
evaluation point for link history.

## Rule references

Model and macro comments cite short rule ids. Their generic meaning (the full rule set, with
its private evidence, stays with the tenant):

| Id | Rule |
|---|---|
| R-LIN-01..05 | parent tuple on source rows; current vs history (absent kept in history); record and scope check clocks; derived rows with deterministic identity and contributors; audit rows with build provenance |
| R-AUDIT-01..03 | audit entries at the declared grain with explicit populations and coverage; persisted rule and dataset impact equal to plumber.audit; persisted rule selections |
| R-VAL-01, 04, 06 | value states; non-positive ids unresolved; shape checks hold values |
| R-REG-01 | unregistered fields kept raw and held; the private field registry gates standard use |
| R-REF-01 | reference registers validated and versioned |
| R-SRC-01 | API list/detail attribute precedence (this document, API-Football) |
| R-SCOPE-01..07 | round class; status class; unknown status held; completed-performance eligibility; structural pair monitoring on regular membership; reviewed discrepancies restrict dependent uses; scheduled status possibly stale |
| R-RESULT-01..09 | API primary played score; cross-provider agreement provenance; unexplained disputes held per period; periods distinct; shootout never goals; explained concept differences; half-time conflicts hold only half time; official results only from reviewed evidence; settlement unknown |
| R-RESULT-10..12 | team statistics provider-specific; FD internal consistency flags; no automatic FD fallback |
| R-ID-01, 02, 05, 08, 09, 11 | version-scoped observation keys; positive provider refs only; verified mappings only; names descriptive; event team kept raw; team blocks must belong to the fixture |
| R-EVENT-01..17 | event ordinal key; identical events flagged not deduplicated; period-qualified counting rules; research-only deduplication; card candidates; 'Substitution N' not an ordinal; feed usability; unresolved actors team-only; unknown team held; cross-version matching a flagged heuristic; provider counters separate; period assignment; shootout markers |
| R-PART-01..14 | participation evidence categories; XI over bench; minutes as reported; per90 gate; coverage flags; nominal vs performed role; cards are not participation |
| R-SEM-01..13 | saves inference and keeper reconciliation; role-aware conceded; passes.accuracy an inferred count and its percent; shot cohorts; team figure beside player rollup; xG provider-labelled; goals_prevented uninterpreted; rating 0 held, precision kept; research variants inactive |
| R-TIME-01..05 | API kickoff UTC canonical; FD clock with labelled London assumption; event time relative; research availability labels; observed-before-kickoff flag |
| R-ODDS-01..09 | long odds rules (this document, Football-Data) |
| R-MATCH-01..10 | API fixture anchor; normalised exact names and reviewed aliases; strict new links; review outcomes; kickoff and score as diagnostics; schedule changes keep a match; established link revalidation; identity changes held; link history from versioned inputs |

## Tests

Grain keys are unique (`plumber_unique_key`), class S rows carry their parent tuple, version
models keep a payload hash exactly when a payload exists. Conformed models also test their
invariants (`plumber_none_where`, `plumber_unique_key_where`): an FD record is established
with at most one API fixture, links use the source model's identity, shootout never goals, no
outcome or ordinary performance from held, awarded or abandoned rows, no settlement value,
contributors never duplicated; participation, measurement, event and rollup models test their
policy invariants (no inferred 0 without a reliable team 0, no usable zero rating, values only
with recorded counts, agreement only with complete coverage, research variants inactive); the
monitoring models theirs (cohort markers only from complete components, flags only when
evaluated, every cross-version link flagged); the audit tables the plumber.audit input
invariants. Behaviour is proven on synthetic data only: `plumber_fixtures.silver_cases`,
`plumber_fixtures.conformed_cases`, `plumber_fixtures.participation_cases` and
`plumber_fixtures.audit_cases` in the smoke stack (real acquisition, replay and dbt on Postgres;
the audit cases also compare every persisted audit table with plumber.audit) and the smoke
test's checks of the fixture tenants.
