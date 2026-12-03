# 0021. Conformed fixture links and their history from versioned inputs

- Status: accepted
- Date: 2026-12-01
- Accepted: 2026-12-02, after synthetic and private cache-only replay validation.

Cross-provider fixture links, the team crosswalk and their history are derived in dbt from the
versioned Bronze inputs, evaluated at every relevant observation point (each version observation
and successful check that can change a link input), with one code path for the current state and
the history.

## Context

Phase 2 links API-Football fixtures (the anchor) to Football-Data matches under strict, reviewed
rules: an explicit competition scope map and reviewed team aliases (private reference registers,
ADR 0019), same competition-season, oriented teams, same UTC date, exactly one candidate. An
established link must survive a legitimate reschedule, while an identity change must be held,
never silently re-linked; and the history of a link must be reproducible. Silver is rebuilt from
Bronze on every run (ADR 0017), so there is no stored "previous decision" to compare with, and
none may be invented: a history keyed on build or query time would change on every rebuild and
would claim knowledge the platform never had. Aliases and scope rows change too, and a
historical alias may only count while its version was valid and readable.

A first draft evaluated only at the end of each acquisition session. That is not lossless: within
one session a fixture's list record and its detail are observed at different times (a new list
record can establish a link that the later detail of the same session reschedules), and an
unchanged recheck can flip list/detail precedence without any new version.

## Options

1. Persist link decisions in a table that each run appends to (state outside Bronze).
2. Compute only the current links; no history.
3. Re-evaluate at session ends only (lossy, see above).
4. Re-evaluate the link rule at every relevant Bronze observation point and derive both history
   and current state from that evaluation.

## Decision

Option 4. Evaluation points are the Bronze times of every observation that can change a link
input: API fixture list and detail versions (absences included) and their successful checks,
team list versions (absences included: a team removed from a complete list, or every team of a
complete empty list) and the team list's complete-scope checks, FD match versions, and team alias / competition scope rows, their register
declarations and their successful reads. Two observations at the same Bronze time are one point;
no sub-timestamp order is invented. To keep this tractable the points are partitioned by API
competition-season (links only ever compare records of one competition-season): a partition holds
the fixtures that ever named it, its team list, the FD scopes any register row ever mapped to it,
and the register points; FD scopes that are not mapped at a point form their own partitions. Each
fixture and FD record is evaluated exactly once per point, in its home partition. Inputs are thin
typed projections of every version, joined to points by validity intervals; checks are intervals
too, so the check as of any point is exact.

At each point the crosswalk, the scope map and the candidate search run. A pair is
**established** at the first point where it was a strict link, if it is the earliest such pair of
both its FD record and its API fixture; a later strict pair of either is a reassignment conflict,
never a link. Revalidation compares the API identity with the identity it was established with
and with the FD record's current mapping; a schedule change is a current disagreement; known
identity counterevidence holds the link and is resolved only by a later positive agreement (a
point where the mapping can't be evaluated keeps it held). History rows are emitted when the
state or any relevant input or evidence changes, compared as a JSON array (no delimiter-joined
keys): selected versions, mapped teams and mapping states, candidate keys and count, every
candidate with its versions (selected or not), the API fixture's own version set and the reverse
uniqueness evidence (a single candidate's own other candidates and any established pair of the
counterpart); `valid_from` is always an evaluation point. The current links,
crosswalk and scope map are the latest evaluation of the same macro
(`macros/plumber_football.sql`), so the current state can never disagree with the history.

Every derived row lists its contributors as observations (version plus the exact check as of the
point), including scope checks that negative results rest on, non-selected candidates, register
rows and declarations; a retained link also lists the observations of its establishing
evaluation. The shared lineage helper (`macros/plumber_lineage.sql`) keeps one entry per distinct
observation, so the same version under two checks stays two exact check tuples.

Conformed models declare the sources they genuinely read (all three); there are no optional
source branches (ADR 0020 unchanged).

## Consequences

- History is reproducible from Bronze and never uses build or query time; a rebuild of unchanged
  Bronze gives the same rows (tested).
- Limits: outcomes under a superseded rule version are not recomputed (`derivation_rule` names the
  version); editing or invalidating Bronze ledger rows changes evaluation points like everything
  else.
- Cost: per partition, (fixtures + FD records + team records) x the partition's points, plus
  register rows x all distinct points. Measured only on synthetic data so far; to be measured on
  real data before any tuning. A partition with many observation times (for example one detail
  batch per fetch) grows linearly with them.
- A tenant needs all three sources for conformed models; with fewer it keeps its source models
  only.
