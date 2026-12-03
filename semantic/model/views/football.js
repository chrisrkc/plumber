// Capability is derived from mounted tenant config in checkAuth, never trusted from JWT input.
view('football', {
  public: COMPILE_CONTEXT.securityContext.footballAnalytics === true,
  description: 'Current retrospective regulation outcomes and their evaluated/eligible coverage. Not immutable forecast evidence.',
  cubes: [{
    joinPath: football_outcomes,
    includes: [
      'evaluated_fixtures', 'eligible_fixtures', 'excluded_fixtures',
      'home_wins', 'draws', 'away_wins', 'played_goals',
      'fixture_key', 'competition_key', 'season_year', 'home_team_key', 'away_team_key',
      'eligibility_state', 'evidence_id', 'analysis_kind', 'definition_version', 'kickoff',
    ],
  }],
});
