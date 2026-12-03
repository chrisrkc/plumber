{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- One current retrospective regulation-outcome candidate per conformed fixture.
-- Exclusions remain visible in the denominator; no fallback to official results.
{{ plumber_fixture_outcome(ref('slv_football__fixtures'), ref('slv_football__played_scores')) }}
