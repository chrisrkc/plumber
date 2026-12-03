-- What: Event counting definitions (R-EVENT-03..17):
--     football_count_rules()     the period-qualified counting rules: (count_rule_id, subject,
--                                measure, variant, period_scope, type, details, assist_required,
--                                status). Each rule has exactly one period scope and one variant.
--                                status: standard (counted), held (definition or attribution
--                                not established: shootout events, individual own goals, the
--                                generic assist field) or research_inactive (exact-duplicate
--                                elimination: named research option, never applied).
--     football_known_details()   recognised details per event type (anything else is
--                                unrecognized and holds the counts of its type, R-EVENT-05)
-- Why: counting rules are explicit data, not code branches; raw recorded events are the
--   default basis; adjusted counts (rescinded cards excluded) are separately named. Generic
--   provider vocabulary only (public API values), no tenant data.
-- Component: dbt macros.
-- Used by: models/silver/football/slv_football__team_event_counts.sql,
--   slv_football__player_event_counts.sql, slv_research__event_count_variants.sql.

{% macro football_count_rules() -%}
    {%- set goals = ['Normal Goal', 'Penalty', 'Own Goal'] -%}
    {%- set scoring = ['Normal Goal', 'Penalty'] -%}
    {%- set rules = [] -%}
    {%- set periods = ['REG', 'ET', 'REG_ET'] -%}
    {#- team rules: (measure stem, measure, type, details, variants) -#}
    {%- set team = [
        ('GOAL', 'team_recorded_goal_events', 'Goal', goals, ['RAW', 'DEDUP']),
        ('OWNGOAL', 'team_recorded_own_goal_events', 'Goal', ['Own Goal'], ['RAW']),
        ('PENGOAL', 'team_recorded_penalty_goal_events', 'Goal', ['Penalty'], ['RAW']),
        ('MISSPEN', 'team_recorded_missed_penalty_events', 'Goal', ['Missed Penalty'], ['RAW']),
        ('YELLOW', 'team_recorded_yellow_card_events', 'Card', ['Yellow Card'], ['RAW', 'ADJ', 'DEDUP']),
        ('RED', 'team_recorded_red_card_events', 'Card', ['Red Card'], ['RAW', 'ADJ', 'DEDUP']),
        ('SUBST', 'team_recorded_substitution_events', 'subst', none, ['RAW']),
        ('VAR', 'team_recorded_var_events', 'Var', none, ['RAW'])] -%}
    {%- for stem, measure, type, details, variants in team -%}
        {%- for v in variants -%}
            {%- for p in periods -%}
                {%- do rules.append(('ECR-T-' ~ stem ~ '-' ~ v ~ '-' ~ p, 'team', measure,
                    {'RAW': 'raw', 'ADJ': 'adjusted_rescinded', 'DEDUP': 'research_dedup_exact'}[v], p,
                    type, details, false,
                    'research_inactive' if v == 'DEDUP' else 'standard')) -%}
            {%- endfor -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- do rules.append(('ECR-T-SO-SCORED-RAW-SO', 'team', 'team_recorded_shootout_scored_events', 'raw', 'SO', 'Goal', ['Penalty'], false, 'held')) -%}
    {%- do rules.append(('ECR-T-SO-MISSED-RAW-SO', 'team', 'team_recorded_shootout_missed_events', 'raw', 'SO', 'Goal', ['Missed Penalty'], false, 'held')) -%}
    {%- set player = [
        ('GOAL', 'player_recorded_scoring_goal_events', 'Goal', scoring, ['RAW', 'DEDUP']),
        ('YELLOW', 'player_recorded_yellow_card_events', 'Card', ['Yellow Card'], ['RAW', 'ADJ']),
        ('RED', 'player_recorded_red_card_events', 'Card', ['Red Card'], ['RAW', 'ADJ'])] -%}
    {%- for stem, measure, type, details, variants in player -%}
        {%- for v in variants -%}
            {%- for p in periods -%}
                {%- do rules.append(('ECR-P-' ~ stem ~ '-' ~ v ~ '-' ~ p, 'player', measure,
                    {'RAW': 'raw', 'ADJ': 'adjusted_rescinded', 'DEDUP': 'research_dedup_exact'}[v], p,
                    type, details, false,
                    'research_inactive' if v == 'DEDUP' else 'standard')) -%}
            {%- endfor -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- do rules.append(('ECR-P-OWNGOAL-RAW-REG_ET', 'player', 'player_recorded_own_goal_events', 'raw', 'REG_ET', 'Goal', ['Own Goal'], false, 'held')) -%}
    {%- do rules.append(('ECR-P-ASSIST-RAW-REG_ET', 'player', 'player_recorded_assist_events', 'raw', 'REG_ET', 'Goal', none, true, 'held')) -%}
    {{ return(rules) }}
{%- endmacro %}


{% macro football_known_details() -%}
    {{ return({'Goal': ['Normal Goal', 'Own Goal', 'Penalty', 'Missed Penalty'],
               'Card': ['Yellow Card', 'Red Card']}) }}
{%- endmacro %}


{#- VALUES relation of the counting rules, optionally only some subjects/statuses. -#}
{% macro football_count_rules_values(subjects=['team', 'player'], statuses=['standard', 'held', 'research_inactive']) -%}
    (values
    {%- set ns = namespace(first=true) %}
    {%- for id, subject, measure, variant, period, type, details, assist, status in football_count_rules() if subject in subjects and status in statuses %}
        {% if not ns.first %},{% endif %}('{{ id }}', '{{ subject }}', '{{ measure }}', '{{ variant }}', '{{ period }}', '{{ type }}',
         {% if details %}array[{% for d in details %}'{{ d }}'{% if not loop.last %}, {% endif %}{% endfor %}]{% else %}null::text[]{% endif %},
         {{ 'true' if assist else 'false' }}, '{{ status }}')
        {%- set ns.first = false %}
    {%- endfor %}
    ) as rules (count_rule_id, subject, measure, variant, period_scope, event_type, event_details,
                assist_required, rule_status)
{%- endmacro %}
