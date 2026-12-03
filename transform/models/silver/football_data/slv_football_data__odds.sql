{{ plumber_model(requires_sources=['football_data']) }}
-- Model 14 (class S): long odds, one row per current FD match version x odds price header that
-- the file has (R-ODDS-01). Grain key: version_id + source_header (fd_scope_key and
-- fd_record_key identify the match). Each row keeps the raw header and raw cell, and parses the
-- header grammar: bookmaker family, market (1x2, asian_handicap, over_under), selection, phase
-- (pre_closing or closing; pre-closing is never called opening, R-ODDS-02) and line. An Asian
-- handicap price takes its phase's line (AHh pre-closing, AHCh closing; R-ODDS-03); a missing,
-- blank or malformed line holds the row from AH use. Avg and Max are market aggregates, never
-- executable single-bookmaker prices (R-ODDS-04). No capture time, availability or settlement
-- is claimed (R-ODDS-08). Pinnacle rows (families PS and P) dated on or after 2025-07-23 are
-- flagged, kept, and excluded from default benchmarks (R-ODDS-06); an unknown date is not
-- assumed outside that period. A price <= 1 is flagged, kept (R-ODDS-07). A header missing from
-- the file has no row (file headers, model 15); a blank cell is a row with state blank
-- (R-ODDS-09). Headers outside the grammar stay raw in matches.extra_columns_raw.
-- offset 0 keeps the planner from folding a subquery into its parent, so the values below are
-- computed once per match or cell (not again for every output column) without storing the rows.
with versions as (
    {{ plumber_versions('football_data', 'match') }}
),

-- one row per match: its date and both phase lines, shared by all its price cells
matches as (
    select m.version_id, m.source_scope_key, m.source_record_key, m.provider, m.source_record_type,
           m.payload_hash, m.version_first_observed_at, m.record_last_checked_at, m.record_check_state,
           m.payload,
           {{ fd_date("btrim(m.payload ->> 'Date')",
                      "(case when m.source_scope_key ~ '/[0-9]{4}$' then substring(m.source_scope_key from '/([0-9]{4})$')::int end)") }}
               as fd_date,
           {{ plumber_get('m.payload', 'AHh') }} as pre_closing_line_raw,
           {{ plumber_json_typed(plumber_get('m.payload', 'AHh'), 'numeric') }} as pre_closing_line,
           {{ plumber_value_state(plumber_get('m.payload', 'AHh'), 'numeric') }} as pre_closing_line_state,
           {{ plumber_get('m.payload', 'AHCh') }} as closing_line_raw,
           {{ plumber_json_typed(plumber_get('m.payload', 'AHCh'), 'numeric') }} as closing_line,
           {{ plumber_value_state(plumber_get('m.payload', 'AHCh'), 'numeric') }} as closing_line_state
    from versions as m
    offset 0
),

-- one row per price header the file has: its header parts and typed price
cells as (
    select m.version_id, m.source_scope_key, m.source_record_key, m.provider, m.source_record_type,
           m.payload_hash, m.version_first_observed_at, m.record_last_checked_at, m.record_check_state,
           m.fd_date, m.pre_closing_line_raw, m.pre_closing_line, m.pre_closing_line_state,
           m.closing_line_raw, m.closing_line, m.closing_line_state,
           c.key as source_header, c.value as price_raw,
           regexp_match(c.key, {{ fd_odds_regex() }}) as parts,
           {{ plumber_json_typed('c.value', 'numeric') }} as price
    from matches as m
    cross join lateral jsonb_each(m.payload) as c(key, value)
    where c.key ~ {{ fd_odds_regex() }}
    offset 0
),

parsed as (
    select
        c.*,
        c.parts[1] as bookmaker_family,
        case when c.parts[2] = 'C' then 'closing' else 'pre_closing' end as phase,
        case when c.parts[3] in ('H', 'D', 'A') then '1x2'
             when c.parts[3] in ('AHH', 'AHA') then 'asian_handicap'
             else 'over_under' end as market,
        case c.parts[3]
            when 'H' then 'home' when 'D' then 'draw' when 'A' then 'away'
            when 'AHH' then 'home' when 'AHA' then 'away'
            when '>2.5' then 'over' when '<2.5' then 'under'
        end as selection
    from cells as c
),

lined as (
    select
        p.*,
        case when p.market = 'asian_handicap'
             then case when p.phase = 'closing' then 'AHCh' else 'AHh' end end as line_header
    from parsed as p
)

select
    l.version_id,
    l.source_header,
    l.source_scope_key as fd_scope_key,
    l.source_record_key as fd_record_key,
    l.bookmaker_family,
    case when l.bookmaker_family in ('Avg', 'Max') then 'market_aggregate' else 'bookmaker_quote' end
        as price_kind,
    l.market,
    l.selection,
    l.phase,
    l.price_raw,
    l.price,
    -- a typed price has only a sign state; the shared macro names every other state
    case when l.price = 0 then 'zero'
         when l.price > 0 then 'positive'
         when l.price < 0 then 'negative'
         else {{ plumber_value_state('l.price_raw', 'numeric') }}
    end as price_state,
    case
        when l.price is null then null
        when l.price <= 1 then 'not_above_one'
        else 'valid_price'
    end as price_validity,
    'decimal_odds'::text as price_unit,
    case when l.market = 'over_under' then 'header' when l.market = 'asian_handicap' then 'line_header' end
        as line_source,
    l.line_header,
    case l.line_header when 'AHCh' then l.closing_line_raw when 'AHh' then l.pre_closing_line_raw end as line_raw,
    case when l.market = 'over_under' then 2.5::numeric
         when l.line_header = 'AHCh' then l.closing_line
         when l.line_header = 'AHh' then l.pre_closing_line
    end as line,
    case when l.market = 'over_under' then 'from_header'
         when l.line_header = 'AHCh' then l.closing_line_state
         when l.line_header = 'AHh' then l.pre_closing_line_state
    end as line_state,
    case
        when l.market <> 'asian_handicap' then 'not_applicable'
        when (case l.line_header when 'AHCh' then l.closing_line else l.pre_closing_line end) is null
            then 'held_missing_line'
        else 'line_present'
    end as ah_line_use,
    l.fd_date,
    (l.bookmaker_family in ('PS', 'P')) as is_pinnacle_family,
    case
        when l.bookmaker_family not in ('PS', 'P') then 'not_pinnacle'
        when l.fd_date is null then 'pinnacle_period_unknown'
        when l.fd_date >= date '2025-07-23' then 'pinnacle_flagged_period'
        else 'pinnacle_before_flagged_period'
    end as pinnacle_period_state,
    case when l.bookmaker_family = 'Avg' and l.phase = 'closing' then 'default_market_reference'
         when l.bookmaker_family = 'B365' and l.phase = 'closing' then 'named_bookmaker_comparison'
    end as benchmark_role,
    case when l.bookmaker_family in ('Avg', 'B365') and l.phase = 'closing' then 'benchmark_restricted'
         else 'standard' end as use_status,
    (l.bookmaker_family in ('PS', 'P')
     and (l.fd_date is null or l.fd_date >= date '2025-07-23')) as excluded_from_default_benchmarks,
    'provider_stated'::text as definition_status,
    l.provider, l.source_record_type, l.source_scope_key, l.source_record_key, l.payload_hash,
    l.version_first_observed_at, l.record_last_checked_at, l.record_check_state
from lined as l
