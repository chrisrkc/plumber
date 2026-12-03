{{ plumber_model(requires_sources=['football_data']) }}
-- Model 15 (class L): one row per Football-Data CSV snapshot (division x season x fetch),
-- valid or not: the header as it arrived, encoding, row counts, issues, and each header's
-- class (identity, match_attribute, team_stat, odds_price, odds_line, padding, duplicate,
-- unregistered). Unregistered headers are listed; their values stay raw in the matches'
-- extra_columns_raw (R-REG-01). A header missing from a file means absent_key for that file's
-- rows, not a blank or zero (R-ODDS-09).
with snapshots as (
    select * from {{ source('football_data', 'snapshots') }}
),

headers as (
    select s.snapshot_id, h.value #>> '{}' as header, h.ordinality - 1 as header_ordinal
    from snapshots as s
    cross join lateral jsonb_array_elements(
        case when jsonb_typeof(s.envelope -> 'header') = 'array' then s.envelope -> 'header'
             else '[]'::jsonb end) with ordinality as h(value, ordinality)
),

classified as (
    select snapshot_id, header, header_ordinal, {{ fd_header_class('header') }} as header_class
    from headers
)

select
    s.snapshot_id,
    s.fetched_at,
    s.logical_key,
    s.labels ->> 'division' as fd_division,
    case when (s.labels ->> 'season') ~ '^[0-9]{4}$' then (s.labels ->> 'season')::int end as fd_season_start,
    s.valid,
    s.sha256,
    s.envelope -> 'header' as header_list,
    s.envelope ->> 'encoding' as encoding,
    {{ plumber_json_typed("(s.envelope -> 'rows')", 'bigint') }} as row_count,
    {{ plumber_json_typed("(s.envelope -> 'blank_rows')", 'bigint') }} as blank_rows,
    s.record_count,
    s.issues,
    (select count(*) from classified as c where c.snapshot_id = s.snapshot_id) as header_count,
    (select jsonb_object_agg(c.header_class, c.n) from (
        select header_class, count(*) as n from classified as c
        where c.snapshot_id = s.snapshot_id group by 1) as c) as header_class_counts,
    (select jsonb_agg(c.header order by c.header_ordinal) from classified as c
     where c.snapshot_id = s.snapshot_id and c.header_class = 'unregistered') as unregistered_headers,
    'football_data'::text as provider
from snapshots as s
