-- What: Staging view stg_dummy__invoices: one row per invoice from the raw dummy_invoices table,
--   with explicit names and types.
-- Why: Staging rule: one model per source table, rename and cast only, no business logic
--   (AGENTS.md, docs/adr/0007-modelling-dbt.md). Downstream models read this view, never raw.
-- Component: dbt; built as a view in <tenant>_staging (dbt_project.yml) by Dagster's dbt_models
--   asset in the dagster-code container (asset key staging/stg_dummy__invoices, group staging,
--   checked by pipelines/tests/test_definitions.py) or by just dbt in the pipelines container.
--   Not readable by Cube (no grants on staging).
-- Used by: int_invoices_joined_to_jobs.sql (ref) and its unit test in _intermediate__models.yml.
--   Tests on its columns are in _dummy__models.yml.
-- Uses: source('dummy', 'invoices') = <tenant>_raw.dummy_invoices (_dummy__sources.yml), loaded
--   by dlt from pipelines/src/plumber/sources/dummy.py.
-- Explicit column list: downstream models see only these, never extra columns dlt adds to raw
-- tables. Casts restate the types the dlt source declares. Amounts are EUR, 2 decimals.
select
    invoice_id::bigint              as invoice_id,
    -- Human-readable number, e.g. INV-000001.
    invoice_number::text            as invoice_number,
    job_id::bigint                  as job_id,
    issued_date::date               as issued_date,
    due_date::date                  as due_date,
    -- Null while the invoice is unpaid.
    paid_date::date                 as paid_date,
    -- Renamed from the generic `status`: sent, paid or overdue.
    status::text                    as invoice_status,
    -- Excluding VAT. The basis of Cube's invoiced_revenue metric.
    net_amount::numeric(12, 2)      as net_amount,
    -- A fraction, e.g. 0.1350 for 13.5%.
    vat_rate::numeric(5, 4)         as vat_rate,
    vat_amount::numeric(12, 2)      as vat_amount,
    -- net_amount + vat_amount; tests/assert_invoice_gross_equals_net_plus_vat.sql checks it.
    gross_amount::numeric(12, 2)    as gross_amount
from {{ source('dummy', 'invoices') }}
