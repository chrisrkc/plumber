-- What: Mart table fct_invoices: one row per invoice with its job, customer, status, payment
--   timing and amounts (EUR).
-- Why: Marts are the only tables the semantic layer reads (AGENTS.md; docs/adr/0007-modelling-dbt.md
--   and docs/adr/0009-semantic-layer-cube.md). This is the fact table behind the invoiced revenue
--   metric. It adds no logic of its own: it lists, column by column, what Cube may read from
--   the intermediate model.
-- Component: dbt builds it as a table in <tenant>_marts (dbt_project.yml), with SELECT granted to
--   cube_reader, via Dagster's dbt_models asset in the dagster-code container (asset key
--   marts/fct_invoices, group marts) or just dbt in the pipelines container. The cube service
--   then reads it as cube_reader: semantic/model/cubes/invoices.yml uses
--   <tenant>_marts.fct_invoices as sql_table, with the tenant from the API token, and the
--   finance view exposes it to the MCP server's get_metric tool.
-- Used by: semantic/model/cubes/invoices.yml; the relationships test to dim_customers and other
--   tests in _marts__models.yml; tests/assert_fct_invoices_reconcile_to_source.sql and
--   tests/assert_invoice_gross_equals_net_plus_vat.sql; scripts/smoke/smoke_test.py (row count
--   must equal raw dummy_invoices); pipelines/tests/test_definitions.py (lineage).
-- Uses: ref('int_invoices_joined_to_jobs').
-- One row per invoice. The fact table behind the invoiced revenue metric.
-- Columns Cube uses today: invoice_id, issued_date, invoice_status, job_type, customer_id and
-- net_amount (summed as invoiced_revenue). The other columns aren't used by Cube yet.

select
    invoice_id,
    invoice_number,
    job_id,
    customer_id,
    job_type,
    issued_date,
    due_date,
    paid_date,
    invoice_status,
    is_paid,
    -- Null while unpaid (see _intermediate__models.yml).
    days_to_pay,
    -- EUR, excluding VAT.
    net_amount,
    vat_rate,
    vat_amount,
    -- net_amount + vat_amount.
    gross_amount
from {{ ref('int_invoices_joined_to_jobs') }}
