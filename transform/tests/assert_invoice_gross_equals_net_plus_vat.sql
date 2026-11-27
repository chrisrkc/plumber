-- What: Singular dbt data test: returns every invoice in fct_invoices whose gross_amount is not
--   net_amount + vat_amount. Any returned row fails the test.
-- Why: fct_invoices documents gross_amount = net_amount + vat_amount (_marts__models.yml) and
--   Cube's invoiced_revenue is defined on net. This keeps the invoice arithmetic honest so net and
--   gross figures never disagree (docs/adr/0007-modelling-dbt.md, Tests: invoice arithmetic).
-- Component: dbt; runs in `dbt build` after fct_invoices is built, in Dagster's dbt_models asset
--   (dagster-code container) or `just dbt` (pipelines container). Reads <tenant>_marts; writes
--   nothing.
-- Used by: dbt (every .sql file under tests/ is a singular test, see test-paths in
--   dbt_project.yml).
-- Uses: ref('fct_invoices').
-- Fails on any invoice whose gross amount isn't net + VAT.
-- Exact comparison is safe: all three are numeric(12, 2), not floating point.
select invoice_id, net_amount, vat_amount, gross_amount
from {{ ref('fct_invoices') }}
where gross_amount <> net_amount + vat_amount
