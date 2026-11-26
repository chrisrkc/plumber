-- Fails on any invoice whose gross amount isn't net + VAT.
select invoice_id, net_amount, vat_amount, gross_amount
from {{ ref('fct_invoices') }}
where gross_amount <> net_amount + vat_amount
