"""Audit foundation: evidence, impact summaries and reported-vs-rollup comparisons.

What: the public API of the audit library, re-exported from two modules:
      impact.py      AuditScope, RecordRef, AuditRule, Provenance, AuditEntry, Population,
                     RuleCoverage -> AuditSet.rule_impact() / dataset_impact() /
                     affected_records() rows
      comparison.py  MeasureContext, ReportedValue, ComponentRollup -> compare() row
    Every result is a frozen dataclass row with as_dict(); nothing is stored or served.
Why: the agreed audit and rollup requirements of the Phase 2 preparation decisions, as a
    reusable, tenant-neutral contract (docs/contracts/audit.md). It is library code only:
    no source, model, table, metric or tenant is defined here, so the zero-tenant and
    empty-catalogue states are unchanged. Silver/Gold audit models and any Cube/MCP serving
    of these rows wait for the Phase 2 and Phase 3 contracts.
Component: plumber package, plumber-pipelines image. Nothing imports it at startup.
Used by: pipelines/tests/test_audit_impact.py, test_audit_comparison.py; the synthetic
    demonstration scripts/smoke/fixtures/sources/plumber_fixtures/audit.py (`just smoke`).
Uses: the standard library and plumber.tenants (tenant id rule).
"""

from plumber.audit.comparison import (
    Aggregation,
    ComparisonRow,
    ComparisonStatus,
    ComponentRollup,
    Coverage,
    MeasureContext,
    Reconciliation,
    ReportedValue,
    compare,
)
from plumber.audit.impact import (
    AffectedRecordRow,
    AuditCategory,
    AuditEntry,
    AuditInputError,
    AuditRule,
    AuditScope,
    AuditSet,
    DatasetImpactRow,
    Population,
    Provenance,
    RateStatus,
    RecordRef,
    Resolution,
    RuleCoverage,
    RuleImpactRow,
)

__all__ = [
    "AffectedRecordRow", "Aggregation", "AuditCategory", "AuditEntry", "AuditInputError",
    "AuditRule", "AuditScope", "AuditSet", "ComparisonRow", "ComparisonStatus",
    "ComponentRollup", "Coverage", "DatasetImpactRow", "MeasureContext", "Population",
    "Provenance", "RateStatus", "Reconciliation", "RecordRef", "ReportedValue", "Resolution",
    "RuleCoverage", "RuleImpactRow", "compare",
]
