"""Pure Phase 3 domain calculations; no training, serving or release activation.

Implements the independent calculation boundary in ADR 0026. Callers must supply
versioned, eligible inputs; these helpers never read a provider or the warehouse.
"""
