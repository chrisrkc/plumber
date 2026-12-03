# 0028. Source-qualified semantic capabilities

- Status: accepted
- Date: 2026-12-03

Derive football catalogue availability from the authenticated tenant's enabled sources.

## Context

ADR 0020 builds Gold only for tenants enabling all required sources. A universal public
football view would advertise metrics for tenants without the corresponding Gold table.
Cube previously read only tenant filenames. Phase 3 must retain a valid empty catalogue.

## Options

1. Advertise every metric and fail on missing tables. Misrepresents capabilities.
2. Trust a capability flag in a client token. Allows stale/unreviewed capability claims.
3. Derive a narrow capability from mounted config during authentication (chosen).

## Decision

Cube reads the tenant id and required-source enablement for capability calculation,
using the YAML parser already shipped in the pinned Cube image. Python remains the canonical
validator. Parse failures, absent sources, disabled sources and invalid field types hide
football analytics. No file values enter errors. Token capability claims are overwritten.
The Cube build context is the repository root so the image can bake in the same committed
`config/defaults.yaml` as pipelines. Source defaults merge under listed tenant sources;
they never add a source. Null tenant source blocks mean empty settings, as in Python.
Changing committed defaults requires rebuilding both images under the normal `just up` flow.
Private cubes retain `public: false`; public views check the derived compile context flag.
Compiled model and orchestrator namespaces include tenant and capability state, so disabling
a source cannot select a previously enabled model/cache. No new environment variable or grant.

## Consequences

Source-only and zero-source tenants retain an empty football catalogue. Source enablement
still requires the ordinary pipeline/Dagster reload and Gold build before queries work;
capability alone does not assert that a first build has finished. Source lists currently
belong to tenant config, not shared defaults. Future capability families must specify their
requirements and receive isolation/config-change tests before exposure.
