# 0002. Licence: Apache-2.0

- Status: accepted
- Date: 2026-11-26

Plumber is released under the Apache License, Version 2.0.

## Context

Plumber is meant to be open source. The licence decides who can use, modify and host it,
and on what terms. It has to be chosen before the code is published.

## Options

1. **Apache-2.0**: permissive, with an explicit patent grant. Used by dlt, Dagster,
   dbt-core and Cube Core, which Plumber builds on.
2. **MIT**: permissive and shorter, but no explicit patent grant.
3. **AGPL-3.0**: copyleft that also covers network use; anyone hosting a modified
   Plumber as a service must publish their changes. Deters competing hosted offerings,
   but also deters some business users and contributors.

## Decision

Apache-2.0. It matches the licences of the core stack, is familiar to businesses, and the
patent grant protects users and contributors.

## Consequences

- Anyone may use, modify and host Plumber commercially, including as a competing service.
- Revenue can't depend on the code being closed: it has to come from hosting, setup,
  support or packaged content. What is open and what is paid is still to be decided.
- Contributions are accepted under the same licence.
