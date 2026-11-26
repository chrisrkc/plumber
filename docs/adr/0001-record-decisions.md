# 0001. Record decisions as ADRs in the repo

- Status: accepted
- Date: 2026-11-26

Stack and architecture decisions are recorded as numbered markdown files in `docs/adr/`.

## Context

Plumber is assembled from several tools, one per layer. Each choice has alternatives and
trade-offs that will be revisited (for example, when a real data source arrives). Contributors
and agents need to know why things are the way they are without asking.

## Options

1. Decision records in the repo, versioned with the code.
2. Decisions kept in an external wiki or notes tool.
3. No formal records; rely on commit messages.

## Decision

Option 1. One file per decision, numbered `NNNN-short-title.md`, from `0000-template.md`.
Every stack choice gets one. A changed decision gets a new ADR that supersedes the old one;
the old one is marked superseded, not rewritten.

## Consequences

- Decisions travel with the code and are reviewed in the same change.
- Small overhead per decision: a short file.
- External planning notes may link to ADRs but don't duplicate them.
