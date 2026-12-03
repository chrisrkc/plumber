# Synthetic reference registers (test fixtures only)

Synthetic manifest and CSV states for the `reference` source
(`pipelines/src/plumber/sources/reference.py`, `docs/contracts/reference.md`). No real
register, alias, evidence or provider data. Tests copy a state into
`<reference root>/<tenant>/`; nothing reads this folder directly as a reference root.

| Path | What |
|---|---|
| `states/a/` | State A for `smoke_alpha`: `codes` (key `code`, 3 rows: a quoted comma, a padded value, a multi-line cell, a non-ASCII value, an empty cell) and `pairs` (compound key `left`, `right`, 2 rows). |
| `states/b/` | State B: `codes` X1 changed, X2 removed, X4 added, schema version 1 → 2 (a manifest revision); `pairs` header only (a complete, authoritative empty register: both rows become absent). |
| `states/cross_tenant/` | A manifest naming `smoke_beta`, to be placed in `smoke_alpha`'s folder: refused, no register read. |
| `other_tenant/` | `smoke_beta`'s folder (beta doesn't enable the source): its marker value must never appear in any Bronze table or cache. |

Expected history for A → A → B → A (codes / pairs / manifest declarations): A: 3 new / 2 new /
2 new; A again: nothing new (an unchanged successful check); B: X1 changed, X2 absent, X4 new /
2 absent / codes declaration changed; A: X1 changed (back to the first payload), X2
reappeared, X4 absent / 2 reappeared / codes declaration changed.

Used by `pipelines/tests/test_reference.py` (copied into the test image at
`/opt/plumber/fixtures/reference`) and by `scripts/smoke/smoke_test.py` (mounted read-only into
the smoke runner, which copies states into the smoke stack's own `reference` volume, mounted
read-only into its `dagster-code`).
