# mihomo-smartlite

Personal patch set on top of [MetaCubeX/mihomo](https://github.com/MetaCubeX/mihomo) stable releases.

- `smartlite` branch: upstream stable tag + the patch commits (rebased automatically).
- `smartlite-ci` branch (default): CI workflows and docs only.
- Before 2026-12-15 the repository was `mihomo-rx` and the branches `rx` / `rx-ci`.
- Releases: `v<upstream>.<y>-smartlite` (SmartLite), e.g. `v1.19.35.1-smartlite` = SmartLite 1 on upstream v1.19.35.
  `y` is our own version (`SMARTLITE` in `sync.yml`), independent of upstream: a new upstream release keeps it,
  a change of ours bumps it. Assets: linux-amd64 (v1 `compatible` and v3), windows-amd64-v3, darwin-arm64.
  Releases before 2026-12-14 were `rx-v<upstream>.<n>`.
- Tags `v*` are created by the sync job only (see the comment in `sync.yml`).

New optional fields, ignored by upstream cores:
- `url-test`: `score-window`, `fail-penalty`, `recheck` (see `docs/PLAN.md`).
- `fallback`: `failover`, `failover-timeout`, `degrade`, `good-delay`, `recover-interval`, `recover-checks`,
  `recover-hold`, `slow-delay`, `slow-good-delay`.

License: GPL-3.0, same as upstream.
