# mihomo-rx

Personal patch set on top of [MetaCubeX/mihomo](https://github.com/MetaCubeX/mihomo) stable releases.

- `rx` branch: upstream stable tag + the patch commits (rebased automatically).
- `rx-ci` branch (default): CI workflows and docs only.
- Releases: `rx-v<upstream>.<n>`, linux-amd64 only, asset names match upstream.

New optional `url-test` fields (ignored by upstream cores): `score-window`, `fail-penalty`, `recheck`. See `docs/PLAN.md`.

License: GPL-3.0, same as upstream.
