# ADR-0175: The data root has an environment fallback

Date: 2026-12-16

Status: Accepted for 6.2.0.

## Context

A bank in a custom directory needs `--data-root` on every command and in every MCP client entry. The
2026-08-04 single-channel ruling removed all environment configuration, `AIRACCOON_DATA_ROOT` included
([findings](../work/records/indexed/2026-08-04-cli-config-findings.md)). ADR-0156 has since added
`AIRACCOON_LOG_LEVEL` as a fallback for a flag.

## Decision

The data root is `--data-root`, then `AIRACCOON_DATA_ROOT`, then `~/.ai-raccoon`. A blank value counts
as not given. `~` expands as it does for the flag. This amends the single-channel ruling for this one
boot parameter; settings stay in the settings table.

- A symlink from `~/.ai-raccoon` needs no code, but each user must move their bank by hand.
- A configuration file was not chosen: it needs its own fixed location and adds a channel.

## Consequences

- The parser expands the resolved root once; every consumer reads `RootCliOptions.DataRoot`.
- A spawned backend gets `--data-root` from its parent, so parent and backend use one bank.
- A process that does not inherit the variable uses the default root. macOS applications started from
  the Dock or Finder do not read shell profiles.
- An environment root with no bank is treated as a custom root: the bare launch and the verbs that go
  through the server, `encryption list` and `encryption unset` do not create a bank there unless an
  encryption sidecar exists (this amends ADR-0106 D4); of the `encryption` commands only
  `bitwarden` and `1password` can, because they set up a new bank. Run `racmem serve` once
  first, or `racmem --install-scope project serve` for project scope.
