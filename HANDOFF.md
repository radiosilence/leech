# leech: handoff

This note takes over development of leech (github.com/radiosilence/leech) from an earlier session. Read `CLAUDE.md` and `README.md` first: they hold the layout and the conventions.

## Where it is

- **Latest release: v0.0.6** (commit e0494c6 on main). CI is green on Linux and macOS, and the release has binaries for Linux, macOS and Windows. Releases since 0.0.1 have shipped quickly so the owner can try them out.
- **0.0.6 adds roaming sessions.** A transfer is meant to behave like a BitTorrent client: both machines can drop off the network, move to another one and come back, and the transfer carries on without any process restarting. Issue #5 holds the spec; it is largely implemented but still open.
- **A field test is running on the owner's laptop.** An agent there is pushing and pulling test data to and from the owner's server and injecting faults:
  - it kills and freezes leech's ssh child;
  - it blocks leech's traffic with a per-app firewall;
  - it kills the host's session process;
  - it tests takeover and watch mode.

  It will file one issue on this repo titled "Field test: roaming sessions (v0.0.6)", and separate issues for distinct bugs. **The first job is to triage that report:** reproduce each failure in a test where you can, then fix it.

## How roaming works (0.0.6)

The pieces:

- **Host session.**
  - The client starts `leech serve --stdio --session <id>`. The hidden flags `--session`, `--attach` and `--unlink` are in `crates/leech/src/main.rs`, and the code is in `crates/leech/src/serve.rs`, module `session`.
  - That process forks before the tokio runtime starts, calls setsid and forks again. The daemon owns the worker and listens on a Unix socket:
    - normally `~/.cache/leech/sessions/<id>.sock`;
    - `/tmp/leech-$UID/` if that path would be too long for a socket path on macOS. That directory must be owned by the user and mode 0700.
  - The daemon's stderr goes to `<id>.log`.
  - SSH then runs only a relay between its stdio and the socket.
  - The session lingers for 24 h with no client attached (`LEECH_LINGER` overrides that, for tests). A connection that sends nothing for 90 s is dropped (`LEECH_SERVE_SILENCE`).
  - Replies are kept and deduplicated by request id, up to 1024 of them.
  - `Request::Bye` ends the session.
  - When a receive starts, the session writes `<id>.root`. Any other session with the same destination is sent Bye, so the newest wins.
- **Client** (`crates/leech/src/remote.rs`).
  - `supervise()` reads the replies. When the connection hits EOF, it reconnects with `--session <id> --attach`, backing off from 1 s up to 30 s, with no limit on attempts.
  - It then resends the requests still pending, ordered by id.
  - The client sends a blank line every 15 s as a heartbeat.
  - If the host answers `LEECH-NOSESSION` (error `Gone`), the run starts again from the partial files instead.
  - `close()` sends Bye.
- **Protocol** is `leech/3`, defined in `crates/leech/src/proto.rs`.
- **Data plane** (`crates/leech-engine`).
  - The engine redials known addresses forever, with backoff capped at 30 s, and resolves the host's name again on each dial.
  - `Route::Fallback { first, patience, then }` tries a direct connection and, after 5 s, falls back to `ssh -W 127.0.0.1:<port>`.
  - The stall watchdog in `sync.rs` now warns and keeps waiting rather than restarting.
  - `--retries` defaults to unlimited, and the failure count resets whenever data moves.

## Known gaps

- **Data-plane drops are not tested.** No integration test covers the BitTorrent connections dropping mid-run. The tests in `crates/leech/tests/cli.rs` cover only the control side, using the fake ssh in `crates/leech/tests/bin/ssh`.
- **Finding the host depends on DNS.** After a network change, the host is found again only if its SSH name still resolves to it (for example, Tailscale MagicDNS).
- **Never run against long outages.** Nothing has been tested against an outage of hours or days.
- **The 24 h linger is fixed.** There is no `--linger` flag; one has not been requested.

## Backlog

- **The field-test report** (above) comes first.
- **MCP server (`leech mcp`).** It is mentioned in the README but not written. The plan is a GraphQL-style schema with query tools, in `crates/leech`.
- **A broader review and documentation pass.**
- **Open issues:**
  - #1: QUIC and hole punching.
  - #2: a cache of piece hashes on the receiving end.
  - #3: two-way `--sync`. The owner wants the ergonomics designed before anything is built.
  - #4: watch mode with a remote source, or one session kept across watch cycles.
  - #5: roaming. Close it, or update it, once the field test confirms the design.
- **Later:** rclone-style backends behind `leech-backend::Backend`.

## Conventions this owner cares about

- **Pushing:** straight to main is fine. Never push tags. Make a PR only when asked.
- **Commits** are signed (`git commit -S`).
- **Changelog:**
  - Every change adds one fragment, `changelog.d/unreleased/<section>/<pr>-<slug>.md`; use `0` as the PR number when there is no PR. Run `mkdir -p` first: a release empties those directories.
  - Never hand-edit `CHANGELOG.md`.
- **Docs:** update the README and docs alongside every change, in formal, neutral prose.
- **Release:**
  1. Bump `version` in the root `Cargo.toml`.
  2. Run `cargo update --workspace`.
  3. Run `python3 scripts/changelog.py --release X.Y.Z`.
  4. Commit as "release: vX.Y.Z" and push to main. CI builds and publishes the release.
  5. Check with `gh api repos/radiosilence/leech/releases/latest --jq .tag_name`.
- **Checks:** `just` may not be installed. If not, run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test`.
- **Don't touch the system SSH setup.** Never set up a system sshd or edit `/etc/ssh`. Tests use the fake ssh.
- **Follow-ups go in GitHub issues** assigned to radiosilence, each ending with the Claude Code footer.
- **The repo is public.** Keep hostnames, usernames and IPs out of commits and issues.
- **Tone:** be direct and critical; say so when something is shaky rather than oversell it.
