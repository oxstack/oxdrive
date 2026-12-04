# AGENTS.md

Instructions for any agent (or human) working in this repository.

## Read first

`DESIGN.md` is the spec. Section 9 (invariants) outranks everything else in it. If a task conflicts with an invariant, stop and raise it instead of working around it.

## Where the project is

Phase 0 complete (code & CI). Done:
- Workspace scaffold, OAuth2 PKCE + keychain (`userinfo.email` dropped, `invalid_grant` Testing-status diagnostics).
- `DriveApi` trait with real `DriveClient` + in-memory deterministic `FakeDrive` simulator (fault injection, change feed, revision history).
- `LocalItemId(i64)`, `ContentVersion`, sync metadata `ReplicaStore` + `ContentLease`, NDJSON `oxdrive-ipc` with `Hello` handshake and durable vs ephemeral events.
- Phase 0 SQLite migration v1 (`accounts` only).
- FUSE3 op-trace logger (`oxdrive trace`) ready to record editor/file-manager traces into `tests/traces/`.
- GitHub Actions CI (`cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`).

Next, in order:

1. Record real editor/file-manager op traces (`oxdrive trace`) into `tests/traces/` and verify `oxdrive auth login` against a real account.
2. Phase 1 walking skeleton: migration v2 (`cursors`, `items`, `dirents`, `blobs`, `local_changes`) → gap-free `My Drive` crawl → read-only FUSE3 mount → `ls`.
3. Phase 1 full: progressive hydration with `ContentLease`, LRU cache, caller-based hydration deny-list, `.gdoc` launchers, basic daemon IPC (`oxdrive status` / `ls`).

Do not start a later phase's work early. In particular: no shared-drive tables or macOS platform code before their phase.

## Hard rules

- **Schema:** a table is created by a migration in the phase that first uses it. Never edit a shipped migration; add a new one.
- **Core stays platform-free:** no FUSE, POSIX fd, or Apple types in `oxdrive-core`.
- **Drive access only through `DriveApi`.** No `reqwest` calls outside the real client implementation.
- **One SQLite writer** (the daemon). Every multi-row state change is one transaction.
- **Conflicts are decided by `head_revision_id` + checksum.** Never by the Drive `version` integer, never by `modified_time`.
- **Never delete or trash on the basis of absence** from a crawl page or a failed poll. Only an explicit `removed`/`trashed` change event removes anything.
- **Never upload over a remote revision you did not base on.** Make a conflict copy.
- **A read returns correct bytes or an error.** No zero-fill, no short reads presented as success.
- **Durability order matters.** Follow the commit order in DESIGN.md Section 3 exactly; do not reorder `fsync`/`rename`/transaction steps.
- **Tokens** (access and refresh) go to the OS keyring only. Never to logs, config files, test fixtures, or commits. The desktop OAuth client ID/secret may live in `config.toml` (Google does not treat a desktop client secret as confidential), but never in commits or logs.

## Testing

- Sync logic is tested against `FakeDrive` with property tests asserting the Section 9 invariants. A failing seed gets committed as a regression test.
- `wiremock` is only for the real HTTP client's request shape, pagination, and retries.
- Anything touching the save path must replay every trace in `tests/traces/`.
- Live probes (`oxdrive probe ...`) are manual. They must never run in CI and never run against an account without the user asking.
- A feature is done when its phase exit criteria in DESIGN.md Section 7 pass, not when it compiles.

## Working style

- Small PRs, one concern each. Run `cargo fmt`, `cargo clippy -D warnings`, `cargo test` before pushing.
- If Drive behaves differently from what DESIGN.md assumes, write the observed behaviour into DESIGN.md in the same PR as the code that depends on it.
- If you need to change an invariant, a phase boundary, or the data model, change DESIGN.md first in its own PR and get it approved.
- Prefer fewer mechanisms. If a general rule (for example the settle window) covers a case, do not add a special case next to it.
