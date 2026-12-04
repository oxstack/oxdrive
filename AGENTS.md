# AGENTS.md

Instructions for any agent (or human) working in this repository.

## Read first

`DESIGN.md` is the spec. Section 9 (invariants) outranks everything else in it. If a task conflicts with an invariant, stop and raise it instead of working around it.

## Where the project is

Phase 2 implemented (selective sync `pin`/`unpin`, bounded background hydration worker, ENOSPC guard, resumable IPC event stream). Done:
- Phase 0: Workspace scaffold, OAuth2 PKCE + keychain, `DriveApi` + `FakeDrive`, FUSE3 op-trace logger (`oxdrive trace`), GitHub Actions CI, live Drive v3 smoke & concurrency probes confirmed against a real account.
- Phase 1: SQLite migration v2, gap-free resumable `My Drive` crawl (tested live on 78k+ items), incremental `changes.list` poller, deterministic duplicate-name disambiguation, progressive hydration with `ContentLease` + LRU eviction, Linux read-only FUSE3 mount (`ReadOnlyDriveFs` with `st_blocks=0`, caller-based hydration policy, `.gdoc` launchers, kernel inode invalidation), daemon IPC, `oxdrive status|ls|sync|open`.
- Phase 2: SQLite migration v3 (`pin_rules`), recursive policy inheritance & overlapping pin/unpin reconciliation, `HydrationWorker` with bounded concurrency + optional bandwidth throttling + `ENOSPC` disk-pressure guard, resumable NDJSON Unix socket event stream (`SubscribeEvents { after_seq }` + ephemeral `TransferProgress`), CLI `oxdrive pin|unpin|pins|evict|watch`.

Next, in order:

1. Record real editor/file-manager op traces (`oxdrive trace`) into `tests/traces/` for Vim, VS Code, LibreOffice, Nautilus/Dolphin.
2. Phase 3: migration v4 (`generations`, `operations`), writable FUSE3 ops, settle window + op coalescing replay-tested against `tests/traces/`, dirty marker -> generation cut -> resumable upload queue, revision-based conflict recovery (`oxdrive conflicts`, `oxdrive sync --wait`), `systemd --user` service install.
3. Phase 4: Shared Drives, `Shared with me`, shortcuts, and per-operation capability enforcement.
4. Phase 5: `oxdrive-ui` GPUI app (Linux & macOS) + macOS mount backend.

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
