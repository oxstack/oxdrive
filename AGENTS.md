# AGENTS.md

Instructions for any agent (or human) working in this repository.

## Read first

`DESIGN.md` is the spec. Section 9 (invariants) outranks everything else in it. If a task conflicts with an invariant, stop and raise it instead of working around it.

## Where the project is

Phase 0. Done: workspace scaffold, OAuth2 PKCE + keychain. Next, in order:

1. `DriveApi` trait in `oxdrive-core`, with the real HTTP client (read calls only) and an in-memory `FakeDrive`.
2. Op-trace spike: logging passthrough `fuser` filesystem, traces committed under `tests/traces/`.
3. CI (`cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`) and `rust-toolchain.toml`.
4. Phase 1 slice: crawl → `items` → read-only mount → `ls`.

Do not start a later phase's work early. In particular: no upload code, no shared-drive tables, no macOS code before their phase.

## Code changes owed to the design review

The scaffold predates the 2026-12-04 revision of `DESIGN.md`. Bring it in line when you next touch each file:

- `model.rs`: `LocalItemId` becomes `i64` (SQLite rowid), not `Uuid`. Add `ContentVersion { head_revision_id, checksum }`. Add `sha256_checksum` and `parent_remote_id` to `ItemRecord`.
- `protocol.rs`: metadata methods (`list_children`, `get_item`, `enumerate_changes`) become synchronous. `fetch_content` returns a `ContentLease` that pins the blob, not a `PathBuf`. `commit_content` takes `ContentVersion`, not `Option<i64>`. Add `not_before`-style deferral to namespace ops when Phase 3 starts.
- `config.rs`: remove `userinfo.email` from `default_scopes`; read the email from `about.get`.
- `auth.rs`: on `invalid_grant` during refresh, print the Testing-status explanation from DESIGN.md Section 6.
- `oxdrive-ipc`: NDJSON framing, `Hello { protocol_version }` handshake, `TransferProgress` moved out of the `seq`-numbered event type, enums instead of `String` for `direction` and `policy`.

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
