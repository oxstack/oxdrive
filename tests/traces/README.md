# FUSE Op Traces

NDJSON syscall traces recorded with `oxdrive trace` against real Linux editors and file managers (Vim, VS Code, LibreOffice, Nautilus, Dolphin, thumbnailers, desktop indexers).

## Recording a Trace

```bash
mkdir -p /tmp/oxdrive-backing /tmp/oxdrive-mount
cargo run -p oxdrive-cli -- trace \
  --backing /tmp/oxdrive-backing \
  --mount /tmp/oxdrive-mount \
  --out tests/traces/<app>-<scenario>.ndjson
```

In another terminal, perform the save or browse action inside `/tmp/oxdrive-mount`, then stop the tracer (`Ctrl-C` or `fusermount3 -u /tmp/oxdrive-mount`).

These traces determine:
1. The exact caller-process deny-list for Phase 1 hydration policy (`DESIGN.md` Section 3).
2. Replay fixtures verifying Section 9 invariants 3, 4, and 8 for Phase 3 save coalescing.
