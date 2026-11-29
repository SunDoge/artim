# Artim contributor notes

- Keep published catalogs, blobs, and snapshots immutable.
- Never update `HEAD` until every referenced immutable file has been written and verified.
- Digests cover the exact persisted bytes; verify the stored JSON bytes directly.
- Errors use `snafu` and should retain actionable path/operation context.
- Real cloud integration tests must remain opt-in.
