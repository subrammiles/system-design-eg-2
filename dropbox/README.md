# Dropbox / Google Drive

A runnable implementation of the "design a file sync service" problem:

> Save a file on one device → it appears on all your other devices → share folders with others

The hard parts get the most attention:
- **move as few bytes as possible:** a one-character edit to a 1 GB file must not re-upload 1 GB;
- **never lose an edit:** two devices editing offline, deletes racing edits, retries, crashes.

| Requirement | Built here as |
|---|---|
| Upload / download files | Files are split into **blocks** by **content-defined chunking** (rolling Gear hash, ~8 KB average here, MBs in production). Each block is stored in S3 under its **SHA-256**. The file itself is metadata: an ordered list of block hashes. |
| Don't re-upload what the server has | `POST /blocks/check` returns the hashes the server lacks, and only those are uploaded. A copy uploads **0 B**. The same photo from another user uploads **0 B**. Inserting 100 bytes at the start of a 1.5 MB file uploads **~3–10 KB** (fixed-size blocks would shift and re-upload everything). |
| Integrity | The server re-hashes every uploaded block (`HASH_MISMATCH` otherwise), and refuses a commit that points at blocks it doesn't have (`409 MISSING_BLOCKS` + the list). The client re-hashes every block it downloads. |
| Sync to other devices | A **journal** in Postgres: every change in commit order. Its id is the device's **cursor**. Devices hold a **long-poll** open, which a commit on *any* API instance wakes via Redis pub/sub. They then fetch the entries after their cursor and download only the blocks they don't have. |
| Concurrent edits | **Optimistic concurrency:** each commit says which revision it edited (`baseRev`). If someone else committed first, the late edit is saved as **"notes (phone's conflicted copy 2026-12-04).txt"**. Nothing is overwritten, and the user merges. An edit elsewhere wins over a delete. |
| Version history | Every journal row is a version. **Restore** commits the old block list as a new revision, so **no bytes move**. Deleted files are restorable too. |
| New device | Starts from a consistent **snapshot** (file list + cursor in one REPEATABLE READ transaction), not by replaying all history. |
| Sharing | **Namespaces** (home folders and shared folders) with owner / editor / viewer roles. A block is served only to users whose files reference it: a hash is an address, not a password. |

## Architecture

```
  laptop ─┐                         ┌──────────── api-1 / api-2 (stateless) ─────────────┐
  phone  ─┼── POST /blocks/check ──►│ block server:  check · PUT (verify sha256) · GET    │──► S3: b/{aa}/{sha256}
  tablet ─┘   PUT  /blocks/:hash    │                                                     │
              POST /ns/:ns/commit ─►│ metadata:  commit (baseRev → rev | conflicted copy) │──► Postgres
              GET  /ns/:ns/changes  │            journal (cursor) · files · history       │     journal, files,
              GET  /ns/:ns/longpoll │  long-poll waiters ◄── PSUBSCRIBE ns:* ◄────────────│◄──  blocks, members
                                    └─────────────────────────────────────────────────────┘
                                                commit ──► PUBLISH ns:{id} (Redis)
  device = src/client/device.js:  scan → chunk (CDC) → check → upload missing → commit → (long-poll) → pull → reassemble
```

| Component | Code |
|---|---|
| Content-defined chunking vs fixed-size, block hashing | [src/shared/chunker.js](src/shared/chunker.js) |
| API: blocks, commit with conflicts, journal, long-poll, history, sharing | [src/api/server.js](src/api/server.js) |
| Sync client (push, pull, conflicts, live mode) | [src/client/device.js](src/client/device.js) |
| Path safety, conflicted-copy names | [src/shared/paths.js](src/shared/paths.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Run it

```bash
docker compose up -d --build     # api :8370 + :8371, postgres :5457, redis :6408, s3mock
npm install && npm test          # CDC vs fixed-size on inserts/edits, dedupe, path safety, conflict names
npm run demo                     # every step asserts, ~10 s, re-runnable (devices are temp folders)
docker compose down -v
```

### Demo output

```

▶ Save on the laptop, appears on the phone (long-poll, across API instances)
  ✔ laptop uploaded 1.50 MB as 142 blocks; phone (long-polling api-2) had both files 464 ms after the commit

▶ Dedupe: a copy of a file uploads nothing
  ✔ 1.5 MB copy -> uploaded 0 B (every block already on the server) and downloaded 0 B (already on the phone)

▶ Delta sync: insert 100 bytes at the start of a 1.5 MB file
  ✔ content-defined chunking: uploaded 5.7 KB, phone downloaded 5.7 KB
  ✔ fixed-size chunks would have shifted: 193/193 blocks changed -> ~1.5 MB again

▶ Dedupe across users, but a block hash is not a key to someone else's data
  ✔ bob saves the same 1.5 MB photo -> uploaded 0 B (content-addressed storage is global)
  ✔ mallory asks for one of those blocks by hash -> 404 (served only if one of YOUR files uses it)

▶ Integrity: the server verifies every block and every commit
  ✔ upload whose bytes don't match its hash -> 400 HASH_MISMATCH
  ✔ commit pointing at a block never uploaded -> 409 MISSING_BLOCKS with the list to upload first

▶ Offline edits on two devices: nothing is lost, the loser becomes a "conflicted copy"
  ✔ laptop synced first -> notes.txt = "...bread" (rev 2)
  ✔ phone synced second (baseRev 1 is stale) -> its edit saved as "notes (phone's conflicted copy 2026-12-04).txt"
  ✔ both devices now have both files: the user merges them, no edit silently overwritten

▶ Version history and restore (no bytes move)
  ✔ history: revs 2 (laptop), 1 (laptop); restore rev 1 -> new rev 3 = the old block list, 0 B uploaded

▶ Delete syncs, and deleted files stay restorable
  ✔ phone deletes trip-copy.jpg -> gone from the laptop -> restored from history -> back on both

▶ Shared folder: editors sync both ways, viewers read only, strangers nothing
  ✔ alice writes plan.md -> bob (editor) receives it live -> bob edits -> alice receives his edit
  ✔ dave (viewer): read 200, write 403 READ_ONLY; mallory: 403 NOT_A_MEMBER

▶ A new device starts from a snapshot, not from the whole history
  ✔ tablet: 4 files (deleted ones skipped); downloaded 1.51 MB for 3 MB of files (shared blocks fetched once)

All checks passed.
```

## Design notes

- **Why split files into blocks at all.** Blocks make uploads resumable (a dropped connection
  loses one block, not the file) and parallel. They also make dedupe and delta sync possible,
  because the unit of transfer is "a block the other side doesn't have".
- **Why content-defined boundaries.** With fixed 4 MB blocks, inserting a byte near the start
  shifts every later boundary and every block hash changes. CDC cuts where the bytes match a pattern,
  so boundaries move *with* the content and re-synchronise after an edit. The unit test measures
  it: after a 100-byte insert, CDC changes ≤ 2 blocks and fixed-size changes all of them.
- **Why metadata and blocks are separate services.** Metadata is small, transactional and hot
  (Postgres; sharded by namespace at scale). Blocks are huge, immutable and write-once (object
  storage; never updated, so cacheable forever). Content addressing makes every block immutable:
  editing a file creates new blocks, it never changes old ones.
- **Why "upload blocks, then commit".** The commit is the atomic switch: until it succeeds, other
  devices see the old version in full. A half-uploaded file is invisible, and the server rejects
  a commit that references a missing block.
- **Why conflicted copies instead of merging or last-writer-wins.** The server can't merge a
  spreadsheet, and last-writer-wins silently destroys work. Keeping both and telling the user is
  the only safe default. (Google Docs avoids the problem with real-time collaborative editing;
  see operational transforms / CRDTs.)
- **Why long-poll.** It's simple, firewall-friendly and cheap when idle: a held request per
  device and nothing sent until something changes. At very large scale, a dedicated notification
  tier holds the connections (Dropbox ran a separate long-poll notification service).

## Bugs found while building it

1. **The phone deleted its own conflicted copy.** `push()` scanned the folder, committed changed
   files, and then deleted on the server every synced path missing from the scan. But the
   conflicted copy is created *during* the push, after the scan, so it looked "deleted locally". The
   demo caught it (the laptop never received the copy). Fix: check the disk again before any
   delete. Acting on a stale snapshot of the local folder is a classic sync-client bug.
2. **After a conflict, the device could miss the other version.** The pull had advanced its cursor
   past the other device's entry while skipping it (to protect the unpushed local edit), so it was
   never fetched again. Fix: after a conflict, the client fetches that path's latest version directly
   (`GET /ns/:ns/file`).
3. **Every request to a namespace answered 500.** The membership middleware was wrapped by the
   async-route helper, which didn't pass `next` along. It now forwards it.

## Simplifications

- **No garbage collection.** Blocks are never deleted. A real system reference-counts blocks
  across all versions it still keeps, and deletes unreferenced ones after the retention period.
- **Cross-user dedupe leaks information.** "Upload skipped" tells a user someone already has this exact file.
  Real systems scope dedupe per user or per team, or upload anyway, for privacy.
- No renames as first-class operations (a rename is a delete + an add, which moves no bytes thanks
  to dedupe), no case-insensitive paths, no compression or encryption of blocks, and no streaming of very large
  files (whole files are held in memory).
- The user is an `X-User` header (no authentication). The client's index lives in memory, where a real
  client keeps it in a local database so it survives restarts.
