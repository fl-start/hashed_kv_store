## Unreleased

### Added

- **`deleteFile`, `renameFile` and `clear`: change files by path through the store.** `deleteFile(path)` deletes a file in the store's folder whose key is no longer known (a path kept elsewhere, or a file an older layout left), after any write to that file; a missing file is fine. `renameFile(from, to)` moves one, also after writes to `from`. `clear()` deletes everything in the folder: writes running or queued there fail with `KvAbortException`, and commits in flight end first. Paths outside the folder are refused.
- **Commands go to a worker by the file they touch**, not by key, so a write, a delete by key and a change by path to one file are handled in order by one worker, whichever store on an engine named it.
- **`writeTransferable`: write a value another isolate packed.** The `TransferableTypedData` goes to the write worker as it is, so a value made on worker A can pass through the calling isolate to the store without being copied or read there. The handle is consumed.
- **`KvWriteEngine`: one router and write-worker pool for several stores.** `KvWriteEngine.spawn()` starts the isolates once; `engine.open(rootDirPath: ...)` returns a `MultiIsolateKvStoreClient` for that folder that costs no isolates of its own. The same key in two stores never shares a write queue, an abort or a live subscription. Closing a store detaches only its folder (its temp-file sweep stops first, so the folder can be deleted right away); `engine.close()` closes every store on it, and a dead engine fails them all with `KvStoreClosedException`.

## 0.6.0

### Changed

- **Extensions are checked.** One with a path separator, `..`, a control or Windows-reserved character, or a trailing dot or space throws `ArgumentError` before anything touches the disk. One leading dot is still allowed and dropped.
- Reads with a signal run in the caller isolate like every other read, instead of going through the write worker.
- The folder isolate is gone: a write creates its value's folder when it finds it missing.

### Added

- Opening a store removes temp files older than an hour anywhere under the root, at most once a day, so a crash's leftovers go even if their key is never written again.

### Fixed

- An extension such as `....//....//x` could put a value outside the root, which Windows then wrote.
- Once a value's folder was deleted from outside the store, every later write to it failed until the store was reopened.
- A read with a signal waited behind writes on the same worker, 11-23 ms at the median under 16 writers against 0.3-0.5 ms for a direct read.
- An abort that arrived while a read waited for its next chunk ended the stream as though the value were complete. It now throws `KvAbortException`.
- One key's slow commit held up writes to every other key on the worker: 1.6 s for an unrelated write while a Windows reader blocked a rename.

## 0.5.0

### Changed

- **`wipeOnLayoutMismatch` now defaults to false.** A recorded layout version that differs from the package's throws `KvLayoutMismatchException` unless the caller asks for the wipe.
- `close()` no longer abandons calls in flight: writes whose data has all been sent finish first, and anything else throws the new `KvStoreClosedException`. Code that fires writes with `unawaited` needs to handle that error.
- If a store isolate dies, calls in flight throw `KvStoreClosedException` with the cause and the client reports `isClosed`, so a new one can be spawned.
- Minimum Dart SDK is now 3.6.

### Removed

- `writeIdlePurgeDuration` and the idle worker purge. The purge could never fire, and if it had, commands already on their way to the exiting worker would have been lost.

### Added

- `durable` on `writeFromStream`, `writeFromStreamDirect` and `KvDirectIo.writeFromStream`: the value has reached stable storage when the future completes.

### Fixed

- Missing, empty or unparsable layout metadata no longer deletes every stored value. It is rewritten through a temp file and the values are kept. A read that keeps failing throws without changing anything.
- Concurrent writers on one key (two clients, or two `KvDirectIo` instances) no longer share a temp file, which mixed their bytes, or delete each other's.
- A failed rename no longer deletes the existing value. Temp files are only treated as abandoned after an hour.
- `fsyncOnClose` flushed through a read-only handle, which Windows refuses with the error swallowed, so nothing was flushed. It now flushes through a writable handle, syncs the directory on POSIX, and uses `F_FULLFSYNC` on Apple platforms. A failed file flush fails the write.
- A disk error during a write no longer leaves a writer out of credits waiting forever, and the original error replaces `unknown writeId`.
- An abort sent right after a write opened could overtake it at the router, leaving that key stuck for every later write. Commands for one worker now keep their order, deletes included.
- Two live subscribers on one key no longer fail the write.
- A read with a signal on a missing key threw `KvWriteException`. It now throws `KvNotFoundException`, like every other read.

## 0.4.3

### Fixed

- A write whose file could not be created killed the write worker isolate:
  `File.openWrite()` starts the open in its consumer's constructor and nothing
  listens to that future until the first chunk arrives, so the failure surfaced
  as an uncaught async error. `errorsAreFatal` then took the worker down, and
  because sends to a dead `SendPort` are discarded, the failing write, every
  later write/delete routed to that worker, and `close()` all hung forever.
  The worker now creates the file eagerly so the error is reported to the
  caller as a `KvWriteException`, and keeps a listener on the sink's `done` so
  a failure after a successful open (e.g. a full or removed volume) is reported
  by `flush()`/`close()` instead of killing the isolate.

## 0.4.2

### Added

- Opt-in write-path tracing via `--dart-define=KV_STORE_TRACE=true` (`KvTraceWrite`, `developer.log` under `hashed_kv_store`)
- Slow-path logs (≥5s) for router folder ensure, worker open/write-end, and client open/end acks

## 0.4.1

### Added

- CI now runs `dart test` across Linux and Windows on x64 and ARM64, macOS on Apple Silicon (ARM64), plus on-device integration tests on an Android emulator and an iOS simulator (`example/integration_test`)

### Fixed

- `writeFromStream` aborted before it subscribed (e.g. while awaiting the open ack) now drains the input stream, so a caller-owned `StreamController` can `close()` without hanging
- CI dependency install no longer fails resolving the Flutter `example/` package on the Dart-only runner; `dart pub get --no-example` scopes resolution to the root package
- CI `dart analyze` scoped to `lib`/`test` so it no longer fails on the unresolved `benchmark/` and `example/` sub-packages

## 0.4.0

### Added

- `KvAbortController`, `KvAbortSignal`, and `KvAbortException` for cooperative cancellation
- Optional `signal` parameter on `writeFromStream`, `writeFromStreamDirect`, `readBytes`, `readBytesAll`, and `readStream`
- Router `abortWrite`, `openRead`, and `cancelRead` message handling
- Worker-routed cancellable reads when `signal` is provided on a spawned client

### Changed

- Write aborts route through router `abortWrite` (replaces direct client `writeAbort` on cancellation)
- Aborted truncate writes end live subscriptions and delete partial temp files

## 0.3.3

### Fixed

- `readStream` no longer chains `exists()` + `stat()` + `readAsBytes()`; uses optimistic `openRead()` (one syscall on hit)
- `readBytes(checkExists: true)` uses optimistic read instead of `exists()` + `readAsBytes()`

### Removed

- `smallFileReadThreshold` spawn/openReadOnly option (small-file `readStream` fast path caused a regression on Windows)

## 0.3.2

### Added

- `readBytes()`, `readBytesAll()`, and `readStream(checkExists: false)` for faster small-file reads
- `openReadOnly()` — read-only client without write isolates
- `writeFromStreamDirect()` and `deleteLocal()` for caller-isolate I/O
- LRU path cache (`pathCacheMaxEntries` on spawn/openReadOnly)
- Small-file `readStream` fast path via `readAsBytes` (`smallFileReadThreshold`, default 64 KiB)
- `KvDirectIo` exported for aligned direct disk I/O

### Changed

- `openWrite` registers write backpressure credits in the same round trip (no separate `registerCredits` hop)

## 0.3.1

### Added

- Layout version metadata (`.hashed_kv_meta.json`) written on spawn
- Automatic wipe of incompatible or legacy on-disk data when layout version mismatches
- `wipeOnLayoutMismatch` spawn option (default `true`) and `KvLayoutMismatchException` when disabled

## 0.3.0

### Added

- `close()`, `exists()`, and `listStoredPaths()` on `MultiIsolateKvStoreClient`
- Pure Dart example in `example/dart_only/`
- Export `HashedKvPath` from package entrypoint
- Stale truncate temp file cleanup before new overwrite writes

### Fixed

- Backpressure credit registration race (deadlock on large streams)
- Delete/subscribe hangs when write worker is respawning
- Write queue drain after open failure; `writeAbort` no longer fails queued writes
- Router worker-wait/retry and live subscription re-register on respawn
- Folder ensure deduplication in router

### Changed

- `KvWriteException` carries error type and stack trace when available
- Live subscriber chunks use `TransferableTypedData`
- Single SHA256 digest per `openWrite` via `HashedKvPath.pathsForKey()`
- CI runs on Ubuntu and Windows; OpenSpec validation uses `npx`
- Document append non-atomic semantics and I/O failure queue behavior

## 0.2.0

- Multi-isolate write architecture with per-key serialization and sharded workers
- Atomic truncate writes via temp file + rename
- Direct client-to-worker chunk routing with `TransferableTypedData`
- Write backpressure, configurable flush tuning, and optional best-effort `fsyncOnClose`
- `KvNotFoundException` / `KvWriteException` error types
- Delete commands queued behind active writes; worker respawn after idle purge
- Client stores `rootDirPath`; `readStream(key)` and `pathForKey(key)` convenience APIs

## 0.1.0

- Initial public package version

## 0.0.1

- Initial package scaffold
