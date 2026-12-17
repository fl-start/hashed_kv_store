import 'dart:async';
import 'dart:isolate';
import 'dart:io';
import 'dart:typed_data';

import 'package:path/path.dart' as p;

import 'hashed_kv_path.dart';
import 'kv_commit.dart';
import 'kv_exceptions.dart';
import 'kv_fsync.dart';
import 'kv_trace.dart';

typedef _Cmd = Map<String, dynamic>;

class _WriteContext {
  final IOSink sink;
  final String key;
  final String ext;
  final File targetFile;
  final File? tempFile;
  final bool durable;
  DateTime lastFlushAt;

  _WriteContext({
    required this.sink,
    required this.key,
    required this.ext,
    required this.targetFile,
    this.tempFile,
    required this.durable,
    required this.lastFlushAt,
  });
}

class _QueuedWrite {
  final String key;
  final String ext;
  final bool truncate;
  final bool durable;
  final SendPort replyPort;
  final String? filePath;
  final SendPort? creditPort;
  final int writeRequestId;

  _QueuedWrite({
    required this.key,
    required this.ext,
    required this.truncate,
    required this.durable,
    required this.replyPort,
    required this.writeRequestId,
    this.filePath,
    this.creditPort,
  });
}

class _QueuedDelete {
  final String key;
  final String ext;
  final SendPort replyPort;
  final String? filePath;

  /// Set for a rename by path: the file moves here instead of being deleted.
  final String? renameTo;

  _QueuedDelete({
    required this.key,
    required this.ext,
    required this.replyPort,
    this.filePath,
    this.renameTo,
  });
}

List<int> _chunkFromMessage(Object? raw) {
  if (raw is TransferableTypedData) {
    return raw.materialize().asUint8List();
  }
  return (raw as List).cast<int>();
}

void kvWriteWorkerIsolateEntry(List<dynamic> args) async {
  final String rootDirPath = args[0] as String;
  final SendPort initPort = args[1] as SendPort;
  final int folderHierarchyLevels = args[2] as int;
  final int workerIndex = args[3] as int;
  final bool fsyncOnClose = args[4] as bool;
  final int flushThresholdBytes = args[5] as int;
  final int flushIntervalMs = args[6] as int;

  final cmdPort = ReceivePort();
  initPort.send(cmdPort.sendPort);

  final subscribers = <String, List<SendPort>>{};
  final activeWriteIdForKey = <String, int?>{};
  final pendingWritesForKey = <String, List<_QueuedWrite>>{};
  final pendingDeletesForKey = <String, List<_QueuedDelete>>{};
  final writes = <int, _WriteContext>{};
  final creditPortsForWrite = <int, SendPort>{};
  final writeRequestIdForWriteId = <int, int>{};
  // Why a write failed, kept until its writer asks with writeEnd or gives up.
  final failedWrites = <int, Map<String, dynamic>>{};
  // Commits running beside the command loop; see 'writeEnd'.
  final committing = <Future<void>>{};
  // The writes those commits publish, so a change by path finds them.
  final committingWrites = <int, _WriteContext>{};

  var nextWriteId = 1;

  String chanId(String key, String ext) => '$key::$ext';

  File fileFor(String key, String extension, {String? filePath}) {
    if (filePath != null) return File(filePath);
    return File(
      HashedKvPath.pathForKey(
        rootDirPath,
        key,
        extension,
        folderHierarchyLevels,
      ),
    );
  }

  Future<void> deleteKey(String key, String extension,
      {String? filePath}) async {
    final file = fileFor(key, extension, filePath: filePath);
    if (await file.exists()) {
      await file.delete();
    }
  }

  /// Deletes the file at [path], or moves it to [renameTo].
  Future<void> changeFile(String path, String? renameTo) async {
    if (renameTo == null) {
      try {
        await File(path).delete();
      } on FileSystemException catch (e) {
        if (!kvIsPathNotFound(e)) rethrow;
      }
      return;
    }
    await Directory(p.dirname(renameTo)).create(recursive: true);
    await kvPublishTempFile(File(path), File(renameTo));
  }

  /// The key and extension of a write, running, committing or queued, to
  /// the file [pathId] names ([kvPathId]).
  ({String key, String ext})? writeToPath(String pathId) {
    for (final ctx in [...writes.values, ...committingWrites.values]) {
      if (kvPathId(ctx.targetFile.path) == pathId) {
        return (key: ctx.key, ext: ctx.ext);
      }
    }
    for (final queue in pendingWritesForKey.values) {
      for (final queued in queue) {
        final file = fileFor(queued.key, queued.ext, filePath: queued.filePath);
        if (kvPathId(file.path) == pathId) {
          return (key: queued.key, ext: queued.ext);
        }
      }
    }
    return null;
  }

  void notifySubscribers(String key, String ext, List<int> chunk) {
    final subs = subscribers[chanId(key, ext)];
    if (subs == null) return;
    final bytes = chunk is Uint8List ? chunk : Uint8List.fromList(chunk);
    for (final sp in subs) {
      // A transferable can only be sent once, so each subscriber gets its own.
      sp.send(TransferableTypedData.fromList([bytes]));
    }
  }

  void endChannel(String key, String ext) {
    final subs = subscribers.remove(chanId(key, ext));
    if (subs == null) return;
    for (final sp in subs) {
      sp.send(null);
    }
  }

  Future<void> maybeFlush(_WriteContext ctx, int chunkLength) async {
    final now = DateTime.now();
    if (chunkLength >= flushThresholdBytes ||
        now.difference(ctx.lastFlushAt).inMilliseconds >= flushIntervalMs) {
      await kvFlushSink(ctx.sink);
      ctx.lastFlushAt = now;
    }
  }

  Future<void> cleanupWriteContext(_WriteContext ctx) async {
    try {
      await kvFlushSink(ctx.sink);
    } catch (_) {}
    try {
      await ctx.sink.close();
    } catch (_) {}
    if (ctx.tempFile != null && await ctx.tempFile!.exists()) {
      try {
        await ctx.tempFile!.delete();
      } catch (_) {}
    }
  }

  Future<void> failChannel(String key, String ext, Object error) async {
    final k = chanId(key, ext);
    activeWriteIdForKey[k] = null;

    final queuedWrites = pendingWritesForKey.remove(k) ?? [];
    for (final queued in queuedWrites) {
      kvSendError(queued.replyPort, error);
    }

    final queuedDeletes = pendingDeletesForKey.remove(k) ?? [];
    for (final queued in queuedDeletes) {
      kvSendError(queued.replyPort, error);
    }

    endChannel(key, ext);
  }

  Future<void> cleanupStaleTempFiles(File targetFile) async {
    final parent = targetFile.parent;
    if (!await parent.exists()) return;

    final prefix = '${targetFile.path}.';
    final cutoff = DateTime.now().subtract(kvStaleTempAge);
    await for (final entity in parent.list()) {
      if (entity is! File) continue;
      final name = entity.path;
      if (name.startsWith(prefix) && name.endsWith('.tmp')) {
        try {
          if ((await entity.lastModified()).isBefore(cutoff)) {
            await entity.delete();
          }
        } on FileSystemException catch (_) {}
      }
    }
  }

  Future<_WriteContext> openWriteContext({
    required String key,
    required String ext,
    required bool truncate,
    required bool durable,
    String? filePath,
  }) async {
    final targetFile = fileFor(key, ext, filePath: filePath);
    final now = DateTime.now();
    if (truncate) {
      await cleanupStaleTempFiles(targetFile);
      final tempFile = File(kvNewTempPath(targetFile.path));
      return _WriteContext(
        sink: await kvOpenSink(tempFile, mode: FileMode.write),
        key: key,
        ext: ext,
        targetFile: targetFile,
        tempFile: tempFile,
        durable: durable,
        lastFlushAt: now,
      );
    }

    return _WriteContext(
      sink: await kvOpenSink(targetFile, mode: FileMode.append),
      key: key,
      ext: ext,
      targetFile: targetFile,
      durable: durable,
      lastFlushAt: now,
    );
  }

  Future<void> completeWriteContext(_WriteContext ctx) async {
    await kvFlushSink(ctx.sink);
    await ctx.sink.close();

    final durable = ctx.durable || fsyncOnClose;
    final tempFile = ctx.tempFile;
    if (durable) await kvSyncFile(tempFile ?? ctx.targetFile);
    if (tempFile != null) await kvPublishTempFile(tempFile, ctx.targetFile);
    if (durable) await kvSyncDirectory(ctx.targetFile.parent);
  }

  Future<void> processPendingDeletes(String k) async {
    final queue = pendingDeletesForKey[k];
    if (queue == null || queue.isEmpty) return;

    while (queue.isNotEmpty) {
      final next = queue.removeAt(0);
      try {
        if (next.renameTo != null) {
          await changeFile(next.filePath!, next.renameTo);
        } else {
          await deleteKey(next.key, next.ext, filePath: next.filePath);
        }
        kvSendOk(next.replyPort);
      } catch (e, st) {
        kvSendError(next.replyPort, e, st);
      }
    }
    pendingDeletesForKey.remove(k);
  }

  void registerWriteCredits(int writeId, SendPort? creditPort) {
    if (creditPort != null) {
      creditPortsForWrite[writeId] = creditPort;
    }
  }

  void sendOpenWriteAck(SendPort replyPort, int writeId) {
    replyPort.send(<String, dynamic>{
      'writeId': writeId,
      'workerPort': cmdPort.sendPort,
    });
  }

  Future<void> startQueuedWrite(String k) async {
    final queue = pendingWritesForKey[k];
    if (queue == null || queue.isEmpty) return;

    final next = queue.removeAt(0);
    if (queue.isEmpty) {
      pendingWritesForKey.remove(k);
    }

    final newWriteId = nextWriteId++;
    activeWriteIdForKey[k] = newWriteId;

    final trace = KvTraceWrite.begin(next.key);
    trace?.event('worker_start_write', {
      'ext': next.ext,
      'writeId': newWriteId,
      'worker': workerIndex,
      'queued': queue.length,
    });
    try {
      final ctx = await openWriteContext(
        key: next.key,
        ext: next.ext,
        truncate: next.truncate,
        durable: next.durable,
        filePath: next.filePath,
      );
      writes[newWriteId] = ctx;
      writeRequestIdForWriteId[newWriteId] = next.writeRequestId;
      registerWriteCredits(newWriteId, next.creditPort);
      sendOpenWriteAck(next.replyPort, newWriteId);
      trace?.slow('worker_open_write_ctx', {
        'ext': next.ext,
        'writeId': newWriteId,
        'worker': workerIndex,
      });
    } catch (e, st) {
      activeWriteIdForKey[k] = null;
      kvSendError(next.replyPort, e, st);
      await startQueuedWrite(k);
    }
  }

  Future<void> commitWrite(
    _WriteContext ctx,
    int writeId,
    SendPort? replyPort,
  ) async {
    final trace = KvTraceWrite.begin(ctx.key);
    trace?.event('worker_write_end_start', {
      'ext': ctx.ext,
      'writeId': writeId,
      'worker': workerIndex,
    });
    try {
      await completeWriteContext(ctx);
      endChannel(ctx.key, ctx.ext);
      kvSendOk(replyPort);

      final k = chanId(ctx.key, ctx.ext);
      activeWriteIdForKey[k] = null;
      await processPendingDeletes(k);
      await startQueuedWrite(k);
      trace?.eventWithMs('worker_write_end_done', {
        'ext': ctx.ext,
        'writeId': writeId,
        'worker': workerIndex,
      });
      trace?.slow('worker_write_end', {
        'ext': ctx.ext,
        'writeId': writeId,
        'worker': workerIndex,
      });
    } catch (e, st) {
      await cleanupWriteContext(ctx);
      await failChannel(ctx.key, ctx.ext, e);
      kvSendError(replyPort, e, st);
    }
  }

  Future<void> abortActiveWrite(int writeId, {SendPort? replyPort}) async {
    failedWrites.remove(writeId);
    creditPortsForWrite.remove(writeId);
    writeRequestIdForWriteId.remove(writeId);
    final ctx = writes.remove(writeId);
    if (ctx == null) {
      kvSendAbort(replyPort);
      return;
    }

    await cleanupWriteContext(ctx);
    endChannel(ctx.key, ctx.ext);
    final k = chanId(ctx.key, ctx.ext);
    activeWriteIdForKey[k] = null;
    await processPendingDeletes(k);
    await startQueuedWrite(k);
    kvSendAbort(replyPort);
  }

  Future<void> handleAbortWrite(_Cmd cmd) async {
    final key = cmd['key'] as String;
    final ext = cmd['ext'] as String;
    final writeRequestId = cmd['writeRequestId'] as int?;
    final writeId = cmd['writeId'] as int?;
    final replyPort = cmd['replyPort'] as SendPort?;
    final k = chanId(key, ext);

    failedWrites.remove(writeId);
    if (writeId != null && writes.containsKey(writeId)) {
      await abortActiveWrite(writeId, replyPort: replyPort);
      return;
    }

    if (writeRequestId != null) {
      final activeId = activeWriteIdForKey[k];
      if (activeId != null &&
          writeRequestIdForWriteId[activeId] == writeRequestId) {
        await abortActiveWrite(activeId, replyPort: replyPort);
        return;
      }

      final queue = pendingWritesForKey[k];
      if (queue != null) {
        final idx = queue
            .indexWhere((queued) => queued.writeRequestId == writeRequestId);
        if (idx >= 0) {
          final removed = queue.removeAt(idx);
          if (queue.isEmpty) {
            pendingWritesForKey.remove(k);
          }
          kvSendAbort(removed.replyPort);
          if (activeWriteIdForKey[k] == null &&
              (pendingWritesForKey[k]?.isNotEmpty ?? false)) {
            await startQueuedWrite(k);
          }
          kvSendAbort(replyPort);
          return;
        }
      }
    }

    kvSendAbort(replyPort);
  }

  await for (final raw in cmdPort) {
    final cmd = raw as _Cmd;
    final type = cmd['type'] as String;

    switch (type) {
      case 'shutdown':
        await Future.wait(committing.toList(growable: false));
        for (final ctx in writes.values) {
          await cleanupWriteContext(ctx);
        }
        Isolate.exit();

      case 'openWrite':
        {
          final key = cmd['key'] as String;
          final ext = cmd['ext'] as String;
          final truncate = cmd['truncate'] as bool? ?? true;
          final durable = cmd['durable'] as bool? ?? false;
          final replyPort = cmd['replyPort'] as SendPort;
          final filePath = cmd['filePath'] as String?;
          final writeRequestId = cmd['writeRequestId'] as int? ?? 0;
          final k = chanId(key, ext);
          final active = activeWriteIdForKey[k];

          if (active != null || (pendingWritesForKey[k]?.isNotEmpty ?? false)) {
            pendingWritesForKey
                .putIfAbsent(k, () => <_QueuedWrite>[])
                .add(_QueuedWrite(
                  key: key,
                  ext: ext,
                  truncate: truncate,
                  durable: durable,
                  replyPort: replyPort,
                  writeRequestId: writeRequestId,
                  filePath: filePath,
                  creditPort: cmd['creditPort'] as SendPort?,
                ));
            break;
          }

          final writeId = nextWriteId++;
          activeWriteIdForKey[k] = writeId;

          try {
            final ctx = await openWriteContext(
              key: key,
              ext: ext,
              truncate: truncate,
              durable: durable,
              filePath: filePath,
            );
            writes[writeId] = ctx;
            writeRequestIdForWriteId[writeId] = writeRequestId;
            registerWriteCredits(writeId, cmd['creditPort'] as SendPort?);
            sendOpenWriteAck(replyPort, writeId);
          } catch (e, st) {
            activeWriteIdForKey[k] = null;
            kvSendError(replyPort, e, st);
            await startQueuedWrite(k);
          }
        }
        break;

      case 'registerCredits':
        {
          final writeId = cmd['writeId'] as int;
          creditPortsForWrite[writeId] = cmd['creditPort'] as SendPort;
          final replyPort = cmd['replyPort'] as SendPort?;
          kvSendOk(replyPort);
        }
        break;

      case 'writeChunk':
        {
          final writeId = cmd['writeId'] as int;
          final ctx = writes[writeId];
          // Late chunks after abort are ignored when writeId is unknown.
          if (ctx == null) break;

          try {
            final chunk = _chunkFromMessage(cmd['chunk']);
            ctx.sink.add(chunk);
            await maybeFlush(ctx, chunk.length);
            notifySubscribers(ctx.key, ctx.ext, chunk);
            creditPortsForWrite[writeId]?.send(null);
          } catch (e, st) {
            final failure = kvErrorMessage(e, st);
            failedWrites[writeId] = failure;
            // A writer out of credits is waiting right here, and no more
            // credits will come: this is what wakes it.
            creditPortsForWrite.remove(writeId)?.send(failure);
            writeRequestIdForWriteId.remove(writeId);
            writes.remove(writeId);
            await cleanupWriteContext(ctx);
            await failChannel(ctx.key, ctx.ext, e);
          }
        }
        break;

      case 'writeEnd':
        {
          final writeId = cmd['writeId'] as int;
          final replyPort = cmd['replyPort'] as SendPort?;
          creditPortsForWrite.remove(writeId);
          writeRequestIdForWriteId.remove(writeId);
          final ctx = writes.remove(writeId);
          final failure = failedWrites.remove(writeId);
          if (failure != null) {
            replyPort?.send(failure);
            break;
          }
          // Late writeEnd after abort is ignored when writeId is unknown.
          if (ctx == null) {
            kvSendError(replyPort, StateError('unknown writeId: $writeId'));
            break;
          }

          // A commit can wait on the disk for a while: a reader holding the
          // target on Windows makes the rename retry for up to 1.7 seconds.
          // Writes to other keys shouldn't wait with it, so it runs beside this
          // loop. Its key stays busy until it ends, so later writes and deletes
          // for that key still queue behind it.
          final commit = commitWrite(ctx, writeId, replyPort);
          committing.add(commit);
          committingWrites[writeId] = ctx;
          unawaited(commit.whenComplete(() {
            committing.remove(commit);
            committingWrites.remove(writeId);
          }));
        }
        break;

      case 'writeAbort':
        {
          final writeId = cmd['writeId'] as int;
          await abortActiveWrite(writeId);
        }
        break;

      case 'abortWrite':
        await handleAbortWrite(cmd);
        break;

      case 'delete':
        {
          final key = cmd['key'] as String;
          final ext = cmd['ext'] as String;
          final replyPort = cmd['replyPort'] as SendPort?;
          final filePath = cmd['filePath'] as String?;
          final k = chanId(key, ext);
          final hasActiveWrite = activeWriteIdForKey[k] != null;
          final hasPendingWrites = pendingWritesForKey[k]?.isNotEmpty ?? false;

          if (hasActiveWrite || hasPendingWrites) {
            pendingDeletesForKey
                .putIfAbsent(k, () => <_QueuedDelete>[])
                .add(_QueuedDelete(
                  key: key,
                  ext: ext,
                  replyPort: replyPort!,
                  filePath: filePath,
                ));
            break;
          }

          try {
            await deleteKey(key, ext, filePath: filePath);
            kvSendOk(replyPort);
          } catch (e, st) {
            kvSendError(replyPort, e, st);
          }
        }
        break;

      case 'deleteFile':
      case 'renameFile':
        {
          final replyPort = cmd['replyPort'] as SendPort?;
          final path = (cmd['path'] ?? cmd['from']) as String;
          final renameTo = cmd['to'] as String?;
          // After a write to the same file, as a delete by key would be.
          final busy = writeToPath(kvPathId(path));
          if (busy != null) {
            pendingDeletesForKey
                .putIfAbsent(chanId(busy.key, busy.ext), () => [])
                .add(_QueuedDelete(
                  key: busy.key,
                  ext: busy.ext,
                  replyPort: replyPort!,
                  filePath: path,
                  renameTo: renameTo,
                ));
            break;
          }
          try {
            await changeFile(path, renameTo);
            kvSendOk(replyPort);
          } catch (e, st) {
            kvSendError(replyPort, e, st);
          }
        }
        break;

      case 'clearRoot':
        {
          final rootId = kvPathId(cmd['root'] as String);
          final replyPort = cmd['replyPort'] as SendPort?;
          bool inRoot(String path) => kvPathIdWithin(rootId, kvPathId(path));
          const reason = 'The store was cleared';

          // Queued writes in the folder are dropped: their files go anyway.
          for (final k in pendingWritesForKey.keys.toList()) {
            final queue = pendingWritesForKey[k]!;
            queue.removeWhere((queued) {
              final file =
                  fileFor(queued.key, queued.ext, filePath: queued.filePath);
              if (!inRoot(file.path)) return false;
              kvSendAbort(queued.replyPort, reason);
              return true;
            });
            if (queue.isEmpty) pendingWritesForKey.remove(k);
          }

          // Running writes in the folder fail as aborted: their writer learns
          // it from its next credit or from writeEnd.
          for (final entry in writes.entries.toList()) {
            final ctx = entry.value;
            if (!inRoot(ctx.targetFile.path)) continue;
            final failure = <String, dynamic>{
              'aborted': true,
              'reason': reason,
            };
            failedWrites[entry.key] = failure;
            creditPortsForWrite.remove(entry.key)?.send(failure);
            writeRequestIdForWriteId.remove(entry.key);
            writes.remove(entry.key);
            await cleanupWriteContext(ctx);
            endChannel(ctx.key, ctx.ext);
            final k = chanId(ctx.key, ctx.ext);
            activeWriteIdForKey[k] = null;
            await processPendingDeletes(k);
            await startQueuedWrite(k);
          }

          // A commit still running would publish its file after the clear.
          await Future.wait(committing.toList(growable: false));
          kvSendOk(replyPort);
        }
        break;

      case 'subscribeLive':
        {
          final key = cmd['key'] as String;
          final ext = cmd['ext'] as String;
          final subPort = cmd['subscriberPort'] as SendPort;
          final list =
              subscribers.putIfAbsent(chanId(key, ext), () => <SendPort>[]);
          list.add(subPort);
        }
        break;

      default:
        break;
    }
  }
}
