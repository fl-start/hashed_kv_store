import 'dart:async';
import 'dart:io';

import 'package:path/path.dart' as p;

import 'hashed_kv_path.dart';
import 'kv_abort.dart';
import 'kv_commit.dart';
import 'kv_exceptions.dart';
import 'kv_fsync.dart';

/// Caller-isolate disk I/O aligned with production path layout and write semantics.
class KvDirectIo {
  final String rootDirPath;
  final int folderHierarchyLevels;

  KvDirectIo({
    required this.rootDirPath,
    this.folderHierarchyLevels = 1,
  });

  String pathForKey(String key, {String extension = 'bin'}) {
    return HashedKvPath.pathForKey(
      rootDirPath,
      key,
      extension,
      folderHierarchyLevels,
    );
  }

  /// Writes [data] to [key]. With [durable], the value has reached stable
  /// storage when this completes, so it survives a power cut.
  Future<void> writeFromStream(
    String key,
    Stream<List<int>> data, {
    String extension = 'bin',
    bool truncateExisting = true,
    bool durable = false,
    KvAbortSignal? signal,
  }) async {
    signal?.throwIfAborted();

    final targetFile = File(pathForKey(key, extension: extension));
    await Directory(p.dirname(targetFile.path)).create(recursive: true);

    if (truncateExisting) {
      final tempFile = File(kvNewTempPath(targetFile.path));
      final sink = await kvOpenSink(tempFile, mode: FileMode.write);
      try {
        await _pumpStreamIntoSink(data, sink, signal: signal);
        await sink.flush();
        await sink.close();
        if (durable) await kvSyncFile(tempFile);
        await kvPublishTempFile(tempFile, targetFile);
        if (durable) await kvSyncDirectory(targetFile.parent);
      } catch (e) {
        await _closeQuietly(sink);
        if (await tempFile.exists()) {
          try {
            await tempFile.delete();
          } on FileSystemException catch (_) {}
        }
        rethrow;
      }
    } else {
      final sink = await kvOpenSink(targetFile, mode: FileMode.append);
      try {
        await _pumpStreamIntoSink(data, sink, signal: signal);
        await sink.flush();
        await sink.close();
        if (durable) {
          await kvSyncFile(targetFile);
          await kvSyncDirectory(targetFile.parent);
        }
      } catch (e) {
        await _closeQuietly(sink);
        rethrow;
      }
    }
  }

  Future<void> _closeQuietly(IOSink sink) async {
    try {
      await sink.flush();
    } catch (_) {}
    try {
      await sink.close();
    } catch (_) {}
  }

  Future<void> _pumpStreamIntoSink(
    Stream<List<int>> data,
    IOSink sink, {
    KvAbortSignal? signal,
  }) async {
    final input = StreamIterator<List<int>>(data);
    // Cancelling the iterator unblocks a pending moveNext (completes it with
    // false) so an abort mid-stream does not deadlock waiting for the producer.
    void onAbort() {
      unawaited(input.cancel());
    }

    signal?.onAbort(onAbort);
    try {
      while (true) {
        signal?.throwIfAborted();
        final hasNext = await input.moveNext();
        signal?.throwIfAborted();
        if (!hasNext) {
          return;
        }
        sink.add(input.current);
      }
    } finally {
      signal?.removeAbortListener(onAbort);
      await input.cancel();
    }
  }

  Stream<List<int>> readStream(
    String key, {
    String extension = 'bin',
  }) async* {
    final file = File(pathForKey(key, extension: extension));
    if (!await file.exists()) {
      throw KvNotFoundException(key, extension);
    }
    yield* file.openRead();
  }

  Future<void> delete(String key, {String extension = 'bin'}) async {
    final file = File(pathForKey(key, extension: extension));
    if (await file.exists()) {
      await file.delete();
    }
  }
}
