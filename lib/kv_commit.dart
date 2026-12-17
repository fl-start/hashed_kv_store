import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:path/path.dart' as p;

/// How long a temp file can sit untouched before it counts as abandoned.
///
/// A younger one may belong to a write still running in another client or
/// isolate, which has no other way to say so.
const Duration kvStaleTempAge = Duration(hours: 1);

/// How often a store looks through its whole root for abandoned temp files.
const Duration kvSweepInterval = Duration(days: 1);

/// Marks when the root was last swept, so a store opened every launch doesn't
/// walk every file every time.
const String kvSweepMarkerFileName = '.hashed_kv_sweep';

final Random _tempNames = Random.secure();

/// Deletes temp files under [rootDirPath] untouched for [kvStaleTempAge].
///
/// A crash or a killed app leaves the temp file of the write it interrupted.
/// Each write cleans up beside its own target, but a key that is never written
/// again keeps its leftover, so this goes through the whole root at most once
/// per [kvSweepInterval]. Every failure is ignored: it only frees space.
///
/// It stops soon after [shouldStop] returns true. The listing holds the
/// folders open, and Windows can't delete a folder that is open.
Future<void> kvSweepAbandonedTempFiles(
  String rootDirPath, {
  bool Function()? shouldStop,
}) async {
  final marker = File(p.join(rootDirPath, kvSweepMarkerFileName));
  final now = DateTime.now();
  try {
    if (now.difference(await marker.lastModified()) < kvSweepInterval) return;
  } on FileSystemException catch (_) {
    // Never swept, or the marker can't be read: sweep.
  }
  try {
    await marker.writeAsString('');
  } on FileSystemException catch (_) {
    return;
  }

  final cutoff = now.subtract(kvStaleTempAge);
  try {
    final entries = Directory(rootDirPath).list(
      recursive: true,
      followLinks: false,
    );
    await for (final entity in entries) {
      if (shouldStop?.call() ?? false) return;
      if (entity is! File || !entity.path.endsWith('.tmp')) continue;
      try {
        if ((await entity.lastModified()).isBefore(cutoff)) {
          await entity.delete();
        }
      } on FileSystemException catch (_) {}
    }
  } on FileSystemException catch (_) {}
}

/// [path] spelled one way, so two spellings of one file compare equal:
/// absolute and normalized, and case-folded on Windows, whose file names
/// ignore case.
String kvPathId(String path) {
  final normalized = p.normalize(p.absolute(path));
  return Platform.isWindows ? normalized.toLowerCase() : normalized;
}

/// Whether [pathId] is [rootId] or lies inside it, both from [kvPathId].
bool kvPathIdWithin(String rootId, String pathId) =>
    pathId == rootId || p.isWithin(rootId, pathId);

/// A temp path next to [targetPath] that no other writer is using.
///
/// Write ids restart in every worker and client, so they can't name it.
String kvNewTempPath(String targetPath) {
  final high = _tempNames.nextInt(1 << 32).toRadixString(36);
  final low = _tempNames.nextInt(1 << 32).toRadixString(36);
  return '$targetPath.$pid.$high$low.tmp';
}

/// Moves [tempFile] over [targetFile] in one step.
///
/// The target is never deleted first: this is the only copy of the old value
/// until the rename lands, and when the rename can't happen, the old value is
/// what stays. Windows refuses to replace a file a reader has open, so that
/// case is retried for about 1.7 seconds before the error is thrown.
Future<void> kvPublishTempFile(File tempFile, File targetFile) async {
  const attempts = 12;
  var delay = const Duration(milliseconds: 10);
  for (var attempt = 1;; attempt++) {
    try {
      await tempFile.rename(targetFile.path);
      return;
    } on PathNotFoundException {
      rethrow;
    } on FileSystemException {
      if (attempt == attempts) rethrow;
    }
    await Future<void>.delayed(delay);
    if (delay.inMilliseconds < 200) {
      delay = Duration(milliseconds: min(delay.inMilliseconds * 2, 200));
    }
  }
}

/// Flushes [sink], or throws the write error that already ended it.
///
/// `IOSink.flush()` never completes when a write failed while no flush was
/// waiting: that error goes only to `done`. A full disk fails writes exactly
/// like that, and the write would then hang forever instead of failing.
Future<void> kvFlushSink(IOSink sink) {
  final failed = Completer<void>();
  sink.done.then<void>(
    (_) {},
    onError: (Object error, StackTrace stackTrace) {
      if (!failed.isCompleted) failed.completeError(error, stackTrace);
    },
  );
  return Future.any<void>([Future<void>.sync(sink.flush), failed.future]);
}

/// Opens [file] for writing, reporting a failed open from this call.
///
/// The folder is created when it is missing, whoever removed it. Remembering
/// which folders were made would go stale the moment one is deleted.
///
/// `openWrite()` starts the open in the sink's consumer and nothing listens to
/// that until the first chunk arrives, so a failure would otherwise surface as
/// an uncaught async error and kill the isolate. Later write errors land on
/// `done`; the listener here keeps them for `flush()` and `close()` to report.
Future<IOSink> kvOpenSink(File file, {required FileMode mode}) async {
  final exclusive = mode != FileMode.append;
  try {
    await file.create(exclusive: exclusive);
  } on PathNotFoundException {
    await file.parent.create(recursive: true);
    await file.create(exclusive: exclusive);
  }
  final sink = file.openWrite(mode: mode);
  sink.done.catchError((Object _) {});
  return sink;
}
