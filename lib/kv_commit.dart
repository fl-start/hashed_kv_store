import 'dart:io';
import 'dart:math';

/// How long a temp file can sit untouched before it counts as abandoned.
///
/// A younger one may belong to a write still running in another client or
/// isolate, which has no other way to say so.
const Duration kvStaleTempAge = Duration(hours: 1);

final Random _tempNames = Random.secure();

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
