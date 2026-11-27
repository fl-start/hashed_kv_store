import 'dart:io';
import 'dart:isolate';

/// Thrown when a value for a given key does not exist on disk.
class KvNotFoundException implements Exception {
  final String key;
  final String extension;

  KvNotFoundException(this.key, this.extension);

  @override
  String toString() =>
      'KvNotFoundException: No value found for key="$key" (.$extension)';
}

/// Thrown when on-disk layout metadata does not match the package layout version.
class KvLayoutMismatchException implements Exception {
  final String rootDirPath;
  final int? storedVersion;
  final int expectedVersion;

  KvLayoutMismatchException({
    required this.rootDirPath,
    required this.storedVersion,
    required this.expectedVersion,
  });

  @override
  String toString() =>
      'KvLayoutMismatchException: layout version mismatch at "$rootDirPath" '
      '(stored: $storedVersion, expected: $expectedVersion)';
}

/// Thrown when an operation is cancelled via [KvAbortSignal].
class KvAbortException implements Exception {
  final Object? reason;

  KvAbortException([this.reason]);

  @override
  String toString() {
    if (reason != null) {
      return 'KvAbortException: $reason';
    }
    return 'KvAbortException';
  }
}

/// Thrown by a call still in flight when its store closes or stops working.
///
/// The client reports `isClosed` afterwards, so a new one can be spawned.
class KvStoreClosedException implements Exception {
  final String message;

  KvStoreClosedException(this.message);

  @override
  String toString() => 'KvStoreClosedException: $message';
}

/// Thrown when a write operation fails in a worker isolate.
class KvWriteException implements Exception {
  final String message;
  final String? type;
  final String? stackTrace;

  /// The operating system's error number, when a file operation failed.
  final int? osErrorCode;

  KvWriteException(
    this.message, {
    this.type,
    this.stackTrace,
    this.osErrorCode,
  });

  @override
  String toString() {
    final buffer = StringBuffer('KvWriteException: $message');
    if (type != null) {
      buffer.write(' ($type)');
    }
    if (stackTrace != null) {
      buffer.write('\n$stackTrace');
    }
    return buffer.toString();
  }
}

Map<String, dynamic> kvErrorMessage(Object error, [StackTrace? stackTrace]) {
  return <String, dynamic>{
    'error': error.toString(),
    'type': error.runtimeType.toString(),
    if (error is FileSystemException && error.osError != null)
      'osErrorCode': error.osError!.errorCode,
    if (stackTrace != null) 'stackTrace': stackTrace.toString(),
  };
}

void kvSendError(SendPort? port, Object error, [StackTrace? stackTrace]) {
  port?.send(kvErrorMessage(error, stackTrace));
}

void kvSendOk(SendPort? port, [Map<String, dynamic>? extra]) {
  port?.send(<String, dynamic>{'ok': true, ...?extra});
}

/// Whether [error] indicates the target path does not exist.
bool kvIsPathNotFound(FileSystemException error) {
  final code = error.osError?.errorCode;
  if (code == 2 || code == 3) {
    return true;
  }
  final message = error.message.toLowerCase();
  return message.contains('no such file') ||
      message.contains('not found') ||
      message.contains('cannot find');
}

/// Whether a read/open error indicates the target path does not exist.
bool kvIsNotFoundError(Object error) {
  if (error is PathNotFoundException) {
    return true;
  }
  return error is FileSystemException && kvIsPathNotFound(error);
}

void kvSendAbort(SendPort? port, [Object? reason]) {
  port?.send(<String, dynamic>{
    'aborted': true,
    if (reason != null) 'reason': reason.toString(),
  });
}

void kvThrowIfAbort(Map<dynamic, dynamic> response) {
  if (response['aborted'] == true) {
    final reason = response['reason'];
    throw KvAbortException(reason);
  }
}

void kvThrowIfError(Map<dynamic, dynamic> response) {
  kvThrowIfAbort(response);
  if (response['error'] != null) {
    throw kvWriteExceptionFrom(response);
  }
}

KvWriteException kvWriteExceptionFrom(Map<dynamic, dynamic> response) {
  return KvWriteException(
    response['error'].toString(),
    type: response['type'] as String?,
    stackTrace: response['stackTrace'] as String?,
    osErrorCode: response['osErrorCode'] as int?,
  );
}

/// Whether [error] failed because the disk or the user's quota is full.
///
/// Covers a [FileSystemException] from a caller-isolate write and a
/// [KvWriteException] from a worker write.
bool kvIsOutOfSpace(Object error) {
  final code = switch (error) {
    FileSystemException(:final osError) => osError?.errorCode,
    KvWriteException(:final osErrorCode) => osErrorCode,
    _ => null,
  };
  if (code == null) return false;
  return _outOfSpaceCodes().contains(code);
}

/// ENOSPC and EDQUOT on POSIX; ERROR_HANDLE_DISK_FULL and ERROR_DISK_FULL on
/// Windows. The same numbers mean other things on other systems.
Set<int> _outOfSpaceCodes() {
  if (Platform.isWindows) return const {39, 112};
  if (Platform.isMacOS || Platform.isIOS) return const {28, 69};
  return const {28, 122};
}
