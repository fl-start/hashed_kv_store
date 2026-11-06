import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';

/// Forces the bytes of [file] to stable storage. Throws if that fails.
Future<void> kvSyncFile(File file) async {
  if (!Platform.isWindows) {
    final path = file.path;
    final synced = await Isolate.run(() => _posixSync(path, _oReadWrite));
    if (synced) return;
  }
  // Flushing needs a handle that can write: on Windows a read-only one is
  // refused with "access denied".
  final handle = await file.open(mode: FileMode.append);
  try {
    await handle.flush();
  } finally {
    await handle.close();
  }
}

/// Forces a rename inside [directory] to stable storage, as far as possible.
///
/// Without this a power cut can undo the rename on POSIX file systems. Windows
/// needs nothing: Dart renames with `MOVEFILE_WRITE_THROUGH`. Some file systems
/// refuse to sync a directory, and the write itself has already succeeded by
/// then, so a refusal isn't an error.
Future<void> kvSyncDirectory(Directory directory) async {
  if (Platform.isWindows) return;
  final path = directory.path;
  try {
    await Isolate.run(() => _posixSync(path, _oReadOnly));
  } on FileSystemException catch (_) {}
}

/// Whether [path] can be synced through libc here, rather than falling back.
///
/// The fallback works silently, so this lets tests prove the real path ran.
Future<bool> kvCanSyncThroughLibc(String path) {
  return Isolate.run(() => _posixSync(path, _oReadOnly));
}

const int _oReadOnly = 0;
const int _oReadWrite = 2;

/// `F_FULLFSYNC`. Apple's plain `fsync` leaves data in the drive's own cache.
const int _appleFullFsync = 51;

typedef _Open = int Function(Pointer<Uint8> path, int flags);
typedef _Fcntl = int Function(int fd, int command);
typedef _FdCall = int Function(int fd);
typedef _Malloc = Pointer<Uint8> Function(int size);
typedef _Free = void Function(Pointer<Uint8> pointer);

/// Syncs [path] through libc, since `dart:io` can't open a directory or ask for
/// a full sync. Runs in its own isolate because these calls block the thread.
///
/// Returns false when libc can't be reached here, so the caller can fall back.
bool _posixSync(String path, int openFlags) {
  final _Open open;
  final _Fcntl fcntl;
  final _FdCall fsync;
  final _FdCall close;
  final _Malloc malloc;
  final _Free free;
  try {
    final libc = DynamicLibrary.process();
    open = libc.lookupFunction<Int32 Function(Pointer<Uint8>, Int32), _Open>(
      'open',
    );
    fcntl = libc.lookupFunction<Int32 Function(Int32, Int32), _Fcntl>('fcntl');
    fsync = libc.lookupFunction<Int32 Function(Int32), _FdCall>('fsync');
    close = libc.lookupFunction<Int32 Function(Int32), _FdCall>('close');
    malloc = libc.lookupFunction<Pointer<Uint8> Function(IntPtr), _Malloc>(
      'malloc',
    );
    free = libc.lookupFunction<Void Function(Pointer<Uint8>), _Free>('free');
  } on ArgumentError {
    return false;
  }

  final encoded = utf8.encode(path);
  final native = malloc(encoded.length + 1);
  if (native == nullptr) {
    throw FileSystemException('Out of memory syncing', path);
  }
  native.asTypedList(encoded.length + 1)
    ..setAll(0, encoded)
    ..[encoded.length] = 0;
  final fd = open(native, openFlags);
  free(native);
  if (fd < 0) {
    throw FileSystemException('Cannot open to sync', path);
  }
  try {
    final apple = Platform.isMacOS || Platform.isIOS;
    if (apple && fcntl(fd, _appleFullFsync) != -1) return true;
    if (fsync(fd) == -1) {
      throw FileSystemException('fsync failed', path);
    }
    return true;
  } finally {
    close(fd);
  }
}
