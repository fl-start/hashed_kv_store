import 'dart:async';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:path/path.dart' as p;

import 'hashed_kv_path.dart';
import 'kv_abort.dart';
import 'kv_direct_io.dart';
import 'kv_exceptions.dart';
import 'kv_layout_migration.dart';
import 'kv_path_cache.dart';
import 'kv_router_isolate.dart';
import 'kv_trace.dart';

export 'kv_exceptions.dart';

/// Reports when the router isolate exits, and the cause when it was a failure.
class _RouterWatch {
  _RouterWatch() {
    // Only an in-flight call should keep the isolate alive, not this port.
    _port.keepIsolateAlive = false;
    _port.handler = _onMessage;
  }

  final _port = RawReceivePort();
  final _exited = Completer<void>();
  String? _cause;
  void Function(String cause)? onFailure;

  SendPort get sendPort => _port.sendPort;

  Future<void> get exited => _exited.future;

  void _onMessage(Object? message) {
    if (message is Map) {
      _cause = message['error']?.toString();
    } else if (message is List) {
      _cause ??= message.first?.toString();
    } else {
      _port.close();
      if (!_exited.isCompleted) _exited.complete();
      onFailure?.call(_cause ?? 'The store\'s router isolate exited');
    }
  }
}

/// Public client API for the multi-isolate KV store.
///
/// A call in flight always finishes. When the store closes or one of its
/// isolates dies, it throws [KvStoreClosedException] and the client becomes
/// closed, so a new one can be spawned.
class MultiIsolateKvStoreClient {
  final SendPort? _routerPort;
  final _RouterWatch? _routerWatch;

  /// Set when this client is one of a [KvWriteEngine]'s stores.
  KvWriteEngine? _engine;
  final String _rootDirPath;
  final int _folderHierarchyLevels;
  final int _writeMaxInFlightChunks;
  final KvPathCache _pathCache;
  bool _closed = false;

  /// Set once in-flight calls can no longer finish normally.
  Object? _terminalFailure;
  final _failureListeners = <void Function(Object failure)>{};
  final _committing = <Future<void>>{};

  static var _nextWriteRequestId = 1;

  MultiIsolateKvStoreClient._(
    this._routerPort,
    this._routerWatch,
    this._rootDirPath,
    this._folderHierarchyLevels,
    this._writeMaxInFlightChunks,
    this._pathCache,
  );

  /// Root directory where KV files are stored.
  String get rootDirPath => _rootDirPath;

  /// Whether [close] has been called on this client.
  bool get isClosed => _closed;

  /// Whether this client was opened with [openReadOnly] (no write isolates).
  bool get isReadOnly => _routerPort == null;

  /// The router's port, so tests can make its isolate fail. Not for other use.
  SendPort? get debugRouterPort => _routerPort;

  /// Sends [cmd] to the router, naming this store's root on a shared engine.
  void _toRouter(SendPort routerPort, Map<String, dynamic> cmd) {
    if (_engine != null) {
      cmd['root'] = _rootDirPath;
      cmd['levels'] = _folderHierarchyLevels;
    }
    routerPort.send(cmd);
  }

  void _failInFlightCalls(Object failure) {
    _closed = true;
    _terminalFailure ??= failure;
    for (final listener in _failureListeners.toList(growable: false)) {
      listener(failure);
    }
  }

  /// Runs [listener] when in-flight calls can no longer finish normally, now if
  /// that has already happened. Returns the function that stops listening.
  void Function() _onFailure(void Function(Object failure) listener) {
    final failure = _terminalFailure;
    if (failure != null) {
      listener(failure);
      return () {};
    }
    _failureListeners.add(listener);
    return () => _failureListeners.remove(listener);
  }

  /// The first message on [port], which is closed afterwards. Throws instead if
  /// [signal] aborts or the store fails first, since no reply would ever come.
  Future<Map<dynamic, dynamic>> _awaitReply(
    ReceivePort port, {
    KvAbortSignal? signal,
  }) async {
    final reply = Completer<Map<dynamic, dynamic>>();
    void fail(Object failure) {
      if (!reply.isCompleted) reply.completeError(failure);
    }

    final stopListening = _onFailure(fail);
    port.first.then(
      (message) {
        if (!reply.isCompleted) reply.complete(message as Map);
      },
      onError: fail,
    );
    try {
      return signal == null
          ? await reply.future
          : await raceWithAbort(reply.future, signal);
    } finally {
      stopListening();
      port.close();
    }
  }

  void _ensureOpen() {
    if (_closed) {
      throw StateError('KV store is closed');
    }
  }

  void _ensureWriteCapable() {
    _ensureOpen();
    if (_routerPort == null) {
      throw StateError(
        'Write operations require spawn(); use openReadOnly for read-only access',
      );
    }
  }

  String _cacheKey(String key, String extension) => '$key::$extension';

  String _resolvePath(String rootDirPath, String key, String extension) {
    if (rootDirPath != _rootDirPath) {
      return HashedKvPath.pathForKey(
        rootDirPath,
        key,
        extension,
        _folderHierarchyLevels,
      );
    }
    return _pathCache.getOrCompute(
      _cacheKey(key, extension),
      () => HashedKvPath.pathForKey(
        _rootDirPath,
        key,
        extension,
        _folderHierarchyLevels,
      ),
    );
  }

  File _fileFor(String rootDirPath, String key, String extension) {
    return File(_resolvePath(rootDirPath, key, extension));
  }

  /// Opens a read-only client without spawning write isolates.
  ///
  /// Reads, [exists], [listStoredPaths], [deleteLocal], and
  /// [writeFromStreamDirect] work in the caller isolate. Use [spawn] when
  /// writes, [delete], or live subscriptions are needed.
  static Future<MultiIsolateKvStoreClient> openReadOnly({
    required String rootDirPath,
    int folderHierarchyLevels = 1,
    bool wipeOnLayoutMismatch = false,
    int pathCacheMaxEntries = 4096,
  }) async {
    _validateRootDirPath(rootDirPath);
    _validateFolderHierarchyLevels(folderHierarchyLevels);
    if (pathCacheMaxEntries < 0) {
      throw ArgumentError.value(
        pathCacheMaxEntries,
        'pathCacheMaxEntries',
        'must not be negative',
      );
    }

    await ensureKvStoreLayout(
      rootDirPath: rootDirPath,
      wipeOnLayoutMismatch: wipeOnLayoutMismatch,
    );

    return MultiIsolateKvStoreClient._(
      null,
      null,
      rootDirPath,
      folderHierarchyLevels,
      0,
      KvPathCache(maxEntries: pathCacheMaxEntries),
    );
  }

  /// Spawns the router and write worker pool. Returns a client bound to that router.
  static Future<MultiIsolateKvStoreClient> spawn({
    required String rootDirPath,
    int numWriteWorkers = 2,
    int folderHierarchyLevels = 1,
    bool fsyncOnClose = false,
    int flushThresholdBytes = 64 * 1024,
    Duration flushInterval = const Duration(milliseconds: 100),
    int writeMaxInFlightChunks = 8,
    bool wipeOnLayoutMismatch = false,
    int pathCacheMaxEntries = 4096,
  }) async {
    _validateRootDirPath(rootDirPath);
    _validateWriteOptions(
      numWriteWorkers: numWriteWorkers,
      flushThresholdBytes: flushThresholdBytes,
      flushInterval: flushInterval,
    );
    _validateFolderHierarchyLevels(folderHierarchyLevels);
    if (writeMaxInFlightChunks < 0) {
      throw ArgumentError.value(
        writeMaxInFlightChunks,
        'writeMaxInFlightChunks',
        'must not be negative',
      );
    }
    if (pathCacheMaxEntries < 0) {
      throw ArgumentError.value(
        pathCacheMaxEntries,
        'pathCacheMaxEntries',
        'must not be negative',
      );
    }

    await ensureKvStoreLayout(
      rootDirPath: rootDirPath,
      wipeOnLayoutMismatch: wipeOnLayoutMismatch,
    );

    final (routerPort, watch) = await _spawnRouter(
      rootDirPath: rootDirPath,
      numWriteWorkers: numWriteWorkers,
      folderHierarchyLevels: folderHierarchyLevels,
      fsyncOnClose: fsyncOnClose,
      flushThresholdBytes: flushThresholdBytes,
      flushInterval: flushInterval,
    );
    final client = MultiIsolateKvStoreClient._(
      routerPort,
      watch,
      rootDirPath,
      folderHierarchyLevels,
      writeMaxInFlightChunks,
      KvPathCache(maxEntries: pathCacheMaxEntries),
    );
    watch.onFailure = (cause) {
      client._failInFlightCalls(KvStoreClosedException(cause));
    };
    return client;
  }

  static Future<(SendPort, _RouterWatch)> _spawnRouter({
    required String rootDirPath,
    required int numWriteWorkers,
    required int folderHierarchyLevels,
    required bool fsyncOnClose,
    required int flushThresholdBytes,
    required Duration flushInterval,
  }) async {
    final watch = _RouterWatch();
    final init = ReceivePort();
    await Isolate.spawn(
      kvRouterIsolateEntry,
      [
        rootDirPath,
        init.sendPort,
        numWriteWorkers,
        folderHierarchyLevels,
        fsyncOnClose,
        flushThresholdBytes,
        flushInterval.inMilliseconds,
        watch.sendPort,
      ],
      onExit: watch.sendPort,
      onError: watch.sendPort,
    );
    final routerPort = await Future.any<Object?>([
      init.first,
      watch.exited.then<Object?>((_) {
        throw KvStoreClosedException('The store failed while starting');
      }),
    ]) as SendPort;
    init.close();
    return (routerPort, watch);
  }

  static void _validateWriteOptions({
    required int numWriteWorkers,
    required int flushThresholdBytes,
    required Duration flushInterval,
  }) {
    if (numWriteWorkers <= 0) {
      throw ArgumentError.value(
        numWriteWorkers,
        'numWriteWorkers',
        'must be greater than zero',
      );
    }
    if (flushThresholdBytes <= 0) {
      throw ArgumentError.value(
        flushThresholdBytes,
        'flushThresholdBytes',
        'must be greater than zero',
      );
    }
    if (flushInterval.isNegative) {
      throw ArgumentError.value(
        flushInterval,
        'flushInterval',
        'must not be negative',
      );
    }
  }

  static void _validateRootDirPath(String rootDirPath) {
    if (rootDirPath.isEmpty) {
      throw ArgumentError.value(
        rootDirPath,
        'rootDirPath',
        'must not be empty',
      );
    }
  }

  static void _validateFolderHierarchyLevels(int folderHierarchyLevels) {
    if (folderHierarchyLevels < 0 || folderHierarchyLevels > 2) {
      throw ArgumentError.value(
        folderHierarchyLevels,
        'folderHierarchyLevels',
        'must be 0, 1, or 2',
      );
    }
  }

  /// Shuts down router and worker isolates. Idempotent.
  ///
  /// Writes whose data has all been sent finish first. Anything else in flight
  /// throws [KvStoreClosedException], and partial values are discarded.
  ///
  /// For read-only clients this only marks the client closed. Direct reads
  /// via [readStream] and [readBytes] remain available until [close].
  Future<void> close() async {
    if (_closed) return;
    _closed = true;

    final routerPort = _routerPort;
    if (routerPort == null) return;

    await Future.wait(_committing.toList(growable: false));

    final engine = _engine;
    if (engine != null) {
      // The engine goes on serving its other stores: only this root detaches,
      // once its temp-file sweep has stopped.
      final replyPort = ReceivePort();
      routerPort.send(<String, dynamic>{
        'type': 'detachRoot',
        'root': _rootDirPath,
        'replyPort': replyPort.sendPort,
      });
      await Future.any<Object?>([replyPort.first, _routerWatch!.exited]);
      replyPort.close();
      engine._clients.remove(this);
      _failInFlightCalls(KvStoreClosedException('The store was closed'));
      return;
    }

    final replyPort = ReceivePort();
    routerPort.send(<String, dynamic>{
      'type': 'shutdown',
      'replyPort': replyPort.sendPort,
    });
    // The router's exit also ends the wait, should it die before replying.
    await Future.any<Object?>([replyPort.first, _routerWatch!.exited]);
    replyPort.close();
    _failInFlightCalls(KvStoreClosedException('The store was closed'));
  }

  /// Streaming write into the KV store for [key] with [extension].
  ///
  /// With [durable], the value has reached stable storage when this completes,
  /// so it survives a power cut. Use it for data with no other copy; it costs a
  /// disk flush per write.
  Future<void> writeFromStream(
    String key,
    Stream<List<int>> data, {
    String extension = 'bin',
    bool truncateExisting = true,
    bool durable = false,
    KvAbortSignal? signal,
  }) =>
      _writeFrom(
        key,
        data,
        extension: extension,
        truncateExisting: truncateExisting,
        durable: durable,
        signal: signal,
      );

  /// Writes [data], a value another isolate packed, as the whole value for
  /// [key]. The bytes are handed to the write worker as they are, so the
  /// calling isolate neither copies nor reads them: a value made on worker A
  /// can pass through this isolate to the store without a copy here.
  ///
  /// [data] is consumed: it can't be read or sent again afterwards. Otherwise
  /// this works like [writeFromStream].
  Future<void> writeTransferable(
    String key,
    TransferableTypedData data, {
    String extension = 'bin',
    bool truncateExisting = true,
    bool durable = false,
    KvAbortSignal? signal,
  }) =>
      _writeFrom(
        key,
        Stream<Object>.value(data),
        extension: extension,
        truncateExisting: truncateExisting,
        durable: durable,
        signal: signal,
      );

  /// Chunks are byte lists, wrapped here, or [TransferableTypedData], sent
  /// as they are.
  Future<void> _writeFrom(
    String key,
    Stream<Object> data, {
    required String extension,
    required bool truncateExisting,
    required bool durable,
    KvAbortSignal? signal,
  }) async {
    if (signal?.aborted ?? false) {
      // Abort happened before we subscribed; still drain the caller's stream so
      // a single-subscription source (e.g. StreamController) can close cleanly.
      await _drainAndCancel(data);
      throw KvAbortException(signal!.reason);
    }
    try {
      HashedKvPath.checkExtension(extension);
    } on ArgumentError {
      await _drainAndCancel(data);
      rethrow;
    }
    _ensureWriteCapable();
    final routerPort = _routerPort!;
    final trace = KvTraceWrite.begin(key);

    final writeRequestId = _nextWriteRequestId++;
    trace?.event('write_start', {
      'ext': extension,
      'reqId': writeRequestId,
      'truncate': truncateExisting,
    });

    ReceivePort? creditPort;
    if (_writeMaxInFlightChunks > 0) {
      creditPort = ReceivePort();
    }

    final replyPort = ReceivePort();
    _toRouter(routerPort, <String, dynamic>{
      'type': 'openWrite',
      'key': key,
      'ext': extension,
      'truncate': truncateExisting,
      'durable': durable,
      'replyPort': replyPort.sendPort,
      'writeRequestId': writeRequestId,
      if (creditPort != null) 'creditPort': creditPort.sendPort,
    });

    final Map<dynamic, dynamic> ack;
    try {
      ack = await _awaitReply(replyPort, signal: signal);
    } on KvAbortException {
      _sendAbortWrite(
        routerPort: routerPort,
        key: key,
        extension: extension,
        writeRequestId: writeRequestId,
      );
      // We aborted while awaiting the open ack and never subscribed to the
      // input; drain it so a caller-owned StreamController can close cleanly.
      await _drainAndCancel(data);
      creditPort?.close();
      rethrow;
    } on KvStoreClosedException {
      await _drainAndCancel(data);
      creditPort?.close();
      rethrow;
    }
    try {
      kvThrowIfError(ack);
    } catch (_) {
      creditPort?.close();
      rethrow;
    }

    final writeId = ack['writeId'] as int;
    final workerPort = ack['workerPort'] as SendPort;
    trace?.eventWithMs('write_open_ack', {
      'ext': extension,
      'reqId': writeRequestId,
      'writeId': writeId,
    });
    trace?.slow('write_open_ack', {
      'ext': extension,
      'reqId': writeRequestId,
      'writeId': writeId,
    });

    var credits = _writeMaxInFlightChunks;
    Completer<void>? creditWaiter;
    Object? failure;
    final input = StreamIterator<Object>(data);

    // Anything that ends this write early comes through here. It may arrive
    // while the loop below waits for the caller's data or for credits, so it
    // has to wake both.
    void stop(Object reason) {
      failure ??= reason;
      unawaited(input.cancel());
      creditWaiter?.complete();
      creditWaiter = null;
    }

    void onAbort() => stop(KvAbortException(signal?.reason));

    signal?.onAbort(onAbort);
    final stopListening = _onFailure(stop);
    final creditSubscription = creditPort?.listen((message) {
      if (message is Map) {
        stop(
          message['aborted'] == true
              ? KvAbortException(message['reason'])
              : kvWriteExceptionFrom(message),
        );
        return;
      }
      credits++;
      creditWaiter?.complete();
      creditWaiter = null;
    });

    try {
      while (true) {
        if (failure != null) throw failure!;
        signal?.throwIfAborted();

        final hasNext = await input.moveNext();
        if (failure != null) throw failure!;
        if (!hasNext) break;
        final chunk = input.current;

        if (creditPort != null) {
          while (credits <= 0 && failure == null) {
            creditWaiter = Completer<void>();
            await creditWaiter!.future;
          }
          if (failure != null) throw failure!;
          credits--;
        }

        final TransferableTypedData transferable;
        if (chunk is TransferableTypedData) {
          transferable = chunk;
        } else {
          final list = chunk as List<int>;
          final bytes = list is Uint8List ? list : Uint8List.fromList(list);
          transferable = TransferableTypedData.fromList([bytes]);
        }
        workerPort.send(<String, dynamic>{
          'type': 'writeChunk',
          'writeId': writeId,
          'chunk': transferable,
        });
      }
    } catch (e) {
      _sendAbortWrite(
        routerPort: routerPort,
        key: key,
        extension: extension,
        writeRequestId: writeRequestId,
        writeId: writeId,
      );
      rethrow;
    } finally {
      stopListening();
      signal?.removeAbortListener(onAbort);
      await input.cancel();
      await creditSubscription?.cancel();
      creditPort?.close();
    }

    final endReply = ReceivePort();
    workerPort.send(<String, dynamic>{
      'type': 'writeEnd',
      'writeId': writeId,
      'replyPort': endReply.sendPort,
    });
    final commit = _awaitReply(endReply);
    final settled = commit.then<void>((_) {}, onError: (Object _) {});
    _committing.add(settled);
    final Map<dynamic, dynamic> endAck;
    try {
      endAck = await commit;
    } finally {
      _committing.remove(settled);
    }
    kvThrowIfError(endAck);
    trace?.eventWithMs('write_end_ack', {
      'ext': extension,
      'reqId': writeRequestId,
      'writeId': writeId,
    });
    trace?.slow('write_end_ack', {
      'ext': extension,
      'reqId': writeRequestId,
      'writeId': writeId,
    });
  }

  /// Caller-isolate write bypassing worker isolates.
  ///
  /// Uses the same atomic truncate semantics as worker writes but does not
  /// notify live subscribers. Suitable for bulk ingest when isolation is not
  /// needed.
  Future<void> writeFromStreamDirect(
    String key,
    Stream<List<int>> data, {
    String extension = 'bin',
    bool truncateExisting = true,
    bool durable = false,
    KvAbortSignal? signal,
  }) async {
    _ensureOpen();
    final direct = KvDirectIo(
      rootDirPath: _rootDirPath,
      folderHierarchyLevels: _folderHierarchyLevels,
    );
    await direct.writeFromStream(
      key,
      data,
      extension: extension,
      truncateExisting: truncateExisting,
      durable: durable,
      signal: signal,
    );
  }

  Stream<List<int>> subscribeLive(
    String key, {
    String extension = 'bin',
  }) {
    HashedKvPath.checkExtension(extension);
    _ensureWriteCapable();
    final routerPort = _routerPort!;

    final recv = ReceivePort();
    _toRouter(routerPort, <String, dynamic>{
      'type': 'subscribeLive',
      'key': key,
      'ext': extension,
      'subscriberPort': recv.sendPort,
    });

    late final StreamController<List<int>> controller;
    late final void Function() stopListening;

    void finish() {
      stopListening();
      recv.close();
      if (!controller.isClosed) unawaited(controller.close());
    }

    controller = StreamController<List<int>>(onCancel: finish);
    stopListening = _onFailure((failure) {
      if (!controller.isClosed) controller.addError(failure);
      finish();
    });

    recv.listen((message) {
      if (message == null) {
        finish();
      } else if (message is TransferableTypedData) {
        controller.add(message.materialize().asUint8List());
      } else {
        controller.add((message as List).cast<int>());
      }
    });

    return controller.stream;
  }

  /// File path for [key], using this client's [rootDirPath].
  String pathForKey(String key, {String extension = 'bin'}) {
    return _resolvePath(_rootDirPath, key, extension);
  }

  /// Whether a value exists for [key] and [extension] on disk.
  Future<bool> exists(String key, {String extension = 'bin'}) async {
    return _fileFor(_rootDirPath, key, extension).exists();
  }

  /// Lists stored file paths relative to [rootDirPath].
  ///
  /// Original string keys cannot be recovered from hashed paths. Each entry is
  /// a relative path such as `ab/ab12-3456-7890-cdef.bin`.
  Future<List<String>> listStoredPaths() async {
    final root = Directory(_rootDirPath);
    if (!await root.exists()) return const [];

    final paths = <String>[];
    await _collectStoredPaths(root, '', paths);
    paths.sort();
    return paths;
  }

  Future<void> _collectStoredPaths(
    Directory dir,
    String relativePrefix,
    List<String> out,
  ) async {
    await for (final entity in dir.list(followLinks: false)) {
      if (entity is Directory) {
        final name = p.basename(entity.path);
        final nextPrefix =
            relativePrefix.isEmpty ? name : p.join(relativePrefix, name);
        await _collectStoredPaths(entity, nextPrefix, out);
      } else if (entity is File && _looksLikeStoredValue(entity.path)) {
        final name = p.basename(entity.path);
        out.add(relativePrefix.isEmpty ? name : p.join(relativePrefix, name));
      }
    }
  }

  bool _looksLikeStoredValue(String filePath) {
    if (filePath.contains('.tmp')) return false;
    final fileName = p.basename(filePath);
    final dot = fileName.lastIndexOf('.');
    final stem = dot == -1 ? fileName : fileName.substring(0, dot);
    return RegExp(
      r'^[0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4}$',
    ).hasMatch(stem);
  }

  /// Read the full value as bytes in the caller isolate.
  ///
  /// Aborting [signal] stops the read where it is and throws
  /// [KvAbortException].
  Future<Uint8List> readBytes(
    String key, {
    String extension = 'bin',
    bool checkExists = true,
    KvAbortSignal? signal,
  }) async {
    if (signal == null) {
      try {
        return await _fileFor(_rootDirPath, key, extension).readAsBytes();
      } catch (e) {
        if (checkExists && kvIsNotFoundError(e)) {
          throw KvNotFoundException(key, extension);
        }
        rethrow;
      }
    }
    final bytes = BytesBuilder(copy: false);
    await for (final chunk in _readStreamAt(
      _rootDirPath,
      key,
      extension: extension,
      checkExists: checkExists,
      signal: signal,
    )) {
      bytes.add(chunk);
    }
    return bytes.takeBytes();
  }

  /// Reads many keys concurrently in the caller isolate.
  Future<Map<String, Uint8List>> readBytesAll(
    Iterable<String> keys, {
    String extension = 'bin',
    bool checkExists = true,
    KvAbortSignal? signal,
  }) async {
    final keyList = keys is List<String> ? keys : keys.toList(growable: false);
    final entries = await Future.wait(
      keyList.map(
        (key) async => MapEntry(
          key,
          await readBytes(
            key,
            extension: extension,
            checkExists: checkExists,
            signal: signal,
          ),
        ),
      ),
    );
    return Map.fromEntries(entries);
  }

  /// Read using this client's [rootDirPath].
  ///
  /// Reads run in the caller isolate. Aborting [signal] stops the read where
  /// it is and throws [KvAbortException].
  Stream<List<int>> readStream(
    String key, {
    String extension = 'bin',
    bool checkExists = true,
    KvAbortSignal? signal,
  }) {
    return _readStreamAt(
      _rootDirPath,
      key,
      extension: extension,
      checkExists: checkExists,
      signal: signal,
    );
  }

  /// Read using an explicit [rootDirPath] (e.g. when sharing path logic across clients).
  Stream<List<int>> readStreamAt(
    String rootDirPath,
    String key, {
    String extension = 'bin',
    bool checkExists = true,
    KvAbortSignal? signal,
  }) {
    return _readStreamAt(
      rootDirPath,
      key,
      extension: extension,
      checkExists: checkExists,
      signal: signal,
    );
  }

  Stream<List<int>> _readStreamAt(
    String rootDirPath,
    String key, {
    required String extension,
    required bool checkExists,
    KvAbortSignal? signal,
  }) async* {
    final file = _fileFor(rootDirPath, key, extension);
    final input = StreamIterator<List<int>>(file.openRead());
    var aborted = false;
    void onAbort() {
      aborted = true;
      input.cancel();
    }

    signal?.onAbort(onAbort);

    try {
      while (true) {
        signal?.throwIfAborted();
        if (aborted) {
          throw KvAbortException(signal?.reason);
        }
        if (!await input.moveNext()) {
          break;
        }
        yield input.current;
      }
      // An abort while waiting for the next chunk ends the stream early. That
      // must not pass for the end of the value.
      if (aborted) throw KvAbortException(signal?.reason);
    } catch (e) {
      if (aborted && e is! KvAbortException) {
        throw KvAbortException(signal?.reason);
      }
      if (checkExists && kvIsNotFoundError(e)) {
        throw KvNotFoundException(key, extension);
      }
      rethrow;
    } finally {
      signal?.removeAbortListener(onAbort);
      await input.cancel();
    }
  }

  /// Subscribes to and immediately cancels [data] so a caller-provided
  /// single-subscription stream can complete its own `close()` even when the
  /// write is aborted before the main pump loop subscribes.
  Future<void> _drainAndCancel(Stream<Object> data) async {
    try {
      final sub = data.listen(null, cancelOnError: true);
      await sub.cancel();
    } catch (_) {}
  }

  void _sendAbortWrite({
    required SendPort routerPort,
    required String key,
    required String extension,
    required int writeRequestId,
    int? writeId,
  }) {
    _toRouter(routerPort, <String, dynamic>{
      'type': 'abortWrite',
      'key': key,
      'ext': extension,
      'writeRequestId': writeRequestId,
      if (writeId != null) 'writeId': writeId,
    });
  }

  /// Deletes a key directly in the caller isolate.
  ///
  /// Does not coordinate with active worker writes for the same key. Prefer
  /// [delete] when a spawned client may have in-flight writes.
  Future<void> deleteLocal(String key, {String extension = 'bin'}) async {
    _ensureOpen();
    final direct = KvDirectIo(
      rootDirPath: _rootDirPath,
      folderHierarchyLevels: _folderHierarchyLevels,
    );
    await direct.delete(key, extension: extension);
  }

  /// Deletes the file at [path] in this store's folder, after any write to
  /// that file. For a value whose key is no longer known (its path was kept
  /// elsewhere) and for files an older layout left in the folder. A missing
  /// file is not an error. [path] is absolute or relative to [rootDirPath].
  Future<void> deleteFile(String path) => _fileCommand(<String, dynamic>{
        'type': 'deleteFile',
        'path': _pathInRoot(path),
      });

  /// Renames the file at [from] to [to], both in this store's folder, after
  /// any write to [from]. Replaces [to]. Fails when [from] is missing.
  ///
  /// Only writes to [from] are waited for: rename to a path the store may be
  /// writing at the same moment and either file can win.
  Future<void> renameFile(String from, String to) =>
      _fileCommand(<String, dynamic>{
        'type': 'renameFile',
        'from': _pathInRoot(from),
        'to': _pathInRoot(to),
      });

  /// Deletes everything in this store's folder. Writes running or queued in
  /// it fail with [KvAbortException], and commits in flight end first, so
  /// nothing written before the call survives it. The store stays open;
  /// writes started after the call run as usual.
  Future<void> clear() async {
    _ensureWriteCapable();
    final replyPort = ReceivePort();
    final done = Completer<void>();
    int? expected;
    var answers = 0;
    Object? error;
    final stopListening = _onFailure((failure) {
      if (!done.isCompleted) done.completeError(failure);
    });
    replyPort.listen((message) {
      final reply = message as Map;
      if (reply.containsKey('workers')) {
        expected = reply['workers'] as int;
      } else {
        answers++;
        if (reply['error'] != null) error ??= kvWriteExceptionFrom(reply);
      }
      if (answers == expected && !done.isCompleted) done.complete();
    });
    _toRouter(_routerPort!, <String, dynamic>{
      'type': 'clearRoot',
      'replyPort': replyPort.sendPort,
    });
    try {
      await done.future;
    } finally {
      stopListening();
      replyPort.close();
    }
    if (error != null) throw error!;

    final root = Directory(_rootDirPath);
    if (!await root.exists()) return;
    await for (final entity in root.list(followLinks: false)) {
      try {
        await entity.delete(recursive: true);
      } on FileSystemException catch (e) {
        if (!kvIsPathNotFound(e)) rethrow;
      }
    }
  }

  Future<void> _fileCommand(Map<String, dynamic> cmd) async {
    _ensureWriteCapable();
    final replyPort = ReceivePort();
    cmd['replyPort'] = replyPort.sendPort;
    _toRouter(_routerPort!, cmd);
    kvThrowIfError(await _awaitReply(replyPort));
  }

  /// [path] as an absolute path, which must lie inside [rootDirPath].
  String _pathInRoot(String path) {
    final full = p.normalize(
      p.isAbsolute(path) ? path : p.join(_rootDirPath, path),
    );
    if (!p.isWithin(_rootDirPath, full)) {
      throw ArgumentError.value(path, 'path', 'is not inside $_rootDirPath');
    }
    return full;
  }

  Future<void> delete(String key, {String extension = 'bin'}) async {
    HashedKvPath.checkExtension(extension);
    _ensureWriteCapable();
    final routerPort = _routerPort!;

    final replyPort = ReceivePort();
    _toRouter(routerPort, <String, dynamic>{
      'type': 'delete',
      'key': key,
      'ext': extension,
      'replyPort': replyPort.sendPort,
    });
    kvThrowIfError(await _awaitReply(replyPort));
  }
}

/// One router and write-worker pool shared by several stores, each in its
/// own root folder. A store opened on the engine works like one from
/// [MultiIsolateKvStoreClient.spawn], but costs no isolates of its own, so an
/// app with many folders runs two or three isolates instead of that many per
/// folder.
///
/// Closing a store detaches its root; the engine stays up for the others.
/// [close] shuts the engine down, and its stores close with it. If one of
/// the engine's isolates dies, every store on it fails its calls in flight
/// with [KvStoreClosedException] and is closed, as a spawned store would be.
class KvWriteEngine {
  KvWriteEngine._(this._routerPort, this._watch) {
    _watch.onFailure = (cause) {
      _closed = true;
      _failAll(KvStoreClosedException(cause));
    };
  }

  final SendPort _routerPort;
  final _RouterWatch _watch;
  final _clients = <MultiIsolateKvStoreClient>{};
  bool _closed = false;

  /// Whether the engine was closed or one of its isolates died.
  bool get isClosed => _closed;

  /// Stores open on this engine.
  int get storeCount => _clients.length;

  /// Spawns the router and [numWriteWorkers] write workers.
  static Future<KvWriteEngine> spawn({
    int numWriteWorkers = 2,
    bool fsyncOnClose = false,
    int flushThresholdBytes = 64 * 1024,
    Duration flushInterval = const Duration(milliseconds: 100),
  }) async {
    MultiIsolateKvStoreClient._validateWriteOptions(
      numWriteWorkers: numWriteWorkers,
      flushThresholdBytes: flushThresholdBytes,
      flushInterval: flushInterval,
    );
    final (routerPort, watch) = await MultiIsolateKvStoreClient._spawnRouter(
      rootDirPath: '',
      numWriteWorkers: numWriteWorkers,
      folderHierarchyLevels: 1,
      fsyncOnClose: fsyncOnClose,
      flushThresholdBytes: flushThresholdBytes,
      flushInterval: flushInterval,
    );
    return KvWriteEngine._(routerPort, watch);
  }

  /// Opens the store in [rootDirPath] on this engine. Options mean what they
  /// mean for [MultiIsolateKvStoreClient.spawn].
  Future<MultiIsolateKvStoreClient> open({
    required String rootDirPath,
    int folderHierarchyLevels = 1,
    int writeMaxInFlightChunks = 8,
    bool wipeOnLayoutMismatch = false,
    int pathCacheMaxEntries = 4096,
  }) async {
    if (_closed) throw StateError('KV write engine is closed');
    MultiIsolateKvStoreClient._validateRootDirPath(rootDirPath);
    MultiIsolateKvStoreClient._validateFolderHierarchyLevels(
      folderHierarchyLevels,
    );
    if (writeMaxInFlightChunks < 0) {
      throw ArgumentError.value(
        writeMaxInFlightChunks,
        'writeMaxInFlightChunks',
        'must not be negative',
      );
    }
    if (pathCacheMaxEntries < 0) {
      throw ArgumentError.value(
        pathCacheMaxEntries,
        'pathCacheMaxEntries',
        'must not be negative',
      );
    }

    await ensureKvStoreLayout(
      rootDirPath: rootDirPath,
      wipeOnLayoutMismatch: wipeOnLayoutMismatch,
    );

    final replyPort = ReceivePort();
    _routerPort.send(<String, dynamic>{
      'type': 'attachRoot',
      'root': rootDirPath,
      'replyPort': replyPort.sendPort,
    });
    try {
      await Future.any<Object?>([
        replyPort.first,
        _watch.exited.then<Object?>((_) {
          throw KvStoreClosedException('The store\'s engine has stopped');
        }),
      ]);
    } finally {
      replyPort.close();
    }

    final client = MultiIsolateKvStoreClient._(
      _routerPort,
      _watch,
      rootDirPath,
      folderHierarchyLevels,
      writeMaxInFlightChunks,
      KvPathCache(maxEntries: pathCacheMaxEntries),
    ).._engine = this;
    if (_closed) {
      client._failInFlightCalls(
        KvStoreClosedException('The store\'s engine has stopped'),
      );
    } else {
      _clients.add(client);
    }
    return client;
  }

  void _failAll(Object failure) {
    for (final client in _clients.toList(growable: false)) {
      client._failInFlightCalls(failure);
    }
    _clients.clear();
  }

  /// Shuts the router and workers down. Writes whose data has all been sent
  /// finish first; the engine's stores are closed. Idempotent.
  Future<void> close() async {
    if (_closed) return;
    _closed = true;
    for (final client in _clients) {
      client._closed = true;
    }
    await Future.wait([
      for (final client in _clients) ...client._committing,
    ]);
    final replyPort = ReceivePort();
    _routerPort.send(<String, dynamic>{
      'type': 'shutdown',
      'replyPort': replyPort.sendPort,
    });
    await Future.any<Object?>([replyPort.first, _watch.exited]);
    replyPort.close();
    _failAll(KvStoreClosedException('The store was closed'));
  }
}
