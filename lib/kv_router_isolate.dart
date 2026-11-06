import 'dart:async';
import 'dart:isolate';

import 'hashed_kv_path.dart';
import 'kv_exceptions.dart';
import 'kv_folder_isolate.dart';
import 'kv_trace.dart';
import 'kv_worker_isolate.dart';

typedef _Cmd = Map<String, dynamic>;

/// Router isolate entry.
void kvRouterIsolateEntry(List<dynamic> args) async {
  final String rootDirPath = args[0] as String;
  final SendPort initPort = args[1] as SendPort;
  final int numWriteWorkers = args[2] as int;
  final int folderHierarchyLevels = args[3] as int;
  final bool fsyncOnClose = args[4] as bool;
  final int flushThresholdBytes = args[5] as int;
  final int flushIntervalMs = args[6] as int;
  final SendPort lifeline = args[7] as SendPort;

  int workerIndexForKey(String key) {
    final digest = HashedKvPath.crockfordBase32ForKey(key);
    var hash = 0;
    for (var i = 0; i < digest.length && i < 4; i++) {
      hash = (hash * 31 + digest.codeUnitAt(i)) & 0x7fffffff;
    }
    return hash % numWriteWorkers;
  }

  final writeWorkers = <SendPort>[];
  final folderEnsuresInFlight = <String, Future<void>>{};
  final shardTails = List<Future<void>>.filled(
    numWriteWorkers,
    Future<void>.value(),
  );
  final allChildrenExited = Completer<void>();
  final childCount = numWriteWorkers + 1;

  SendPort? folderPort;
  var shuttingDown = false;
  var childrenExited = 0;
  String? lastChildError;

  List<SendPort> childPorts() => [
        ...writeWorkers,
        if (folderPort case final folder?) folder,
      ];

  // A dead isolate discards whatever is sent to it, so nothing would ever
  // answer the callers still waiting on it. The store can't continue without
  // it: tell the client, which fails those calls, and take the rest down.
  void onChildEvent(Object? event) {
    if (event is List) {
      lastChildError = event.first?.toString();
      return;
    }
    childrenExited++;
    if (childrenExited == childCount && !allChildrenExited.isCompleted) {
      allChildrenExited.complete();
    }
    if (shuttingDown) return;

    shuttingDown = true;
    lifeline.send(<String, dynamic>{
      'error': lastChildError ?? 'A store isolate exited unexpectedly',
    });
    for (final port in childPorts()) {
      port.send(<String, dynamic>{'type': 'shutdown'});
    }
    Isolate.exit();
  }

  final childEvents = ReceivePort()..listen(onChildEvent);

  for (var i = 0; i < numWriteWorkers; i++) {
    final init = ReceivePort();
    await Isolate.spawn(
      kvWriteWorkerIsolateEntry,
      [
        rootDirPath,
        init.sendPort,
        folderHierarchyLevels,
        i,
        fsyncOnClose,
        flushThresholdBytes,
        flushIntervalMs,
      ],
      onExit: childEvents.sendPort,
      onError: childEvents.sendPort,
    );
    writeWorkers.add(await init.first as SendPort);
  }

  final folderInit = ReceivePort();
  await Isolate.spawn(
    kvFolderIsolateEntry,
    [rootDirPath, folderInit.sendPort, folderHierarchyLevels],
    onExit: childEvents.sendPort,
    onError: childEvents.sendPort,
  );
  folderPort = await folderInit.first as SendPort;

  Future<void> ensureFolderOnce(String folderPath) async {
    final folderReply = ReceivePort();
    folderPort!.send(<String, dynamic>{
      'type': 'ensureFolder',
      'folderPath': folderPath,
      'replyPort': folderReply.sendPort,
    });
    final folderResult = await folderReply.first as Map;
    folderReply.close();

    if (folderResult.containsKey('error')) {
      throw StateError(folderResult['error'] as String);
    }
  }

  Future<void> ensureFolder(String folderPath) async {
    final inFlight = folderEnsuresInFlight[folderPath];
    if (inFlight != null) {
      await inFlight;
      return;
    }

    final future = ensureFolderOnce(folderPath);
    folderEnsuresInFlight[folderPath] = future;
    try {
      await future;
    } finally {
      folderEnsuresInFlight.remove(folderPath);
    }
  }

  Future<void> handleOpenWrite(_Cmd cmd) async {
    final key = cmd['key'] as String;
    final ext = cmd['ext'] as String;
    final replyPort = cmd['replyPort'] as SendPort;
    final workerIdx = workerIndexForKey(key);
    final trace = KvTraceWrite.begin(key);
    trace?.event('router_open_write', {'ext': ext, 'worker': workerIdx});

    try {
      final paths = HashedKvPath.pathsForKey(
        rootDirPath,
        key,
        ext,
        folderHierarchyLevels,
      );
      await ensureFolder(paths.folderPath);
      trace?.slow('router_ensure_folder', {'ext': ext, 'worker': workerIdx});

      cmd['filePath'] = paths.filePath;
      writeWorkers[workerIdx].send(cmd);
      trace?.eventWithMs('router_open_write_forwarded', {
        'ext': ext,
        'worker': workerIdx,
      });
    } catch (e, st) {
      trace?.eventWithMs('router_open_write_failed', {
        'ext': ext,
        'worker': workerIdx,
        'error': e.toString(),
      });
      kvSendError(replyPort, e, st);
    }
  }

  void handleOpenRead(_Cmd cmd) {
    final key = cmd['key'] as String;
    cmd['filePath'] = HashedKvPath.pathForKey(
      rootDirPath,
      key,
      cmd['ext'] as String,
      folderHierarchyLevels,
    );
    writeWorkers[workerIndexForKey(key)].send(cmd);
  }

  void handleDelete(_Cmd cmd) {
    final key = cmd['key'] as String;
    cmd['filePath'] = HashedKvPath.pathForKey(
      rootDirPath,
      key,
      cmd['ext'] as String,
      folderHierarchyLevels,
    );
    writeWorkers[workerIndexForKey(key)].send(cmd);
  }

  void forwardToWorker(_Cmd cmd) {
    writeWorkers[workerIndexForKey(cmd['key'] as String)].send(cmd);
  }

  Future<void> handleShutdown(SendPort replyPort) async {
    if (shuttingDown) {
      kvSendOk(replyPort);
      return;
    }
    shuttingDown = true;

    for (final port in childPorts()) {
      port.send(<String, dynamic>{'type': 'shutdown'});
    }
    await allChildrenExited.future;
    kvSendOk(replyPort);
    Isolate.exit();
  }

  // Commands for one worker leave in the order they arrived, even when one has
  // to wait here for its folder. An abort or delete that overtook the write it
  // follows would find nothing to act on, and the write would then run anyway.
  void inShardOrder(_Cmd cmd, FutureOr<void> Function(_Cmd cmd) handler) {
    final shard = workerIndexForKey(cmd['key'] as String);
    shardTails[shard] = shardTails[shard].then((_) => handler(cmd));
  }

  final routerPort = ReceivePort();
  initPort.send(routerPort.sendPort);

  routerPort.listen((raw) {
    final cmd = raw as _Cmd;
    final type = cmd['type'] as String;

    switch (type) {
      case 'openWrite':
        inShardOrder(cmd, handleOpenWrite);
        break;
      case 'subscribeLive':
      case 'abortWrite':
      case 'cancelRead':
        inShardOrder(cmd, forwardToWorker);
        break;
      case 'delete':
        inShardOrder(cmd, handleDelete);
        break;
      case 'openRead':
        inShardOrder(cmd, handleOpenRead);
        break;
      case 'shutdown':
        unawaited(handleShutdown(cmd['replyPort'] as SendPort));
        break;
      default:
        break;
    }
  });
}
