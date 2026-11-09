import 'dart:async';
import 'dart:isolate';

import 'hashed_kv_path.dart';
import 'kv_commit.dart';
import 'kv_exceptions.dart';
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
  final allChildrenExited = Completer<void>();
  final childCount = numWriteWorkers;

  var shuttingDown = false;
  Future<void> sweep = Future<void>.value();
  var childrenExited = 0;
  String? lastChildError;

  List<SendPort> childPorts() => writeWorkers;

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

  void handleOpenWrite(_Cmd cmd) {
    final key = cmd['key'] as String;
    final ext = cmd['ext'] as String;
    final replyPort = cmd['replyPort'] as SendPort;
    final workerIdx = workerIndexForKey(key);
    final trace = KvTraceWrite.begin(key);
    trace?.event('router_open_write', {'ext': ext, 'worker': workerIdx});

    try {
      cmd['filePath'] = HashedKvPath.pathForKey(
        rootDirPath,
        key,
        ext,
        folderHierarchyLevels,
      );
    } catch (e, st) {
      kvSendError(replyPort, e, st);
      return;
    }
    writeWorkers[workerIdx].send(cmd);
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
    // A caller deleting the root right after close must not find it held open.
    await sweep;
    kvSendOk(replyPort);
    Isolate.exit();
  }

  final routerPort = ReceivePort();
  initPort.send(routerPort.sendPort);
  // In the router, which otherwise only forwards: the listing runs on dart:io's
  // own threads and nothing waits for it except shutdown.
  sweep = kvSweepAbandonedTempFiles(
    rootDirPath,
    shouldStop: () => shuttingDown,
  );

  // Every command is forwarded before the next one is read, so commands for a
  // worker reach it in the order they arrived. An abort or delete that
  // overtook the write it follows would find nothing to act on, and the write
  // would then run anyway. Keep these handlers free of awaits.
  routerPort.listen((raw) {
    final cmd = raw as _Cmd;
    final type = cmd['type'] as String;

    switch (type) {
      case 'openWrite':
        handleOpenWrite(cmd);
        break;
      case 'subscribeLive':
      case 'abortWrite':
        forwardToWorker(cmd);
        break;
      case 'delete':
        handleDelete(cmd);
        break;
      case 'shutdown':
        unawaited(handleShutdown(cmd['replyPort'] as SendPort));
        break;
      default:
        break;
    }
  });
}
