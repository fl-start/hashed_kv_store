import 'dart:async';
import 'dart:isolate';

import 'hashed_kv_path.dart';
import 'kv_commit.dart';
import 'kv_exceptions.dart';
import 'kv_trace.dart';
import 'kv_worker_isolate.dart';

typedef _Cmd = Map<String, dynamic>;

/// Router isolate entry.
///
/// With an empty root the router serves a [KvWriteEngine]: each command
/// names its store's root and folder levels, and stores attach and detach
/// with `attachRoot` and `detachRoot`. Keys are scoped by root before they
/// reach a worker, so the same key in two stores never shares a write queue,
/// an abort or a live subscription.
void kvRouterIsolateEntry(List<dynamic> args) async {
  final String rootDirPath = args[0] as String;
  final SendPort initPort = args[1] as SendPort;
  final int numWriteWorkers = args[2] as int;
  final int folderHierarchyLevels = args[3] as int;
  final bool fsyncOnClose = args[4] as bool;
  final int flushThresholdBytes = args[5] as int;
  final int flushIntervalMs = args[6] as int;
  final SendPort lifeline = args[7] as SendPort;

  // Commands go to a worker by the file they touch, so a write, a delete of
  // its key and a delete or rename by that file's path all reach the same
  // worker, in order, whichever store or spelling named the file.
  int workerIndexForPath(String path) {
    final id = kvPathId(path);
    var hash = 0;
    for (var i = 0; i < id.length; i++) {
      hash = (hash * 31 + id.codeUnitAt(i)) & 0x7fffffff;
    }
    return hash % numWriteWorkers;
  }

  final writeWorkers = <SendPort>[];
  final allChildrenExited = Completer<void>();
  final childCount = numWriteWorkers;

  var shuttingDown = false;
  // Temp-file sweeps by root, and how many stores have each root open.
  final sweeps = <String, Future<void>>{};
  final attached = <String, int>{};

  void startSweep(String root) {
    sweeps[root] = kvSweepAbandonedTempFiles(
      root,
      shouldStop: () =>
          shuttingDown || (rootDirPath != root && (attached[root] ?? 0) == 0),
    );
  }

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

  /// The value's file for [cmd], from the store's root when it names one.
  String filePathFor(_Cmd cmd) => HashedKvPath.pathForKey(
        cmd['root'] as String? ?? rootDirPath,
        cmd['key'] as String,
        cmd['ext'] as String,
        cmd['levels'] as int? ?? folderHierarchyLevels,
      );

  /// Scopes the key of a shared engine's command by its store's root.
  void scopeKey(_Cmd cmd) {
    final root = cmd['root'] as String?;
    if (root != null) cmd['key'] = '$root\u0000${cmd['key']}';
  }

  void handleOpenWrite(_Cmd cmd) {
    final key = cmd['key'] as String;
    final ext = cmd['ext'] as String;
    final replyPort = cmd['replyPort'] as SendPort;
    try {
      cmd['filePath'] = filePathFor(cmd);
    } catch (e, st) {
      kvSendError(replyPort, e, st);
      return;
    }
    scopeKey(cmd);
    final workerIdx = workerIndexForPath(cmd['filePath'] as String);
    final trace = KvTraceWrite.begin(key);
    trace?.event('router_open_write', {'ext': ext, 'worker': workerIdx});
    writeWorkers[workerIdx].send(cmd);
  }

  void handleDelete(_Cmd cmd) {
    cmd['filePath'] = filePathFor(cmd);
    scopeKey(cmd);
    writeWorkers[workerIndexForPath(cmd['filePath'] as String)].send(cmd);
  }

  void forwardToWorker(_Cmd cmd) {
    final path = filePathFor(cmd);
    scopeKey(cmd);
    writeWorkers[workerIndexForPath(path)].send(cmd);
  }

  /// A delete or rename by path goes to the worker that writes that file.
  void forwardByPath(_Cmd cmd, String path) {
    writeWorkers[workerIndexForPath(path)].send(cmd);
  }

  /// Every worker drops its writes in the root, then answers on the reply
  /// port, which first learns how many answers to wait for.
  void handleClearRoot(_Cmd cmd) {
    cmd['root'] = cmd['root'] as String? ?? rootDirPath;
    (cmd['replyPort'] as SendPort).send(<String, dynamic>{
      'workers': writeWorkers.length,
    });
    for (final port in writeWorkers) {
      port.send(cmd);
    }
  }

  void handleAttachRoot(_Cmd cmd) {
    final root = cmd['root'] as String;
    final count = (attached[root] ?? 0) + 1;
    attached[root] = count;
    if (count == 1) startSweep(root);
    kvSendOk(cmd['replyPort'] as SendPort);
  }

  /// Answers once the root's sweep has stopped, so the caller may delete it.
  Future<void> handleDetachRoot(_Cmd cmd) async {
    final root = cmd['root'] as String;
    final count = (attached[root] ?? 1) - 1;
    if (count <= 0) {
      attached.remove(root);
      await sweeps.remove(root);
    } else {
      attached[root] = count;
    }
    kvSendOk(cmd['replyPort'] as SendPort);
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
    await Future.wait(sweeps.values);
    kvSendOk(replyPort);
    Isolate.exit();
  }

  final routerPort = ReceivePort();
  initPort.send(routerPort.sendPort);
  // In the router, which otherwise only forwards: the listing runs on dart:io's
  // own threads and nothing waits for it except shutdown.
  if (rootDirPath.isNotEmpty) startSweep(rootDirPath);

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
      case 'deleteFile':
        forwardByPath(cmd, cmd['path'] as String);
        break;
      case 'renameFile':
        forwardByPath(cmd, cmd['from'] as String);
        break;
      case 'clearRoot':
        handleClearRoot(cmd);
        break;
      case 'attachRoot':
        handleAttachRoot(cmd);
        break;
      case 'detachRoot':
        unawaited(handleDetachRoot(cmd));
        break;
      case 'shutdown':
        unawaited(handleShutdown(cmd['replyPort'] as SendPort));
        break;
      default:
        break;
    }
  });
}
