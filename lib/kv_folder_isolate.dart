import 'dart:io';
import 'dart:isolate';

import 'hashed_kv_path.dart';
import 'kv_exceptions.dart';

typedef _Cmd = Map<String, dynamic>;

/// Master folder isolate: handles all directory creation operations.
void kvFolderIsolateEntry(List<dynamic> args) async {
  final String rootDirPath = args[0] as String;
  final SendPort initPort = args[1] as SendPort;
  final int folderHierarchyLevels = (args.length > 2 ? args[2] as int : 1);
  final createdFolders = <String>{};

  final cmdPort = ReceivePort();
  initPort.send(cmdPort.sendPort);

  await for (final raw in cmdPort) {
    final cmd = raw as _Cmd;
    final type = cmd['type'] as String;

    if (type == 'shutdown') {
      Isolate.exit();
    }

    if (type != 'ensureFolder') continue;

    final replyPort = cmd['replyPort'] as SendPort;

    try {
      final folderPath = cmd.containsKey('folderPath')
          ? cmd['folderPath'] as String
          : HashedKvPath.folderPathForKey(
              rootDirPath,
              cmd['key'] as String,
              folderHierarchyLevels,
            );

      if (!createdFolders.contains(folderPath)) {
        await Directory(folderPath).create(recursive: true);
        createdFolders.add(folderPath);
      }

      kvSendOk(replyPort);
    } catch (e, st) {
      kvSendError(replyPort, e, st);
    }
  }
}
