import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:hashed_kv_store/hashed_kv_store.dart';
import 'package:hashed_kv_store/kv_commit.dart';
import 'package:hashed_kv_store/kv_fsync.dart';
import 'package:hashed_kv_store/kv_layout_migration.dart';
import 'package:hashed_kv_store/kv_router_isolate.dart';
import 'package:hashed_kv_store/kv_worker_isolate.dart';
import 'package:path/path.dart' as p;
import 'package:test/test.dart';

void unawaited(Future<void> future) {
  // Helper to avoid unawaited warnings in tests
}

void main() {
  late Directory tempDir;
  late MultiIsolateKvStoreClient store;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('hashed_kv_test_');
    store = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: tempDir.path,
      numWriteWorkers: 2,
    );
  });

  tearDown(() async {
    await store.close();
    if (await tempDir.exists()) {
      try {
        await tempDir.delete(recursive: true);
      } catch (e) {
        // Ignore cleanup errors
      }
    }
  });

  test('write and read stream', () async {
    const key = 'test:key:1';
    const ext = 'txt';
    const content = 'Hello, World!';

    // Write
    final writeStream = Stream<List<int>>.fromIterable([
      utf8.encode(content),
    ]);
    await store.writeFromStream(key, writeStream, extension: ext);

    // Read
    final readStream = store.readStream(key, extension: ext);
    final bytes = <int>[];
    await for (final chunk in readStream) {
      bytes.addAll(chunk);
    }

    expect(utf8.decode(bytes), equals(content));
  });

  test('read non-existent key throws error', () async {
    const key = 'non:existent';
    const ext = 'bin';

    final readStream = store.readStream(key, extension: ext);
    expect(
      () async => await readStream.forEach((_) {}),
      throwsA(isA<KvNotFoundException>()),
    );
  });

  test('live subscription receives chunks as written', () async {
    const key = 'live:test';
    const ext = 'log';

    final receivedChunks = <List<int>>[];
    final subscription = store.subscribeLive(key, extension: ext).listen(
      (chunk) {
        receivedChunks.add(chunk);
      },
    );

    // Wait a bit for subscription to register
    await Future.delayed(const Duration(milliseconds: 100));

    // Write chunks
    final controller = StreamController<List<int>>();
    final writeFuture = store.writeFromStream(
      key,
      controller.stream,
      extension: ext,
    );

    controller.add(utf8.encode('chunk1\n'));
    await Future.delayed(const Duration(milliseconds: 50));
    controller.add(utf8.encode('chunk2\n'));
    await Future.delayed(const Duration(milliseconds: 50));
    controller.add(utf8.encode('chunk3\n'));

    await controller.close();
    await writeFuture;

    // Wait for subscription to receive all chunks
    await Future.delayed(const Duration(milliseconds: 200));

    expect(receivedChunks.length, greaterThan(0));
    final allBytes = receivedChunks.expand((chunk) => chunk).toList();
    final content = utf8.decode(allBytes);
    expect(content, contains('chunk1'));
    expect(content, contains('chunk2'));
    expect(content, contains('chunk3'));

    await subscription.cancel();
  });

  test('writes for same key are queued', () async {
    const key = 'queued:test';
    const ext = 'txt';

    final write1Complete = Completer<void>();
    final write2Complete = Completer<void>();

    // Start first write
    final controller1 = StreamController<List<int>>();
    unawaited(
      store.writeFromStream(key, controller1.stream, extension: ext).then(
            (_) => write1Complete.complete(),
          ),
    );

    // Wait a bit for first write to start
    await Future.delayed(const Duration(milliseconds: 50));

    // Start second write (should be queued)
    final controller2 = StreamController<List<int>>();
    unawaited(
      store.writeFromStream(key, controller2.stream, extension: ext).then(
            (_) => write2Complete.complete(),
          ),
    );

    // Send data to first write
    controller1.add(utf8.encode('write1\n'));
    await Future.delayed(const Duration(milliseconds: 100));
    controller1.add(utf8.encode('write1_end\n'));
    await controller1.close();

    // Wait for first write to complete
    await write1Complete.future;
    await Future.delayed(const Duration(milliseconds: 100));

    // Now send data to second write (should now be active)
    controller2.add(utf8.encode('write2\n'));
    await Future.delayed(const Duration(milliseconds: 100));
    controller2.add(utf8.encode('write2_end\n'));
    await controller2.close();

    await write2Complete.future;
    await Future.delayed(const Duration(milliseconds: 100));

    // Read back - second write should have overwritten first (truncateExisting=true by default)
    final readStream = store.readStream(key, extension: ext);
    final bytes = <int>[];
    await for (final chunk in readStream) {
      bytes.addAll(chunk);
    }

    final content = utf8.decode(bytes);
    // Since truncateExisting=true, only write2 should be present
    expect(content, contains('write2'));
    expect(content, isNot(contains('write1')));
  });

  test('delete removes key', () async {
    const key = 'delete:test';
    const ext = 'bin';

    // Write
    await store.writeFromStream(
      key,
      Stream.value([1, 2, 3, 4, 5]),
      extension: ext,
    );

    // Wait for write to complete
    await Future.delayed(const Duration(milliseconds: 100));

    // Delete
    await store.delete(key, extension: ext);

    // Read should fail
    final readStream = store.readStream(key, extension: ext);
    expect(
      () async => await readStream.forEach((_) {}),
      throwsA(isA<KvNotFoundException>()),
    );
  });

  test('different extensions for same key are separate', () async {
    const key = 'same:key';
    const content1 = 'content1';
    const content2 = 'content2';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode(content1)),
      extension: 'ext1',
    );

    await Future.delayed(const Duration(milliseconds: 100));

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode(content2)),
      extension: 'ext2',
    );

    await Future.delayed(const Duration(milliseconds: 100));

    final read1 = store.readStream(key, extension: 'ext1');
    final bytes1 = <int>[];
    await for (final chunk in read1) {
      bytes1.addAll(chunk);
    }
    expect(utf8.decode(bytes1), equals(content1));

    final read2 = store.readStream(key, extension: 'ext2');
    final bytes2 = <int>[];
    await for (final chunk in read2) {
      bytes2.addAll(chunk);
    }
    expect(utf8.decode(bytes2), equals(content2));
  });

  test('storage path uses lowercase Crockford Base32 layout', () async {
    const key = 'layout:test:key';
    const ext = 'dat';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('payload')),
      extension: ext,
    );

    await Future.delayed(const Duration(milliseconds: 150));

    final allEntries = tempDir
        .listSync(recursive: true)
        .whereType<File>()
        .where((f) => !p.basename(f.path).startsWith('.'))
        .map((f) => f.path)
        .toList();

    expect(allEntries, hasLength(1));

    final relative = p.relative(allEntries.first, from: tempDir.path);
    expect(
      relative,
      matches(
        RegExp(
          r'^[0-9a-z]{2}[/\\][0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4}\.dat$',
        ),
      ),
      reason:
          'Path should use default 1-level folder hierarchy with Crockford Base32',
    );
    expect(relative, isNot(matches(RegExp(r'[ilo]'))));
  });

  test('truncate write keeps old content visible until complete', () async {
    const key = 'atomic:replace';
    const ext = 'txt';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('version1')),
      extension: ext,
    );

    final controller = StreamController<List<int>>();
    final writeFuture = store.writeFromStream(
      key,
      controller.stream,
      extension: ext,
    );

    await Future.delayed(const Duration(milliseconds: 80));

    final midBytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      midBytes.addAll(chunk);
    }
    expect(utf8.decode(midBytes), equals('version1'));

    controller.add(utf8.encode('version2'));
    await controller.close();
    await writeFuture;

    final finalBytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      finalBytes.addAll(chunk);
    }
    expect(utf8.decode(finalBytes), equals('version2'));
  });

  test('append mode preserves existing content', () async {
    const key = 'append:test';
    const ext = 'txt';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('part1')),
      extension: ext,
    );

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('part2')),
      extension: ext,
      truncateExisting: false,
    );

    final bytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals('part1part2'));
  });

  test('delete waits for active write to finish', () async {
    const key = 'delete:during:write';
    const ext = 'txt';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('keep-until-delete')),
      extension: ext,
    );

    final controller = StreamController<List<int>>();
    final writeFuture = store.writeFromStream(
      key,
      controller.stream,
      extension: ext,
    );

    await Future.delayed(const Duration(milliseconds: 50));

    final deleteFuture = store.delete(key, extension: ext);
    controller.add(utf8.encode('should-not-appear'));
    await controller.close();
    await writeFuture;
    await deleteFuture;

    final readStream = store.readStream(key, extension: ext);
    expect(
      () async => await readStream.forEach((_) {}),
      throwsA(isA<KvNotFoundException>()),
    );
  });

  test('different keys can be written concurrently across workers', () async {
    const key1 = 'concurrent:key:alpha';
    const key2 = 'concurrent:key:beta';
    const ext = 'txt';

    final firstController = StreamController<List<int>>();
    final secondController = StreamController<List<int>>();

    var secondWriteCompleted = false;

    final firstWrite =
        store.writeFromStream(key1, firstController.stream, extension: ext);

    await Future.delayed(const Duration(milliseconds: 60));

    final secondWrite =
        store.writeFromStream(key2, secondController.stream, extension: ext);
    secondWrite.whenComplete(() {
      secondWriteCompleted = true;
    });

    secondController.add(utf8.encode('second\n'));
    await secondController.close();
    await secondWrite;

    // Different keys may complete independently while another write is active.
    expect(secondWriteCompleted, isTrue);

    firstController.add(utf8.encode('first\n'));
    await firstController.close();
    await firstWrite;

    final key1Bytes = <int>[];
    await for (final chunk in store.readStream(key1, extension: ext)) {
      key1Bytes.addAll(chunk);
    }
    expect(utf8.decode(key1Bytes), contains('first'));

    final key2Bytes = <int>[];
    await for (final chunk in store.readStream(key2, extension: ext)) {
      key2Bytes.addAll(chunk);
    }
    expect(utf8.decode(key2Bytes), contains('second'));
  });

  test('folder hierarchy level 0 stores files in root', () async {
    // Test with 0 folder levels
    final tempDir0 =
        await Directory.systemTemp.createTemp('hashed_kv_test_h0_');
    try {
      final store0 = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir0.path,
        numWriteWorkers: 2,
        folderHierarchyLevels: 0,
      );

      const key = 'test:key:hierarchy:0';
      const ext = 'bin';
      const content = 'Hierarchy 0';

      final writeStream = Stream<List<int>>.fromIterable([
        utf8.encode(content),
      ]);
      await store0.writeFromStream(key, writeStream, extension: ext);

      // Verify file is stored directly in root (no subdirectories)
      final files = await tempDir0.list(recursive: false).toList();
      expect(
        files.whereType<File>(),
        isNotEmpty,
        reason: 'Should have files in root directory',
      );

      // Read back to verify content
      final readData = <int>[];
      await for (final chunk in store0.readStream(key, extension: ext)) {
        readData.addAll(chunk);
      }
      expect(utf8.decode(readData), equals(content));

      await tempDir0.delete(recursive: true);
    } catch (e) {
      await tempDir0.delete(recursive: true);
      rethrow;
    }
  });

  test('folder hierarchy level 1 stores files in one folder', () async {
    // Test with 1 folder level
    final tempDir1 =
        await Directory.systemTemp.createTemp('hashed_kv_test_h1_');
    try {
      final store1 = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir1.path,
        numWriteWorkers: 2,
        folderHierarchyLevels: 1,
      );

      const key = 'test:key:hierarchy:1';
      const ext = 'bin';
      const content = 'Hierarchy 1';

      final writeStream = Stream<List<int>>.fromIterable([
        utf8.encode(content),
      ]);
      await store1.writeFromStream(key, writeStream, extension: ext);

      // Verify file is stored in one folder level
      final subDirs = await tempDir1.list(recursive: false).toList();
      expect(
        subDirs.whereType<Directory>(),
        isNotEmpty,
        reason: 'Should have one folder level',
      );

      // Read back to verify content
      final readData = <int>[];
      await for (final chunk in store1.readStream(key, extension: ext)) {
        readData.addAll(chunk);
      }
      expect(utf8.decode(readData), equals(content));

      await tempDir1.delete(recursive: true);
    } catch (e) {
      await tempDir1.delete(recursive: true);
      rethrow;
    }
  });

  test('folder hierarchy level 2 stores files in two folders', () async {
    // Test with 2 folder levels (opt-in; default is 1)
    final tempDir2 =
        await Directory.systemTemp.createTemp('hashed_kv_test_h2_');
    try {
      final store2 = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir2.path,
        numWriteWorkers: 2,
        folderHierarchyLevels: 2,
      );

      const key = 'test:key:hierarchy:2';
      const ext = 'bin';
      const content = 'Hierarchy 2';

      final writeStream = Stream<List<int>>.fromIterable([
        utf8.encode(content),
      ]);
      await store2.writeFromStream(key, writeStream, extension: ext);

      // Verify file is stored in two folder levels
      final subDirs = await tempDir2.list(recursive: false).toList();
      expect(
        subDirs.whereType<Directory>(),
        isNotEmpty,
        reason: 'Should have first folder level',
      );

      // Check nested folders
      final nestedDirs = await tempDir2.list(recursive: true).toList();
      final dirCount = nestedDirs.whereType<Directory>().length;
      expect(dirCount, greaterThanOrEqualTo(2),
          reason: 'Should have at least 2 folder levels');

      // Read back to verify content
      final readData = <int>[];
      await for (final chunk in store2.readStream(key, extension: ext)) {
        readData.addAll(chunk);
      }
      expect(utf8.decode(readData), equals(content));

      await tempDir2.delete(recursive: true);
    } catch (e) {
      await tempDir2.delete(recursive: true);
      rethrow;
    }
  });

  test('client exposes rootDirPath and pathForKey', () {
    expect(store.rootDirPath, equals(tempDir.path));
    final path = store.pathForKey('some:key', extension: 'bin');
    expect(path, startsWith(tempDir.path));
  });

  test('readStreamAt reads from explicit root path', () async {
    const key = 'read:at';
    const ext = 'txt';
    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('explicit')),
      extension: ext,
    );

    final bytes = <int>[];
    await for (final chunk
        in store.readStreamAt(tempDir.path, key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals('explicit'));
  });

  test('input stream error aborts write and preserves prior content', () async {
    const key = 'stream:error';
    const ext = 'txt';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('preserved')),
      extension: ext,
    );

    final controller = StreamController<List<int>>();
    final writeFuture =
        store.writeFromStream(key, controller.stream, extension: ext);
    controller.add(utf8.encode('partial'));

    final expectation = expectLater(writeFuture, throwsA(isA<StateError>()));
    controller.addError(StateError('stream failed'));
    await controller.close();
    await expectation;

    final bytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals('preserved'));
  });

  test('write to invalid storage root throws KvWriteException', () async {
    final blocker = File('${tempDir.path}/blocker');
    await blocker.writeAsString('not a directory');

    final badStore = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: blocker.path,
      numWriteWorkers: 1,
    );

    await expectLater(
      badStore.writeFromStream(
        'fail:key',
        Stream.value([1, 2, 3]),
      ),
      throwsA(isA<KvWriteException>()),
    );
    await badStore.close();
  });

  test('store accepts new writes after sitting idle', () async {
    final purgeDir = await Directory.systemTemp.createTemp('hashed_kv_purge_');
    try {
      final purgeStore = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: purgeDir.path,
        numWriteWorkers: 1,
      );

      await purgeStore.writeFromStream(
        'warmup',
        Stream.value(utf8.encode('warm')),
        extension: 'txt',
      );

      await Future.delayed(const Duration(milliseconds: 400));

      await purgeStore.writeFromStream(
        'after:purge',
        Stream.value(utf8.encode('ok')),
        extension: 'txt',
      );

      final bytes = <int>[];
      await for (final chunk
          in purgeStore.readStream('after:purge', extension: 'txt')) {
        bytes.addAll(chunk);
      }
      expect(utf8.decode(bytes), equals('ok'));
      await purgeStore.close();
    } finally {
      if (await purgeDir.exists()) {
        await purgeDir.delete(recursive: true);
      }
    }
  });

  test('backpressure handles more chunks than the in-flight window', () async {
    final smallWindowStore = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: tempDir.path,
      numWriteWorkers: 1,
      writeMaxInFlightChunks: 1,
    );

    const key = 'backpressure:many:chunks';
    const ext = 'txt';
    final chunks = List.generate(32, (i) => utf8.encode('$i\n'));

    await smallWindowStore.writeFromStream(
      key,
      Stream<List<int>>.fromIterable(chunks),
      extension: ext,
    );

    final bytes = <int>[];
    await for (final chunk
        in smallWindowStore.readStream(key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals(List.generate(32, (i) => '$i\n').join()));
    await smallWindowStore.close();
  });

  test('truncate commit never exposes missing or partial content', () async {
    const key = 'atomic:stress';
    const ext = 'txt';
    const oldContent = 'old-value';
    const newContent = 'new-value';

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode(oldContent)),
      extension: ext,
    );

    final controller = StreamController<List<int>>();
    final writeFuture = store.writeFromStream(
      key,
      controller.stream,
      extension: ext,
    );

    final midBytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      midBytes.addAll(chunk);
    }
    expect(utf8.decode(midBytes), equals(oldContent));

    controller.add(utf8.encode(newContent));
    await controller.close();
    await writeFuture;

    final finalBytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      finalBytes.addAll(chunk);
    }
    expect(utf8.decode(finalBytes), equals(newContent));
  });

  test('spawn validates public parameters', () async {
    await expectLater(
      () => MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir.path,
        numWriteWorkers: 0,
      ),
      throwsArgumentError,
    );
    await expectLater(
      () => MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir.path,
        folderHierarchyLevels: 3,
      ),
      throwsArgumentError,
    );
    await expectLater(
      () => MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir.path,
        flushThresholdBytes: 0,
      ),
      throwsArgumentError,
    );
    await expectLater(
      () => MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir.path,
        flushInterval: const Duration(milliseconds: -1),
      ),
      throwsArgumentError,
    );
    await expectLater(
      () => MultiIsolateKvStoreClient.spawn(
        rootDirPath: tempDir.path,
        writeMaxInFlightChunks: -1,
      ),
      throwsArgumentError,
    );
    await expectLater(
      () => MultiIsolateKvStoreClient.spawn(
        rootDirPath: '',
      ),
      throwsArgumentError,
    );
  });

  test('credit registration handles default window with many chunks', () async {
    final creditStore = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: tempDir.path,
      numWriteWorkers: 1,
      writeMaxInFlightChunks: 8,
    );

    const key = 'credit:race';
    const ext = 'bin';
    final chunks = List.generate(32, (i) => utf8.encode('c$i'));

    await creditStore.writeFromStream(
      key,
      Stream<List<int>>.fromIterable(chunks),
      extension: ext,
    );

    final bytes = <int>[];
    await for (final chunk in creditStore.readStream(key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals(chunks.map(utf8.decode).join()));
    await creditStore.close();
  });

  test('delete completes after the store sits idle', () async {
    final purgeDir = await Directory.systemTemp.createTemp('delete_purge_');
    try {
      final purgeStore = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: purgeDir.path,
        numWriteWorkers: 1,
      );

      await purgeStore.writeFromStream(
        'del:key',
        Stream.value(utf8.encode('x')),
        extension: 'txt',
      );
      await Future.delayed(const Duration(milliseconds: 400));

      await purgeStore.delete('del:key', extension: 'txt');

      expect(
        () async =>
            await purgeStore.readStream('del:key', extension: 'txt').drain(),
        throwsA(isA<KvNotFoundException>()),
      );
      await purgeStore.close();
    } finally {
      if (await purgeDir.exists()) {
        await purgeDir.delete(recursive: true);
      }
    }
  });

  test('writeAbort allows queued write to proceed', () async {
    const key = 'abort:queue';
    const ext = 'txt';

    final controllerA = StreamController<List<int>>();
    final writeA =
        store.writeFromStream(key, controllerA.stream, extension: ext);
    controllerA.add(utf8.encode('partial'));

    final writeB = store.writeFromStream(
      key,
      Stream.value(utf8.encode('queued-ok')),
      extension: ext,
    );

    final abortExpect = expectLater(writeA, throwsA(isA<StateError>()));
    controllerA.addError(StateError('abort'));
    await controllerA.close();
    await abortExpect;

    await writeB;

    final bytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals('queued-ok'));
  });

  test('close prevents further write and delete operations', () async {
    await store.close();

    await expectLater(
      store.writeFromStream('k', Stream.value([1])),
      throwsA(isA<StateError>()),
    );
    await expectLater(
      store.delete('k'),
      throwsA(isA<StateError>()),
    );
    expect(store.isClosed, isTrue);
  });

  test('fsyncOnClose accepts writes', () async {
    final fsyncStore = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: tempDir.path,
      numWriteWorkers: 1,
      fsyncOnClose: true,
    );

    await fsyncStore.writeFromStream(
      'fsync:key',
      Stream.value(utf8.encode('synced')),
      extension: 'txt',
    );

    final bytes = <int>[];
    await for (final chunk
        in fsyncStore.readStream('fsync:key', extension: 'txt')) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals('synced'));
    await fsyncStore.close();
  });

  test('live subscription survives the store sitting idle', () async {
    final purgeDir = await Directory.systemTemp.createTemp('live_purge_');
    try {
      final purgeStore = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: purgeDir.path,
        numWriteWorkers: 1,
      );

      final received = <List<int>>[];
      final sub = purgeStore
          .subscribeLive('live:respawn', extension: 'txt')
          .listen(received.add);

      await Future.delayed(const Duration(milliseconds: 50));

      await purgeStore.writeFromStream(
        'warmup',
        Stream.value(utf8.encode('warm')),
        extension: 'txt',
      );
      await Future.delayed(const Duration(milliseconds: 400));

      await purgeStore.writeFromStream(
        'live:respawn',
        Stream.value(utf8.encode('after-respawn')),
        extension: 'txt',
      );
      await Future.delayed(const Duration(milliseconds: 100));

      expect(received, isNotEmpty);
      final content = utf8.decode(received.expand((c) => c).toList());
      expect(content, contains('after-respawn'));

      await sub.cancel();
      await purgeStore.close();
    } finally {
      if (await purgeDir.exists()) {
        await purgeDir.delete(recursive: true);
      }
    }
  });

  test('stale truncate temp files are removed on new truncate write', () async {
    const key = 'temp:cleanup';
    const ext = 'txt';
    final path = store.pathForKey(key, extension: ext);

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('old')),
      extension: ext,
    );

    final orphan = File('$path.999.tmp');
    await orphan.writeAsString('orphan');
    await orphan.setLastModified(
      DateTime.now().subtract(const Duration(hours: 2)),
    );
    // Too young to be abandoned: it may be another client's write in progress.
    final recent = File('$path.998.tmp');
    await recent.writeAsString('in progress');

    await store.writeFromStream(
      key,
      Stream.value(utf8.encode('new')),
      extension: ext,
    );

    expect(await orphan.exists(), isFalse);
    expect(await recent.exists(), isTrue);
    final bytes = <int>[];
    await for (final chunk in store.readStream(key, extension: ext)) {
      bytes.addAll(chunk);
    }
    expect(utf8.decode(bytes), equals('new'));
  });

  test('exists and listStoredPaths report stored values', () async {
    await store.writeFromStream('alpha', Stream.value([1]), extension: 'bin');
    await store.writeFromStream('beta', Stream.value([2]), extension: 'txt');

    expect(await store.exists('alpha', extension: 'bin'), isTrue);
    expect(await store.exists('beta', extension: 'txt'), isTrue);
    expect(await store.exists('gamma', extension: 'bin'), isFalse);

    final paths = await store.listStoredPaths();
    expect(paths.length, equals(2));
    expect(paths.every((path) => !path.contains('.tmp')), isTrue);
    expect(
      paths.every(
        (path) => RegExp(
          r'(^|[/\\])[0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4}\.[0-9a-z]+$',
        ).hasMatch(path),
      ),
      isTrue,
    );
  });

  group('read optimizations', () {
    test('readBytes returns full value', () async {
      const key = 'bytes:test';
      const content = 'read-bytes-payload';
      await store.writeFromStream(
        key,
        Stream.value(utf8.encode(content)),
        extension: 'txt',
      );

      final bytes = await store.readBytes(key, extension: 'txt');
      expect(utf8.decode(bytes), equals(content));
    });

    test(
        'readBytes with checkExists true on missing key throws KvNotFoundException',
        () async {
      await expectLater(
        store.readBytes('missing:bytes'),
        throwsA(isA<KvNotFoundException>()),
      );
    });

    test('readBytes with checkExists false on missing key throws on read',
        () async {
      await expectLater(
        store.readBytes('missing:bytes', checkExists: false),
        throwsA(isA<FileSystemException>()),
      );
    });

    test('readStream with checkExists false skips exists probe', () async {
      const key = 'nocheck:stream';
      await store.writeFromStream(
        key,
        Stream.value([9, 8, 7]),
        extension: 'bin',
      );

      final bytes = <int>[];
      await for (final chunk in store.readStream(key, checkExists: false)) {
        bytes.addAll(chunk);
      }
      expect(bytes, equals([9, 8, 7]));
    });

    test('readBytesAll reads many keys concurrently', () async {
      await store.writeFromStream('batch:a', Stream.value([1]));
      await store.writeFromStream('batch:b', Stream.value([2, 3]));

      final all = await store.readBytesAll(['batch:a', 'batch:b']);
      expect(all['batch:a'], equals([1]));
      expect(all['batch:b'], equals([2, 3]));
    });

    test('path cache returns consistent paths', () async {
      final first = store.pathForKey('cache:key', extension: 'bin');
      final second = store.pathForKey('cache:key', extension: 'bin');
      expect(second, equals(first));
    });
  });

  group('read-only client', () {
    late Directory readOnlyDir;
    late MultiIsolateKvStoreClient readOnly;

    setUp(() async {
      readOnlyDir = await Directory.systemTemp.createTemp('kv_readonly_');
      readOnly = await MultiIsolateKvStoreClient.openReadOnly(
        rootDirPath: readOnlyDir.path,
      );
    });

    tearDown(() async {
      await readOnly.close();
      if (await readOnlyDir.exists()) {
        await readOnlyDir.delete(recursive: true);
      }
    });

    test('isReadOnly and write operations throw', () async {
      expect(readOnly.isReadOnly, isTrue);
      expect(
        () => readOnly.writeFromStream('k', Stream.value([1])),
        throwsA(isA<StateError>()),
      );
      expect(
        () => readOnly.delete('k'),
        throwsA(isA<StateError>()),
      );
      expect(
        () => readOnly.subscribeLive('k'),
        throwsA(isA<StateError>()),
      );
    });

    test('writeFromStreamDirect and read work without isolates', () async {
      const key = 'ro:direct';
      await readOnly.writeFromStreamDirect(
        key,
        Stream.value(utf8.encode('direct')),
        extension: 'txt',
      );
      expect(await readOnly.exists(key, extension: 'txt'), isTrue);
      final bytes = await readOnly.readBytes(key, extension: 'txt');
      expect(utf8.decode(bytes), equals('direct'));
    });

    test('deleteLocal removes file', () async {
      const key = 'ro:delete';
      await readOnly.writeFromStreamDirect(key, Stream.value([5]));
      expect(await readOnly.exists(key), isTrue);
      await readOnly.deleteLocal(key);
      expect(await readOnly.exists(key), isFalse);
    });
  });

  group('abort/cancellation', () {
    test('abort before write starts throws and writes nothing', () async {
      final controller = KvAbortController();
      controller.abort();
      await expectLater(
        store.writeFromStream(
          'abort:before',
          Stream.value([1]),
          signal: controller.signal,
        ),
        throwsA(isA<KvAbortException>()),
      );
      expect(await store.exists('abort:before'), isFalse);
    });

    test('abort during write preserves prior truncate content', () async {
      const key = 'abort:during';
      const ext = 'txt';
      await store.writeFromStream(
        key,
        Stream.value(utf8.encode('original')),
        extension: ext,
      );

      final controller = KvAbortController();
      final hold = StreamController<List<int>>();
      final writeFuture = store.writeFromStream(
        key,
        hold.stream,
        extension: ext,
        signal: controller.signal,
      );
      hold.add(utf8.encode('partial'));
      await Future.delayed(const Duration(milliseconds: 50));
      controller.abort();
      await expectLater(writeFuture, throwsA(isA<KvAbortException>()));

      final bytes = await store.readBytes(key, extension: ext);
      expect(utf8.decode(bytes), equals('original'));
    });

    test('aborted write releases same-key queue', () async {
      const key = 'abort:queue';
      final hold = StreamController<List<int>>();
      final controller = KvAbortController();

      final w1 = store.writeFromStream(
        key,
        hold.stream,
        signal: controller.signal,
      );
      hold.add([1]);
      await Future.delayed(const Duration(milliseconds: 50));

      final w2 = store.writeFromStream(key, Stream.value([2]));

      controller.abort();
      await expectLater(w1, throwsA(isA<KvAbortException>()));
      await w2;

      expect(await store.readBytes(key), equals([2]));
    });

    test('abort during queued openWrite throws KvAbortException', () async {
      const key = 'abort:queued';
      final hold = StreamController<List<int>>();
      // Still open when tearDown closes the store, which fails it.
      unawaited(store.writeFromStream(key, hold.stream).catchError((_) {}));
      hold.add([1]);
      await Future.delayed(const Duration(milliseconds: 50));

      final controller = KvAbortController();
      final queued = store.writeFromStream(
        key,
        Stream.value([9]),
        signal: controller.signal,
      );
      await Future.delayed(const Duration(milliseconds: 50));
      controller.abort();
      await expectLater(queued, throwsA(isA<KvAbortException>()));
    });

    test('a read with a signal reports a missing key as not found', () async {
      final controller = KvAbortController();
      await expectLater(
        store.readBytes('abort:missing', signal: controller.signal),
        throwsA(isA<KvNotFoundException>()),
      );
    });

    test('abort stops a read part way', () async {
      const key = 'abort:read';
      final payload = Uint8List.fromList(List.filled(64 * 1024, 7));
      await store.writeFromStream(key, Stream.value(payload));

      final controller = KvAbortController();
      final readFuture = () async {
        final bytes = <int>[];
        await for (final chunk
            in store.readStream(key, signal: controller.signal)) {
          bytes.addAll(chunk);
          if (bytes.length > 1024) {
            controller.abort();
          }
        }
        return bytes;
      }();

      await expectLater(readFuture, throwsA(isA<KvAbortException>()));
    });

    test('abort is idempotent', () {
      final controller = KvAbortController();
      controller.abort('first');
      controller.abort('second');
      expect(controller.signal.aborted, isTrue);
      expect(controller.signal.reason, equals('first'));
    });

    test('write without signal still succeeds', () async {
      const key = 'abort:no-signal';
      await store.writeFromStream(key, Stream.value([4, 5, 6]));
      expect(await store.readBytes(key), equals([4, 5, 6]));
    });
  });

  test('open failure is reported and the write worker survives', () async {
    final dir = await Directory.systemTemp.createTemp('kv_open_fail_');
    final failStore = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: dir.path,
      numWriteWorkers: 1,
    );
    try {
      // A plain file where the value's folder belongs: neither the temp file
      // nor the folder can be created, on any platform.
      await File(p.dirname(failStore.pathForKey('open:fail:survive')))
          .writeAsString('in the way');
      await expectLater(
        failStore.writeFromStream(
          'open:fail:survive',
          Stream.value(utf8.encode('nope')),
        ),
        throwsA(isA<KvWriteException>()),
      );

      // One worker, so everything below is served by the isolate that just saw
      // the failure. It used to die with an uncaught async error, after which
      // every request was silently dropped and its future never completed.
      await failStore
          .writeFromStream('open:fail:after', Stream.value(utf8.encode('ok')))
          .timeout(const Duration(seconds: 10));
      expect(
        utf8.decode(await failStore.readBytes('open:fail:after')),
        equals('ok'),
      );
      await failStore
          .delete('open:fail:after')
          .timeout(const Duration(seconds: 10));
      await failStore.close().timeout(const Duration(seconds: 10));
    } finally {
      if (!failStore.isClosed) {
        await failStore.close().timeout(const Duration(seconds: 10));
      }
      if (await dir.exists()) {
        try {
          await dir.delete(recursive: true);
        } catch (_) {}
      }
    }
  });

  test('queued write drains after open failure in worker queue', () async {
    final dir = await Directory.systemTemp.createTemp('kv_open_fail_queue_');
    final init = ReceivePort();
    await Isolate.spawn(kvWriteWorkerIsolateEntry, [
      dir.path,
      init.sendPort,
      1,
      0,
      false,
      65536,
      100,
    ]);
    final worker = await init.first as SendPort;
    final goodPath = p.join(dir.path, 'good.txt');

    Future<Map<dynamic, dynamic>> openWrite(String filePath) {
      final reply = ReceivePort();
      worker.send(<String, dynamic>{
        'type': 'openWrite',
        'key': 'open:fail:drain',
        'ext': 'txt',
        'truncate': true,
        'replyPort': reply.sendPort,
        'writeRequestId': 0,
        'filePath': filePath,
      });
      return reply.first.then((value) {
        reply.close();
        return value as Map<dynamic, dynamic>;
      });
    }

    Future<Map<dynamic, dynamic>> writeEnd(int writeId) {
      final reply = ReceivePort();
      worker.send(<String, dynamic>{
        'type': 'writeEnd',
        'writeId': writeId,
        'replyPort': reply.sendPort,
      });
      return reply.first.then((value) {
        reply.close();
        return value as Map<dynamic, dynamic>;
      });
    }

    try {
      // w1 holds the channel open, so w2 and w3 queue behind it in the worker.
      final w1 = await openWrite(goodPath);
      // A plain file where w2's folder belongs, so its open can't succeed.
      await File(p.join(dir.path, 'blocked')).writeAsString('in the way');
      final w2 = openWrite(p.join(dir.path, 'blocked', 'value.txt'));
      final w3 = openWrite(goodPath);

      expect((await writeEnd(w1['writeId'] as int))['ok'], isTrue);
      expect(
        (await w2.timeout(const Duration(seconds: 10)))['error'],
        isNotNull,
      );

      // The failed open must release the channel so the rest of the queue runs.
      final opened = await w3.timeout(const Duration(seconds: 10));
      expect((await writeEnd(opened['writeId'] as int))['ok'], isTrue);
      expect(await File(goodPath).exists(), isTrue);
    } finally {
      worker.send(<String, dynamic>{'type': 'shutdown'});
      try {
        await dir.delete(recursive: true);
      } catch (_) {}
    }
  });

  group('a call in flight always finishes', () {
    late Directory dir;
    late MultiIsolateKvStoreClient s;
    const limit = Duration(seconds: 15);

    setUp(() async {
      dir = await Directory.systemTemp.createTemp('kv_finish_');
      s = await MultiIsolateKvStoreClient.spawn(rootDirPath: dir.path);
    });

    tearDown(() async {
      await s.close().timeout(limit);
      try {
        await dir.delete(recursive: true);
      } catch (_) {}
    });

    Future<List<File>> tempFiles() => dir
        .list(recursive: true)
        .where((e) => e is File && e.path.endsWith('.tmp'))
        .cast<File>()
        .toList();

    Future<void> untilTempExists() async {
      final deadline = DateTime.now().add(limit);
      while ((await tempFiles()).isEmpty) {
        if (DateTime.now().isAfter(deadline)) {
          throw StateError('the write never opened its temp file');
        }
        await Future<void>.delayed(const Duration(milliseconds: 5));
      }
    }

    test('close during a write throws to the writer and drops the temp',
        () async {
      final input = StreamController<List<int>>();
      final write = s.writeFromStream('k', input.stream);
      final outcome = expectLater(
        write,
        throwsA(isA<KvStoreClosedException>()),
      );
      input.add([1]);
      await untilTempExists();

      await s.close().timeout(limit);
      await outcome.timeout(limit);
      expect(await tempFiles(), isEmpty);
      expect(await File(s.pathForKey('k')).exists(), isFalse);
    });

    test('close during a write out of credits throws to the writer', () async {
      final tight = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: dir.path,
        writeMaxInFlightChunks: 1,
      );
      final input = StreamController<List<int>>();
      final outcome = expectLater(
        tight.writeFromStream('k', input.stream),
        throwsA(isA<KvStoreClosedException>()),
      );
      for (var i = 0; i < 50; i++) {
        input.add(Uint8List(100000));
      }
      await untilTempExists();
      await tight.close().timeout(limit);
      await outcome.timeout(limit);
    });

    test('close lets a write finish once its data has been sent', () async {
      final write = s.writeFromStream('k', Stream.value([1, 2, 3]));
      await Future<void>.delayed(const Duration(milliseconds: 1));
      await s.close().timeout(limit);
      try {
        await write.timeout(limit);
        expect(await File(s.pathForKey('k')).readAsBytes(), equals([1, 2, 3]));
      } on KvStoreClosedException {
        // Close got in before the writer had sent its last chunk.
        expect(await tempFiles(), isEmpty);
      }
    });

    test('close rejects a queued write and a queued delete', () async {
      final input = StreamController<List<int>>();
      final active = expectLater(
        s.writeFromStream('k', input.stream),
        throwsA(isA<KvStoreClosedException>()),
      );
      final queued = expectLater(
        s.writeFromStream('k', Stream.value([2])),
        throwsA(isA<KvStoreClosedException>()),
      );
      final delete = expectLater(
        s.delete('k'),
        throwsA(isA<KvStoreClosedException>()),
      );
      input.add([1]);
      await untilTempExists();
      await s.close().timeout(limit);
      await Future.wait([active, queued, delete]).timeout(limit);
    });

    test('close ends a live subscription', () async {
      final pending = s.subscribeLive('live');
      final subscription = expectLater(
        pending,
        emitsError(isA<KvStoreClosedException>()),
      );
      await Future<void>.delayed(const Duration(milliseconds: 50));
      await s.close().timeout(limit);
      await subscription.timeout(limit);
    });

    test(
      'a disk error mid-write reaches the writer with its real cause',
      () async {
        final input = StreamController<List<int>>();
        final failure = expectLater(
          s.writeFromStream('k', input.stream),
          throwsA(
            isA<KvWriteException>().having(
              (e) => e.message,
              'message',
              isNot(contains('unknown writeId')),
            ),
          ),
        );
        input.add(Uint8List(70000));
        await untilTempExists();
        final temp = (await tempFiles()).single;
        final lock = await temp.open(mode: FileMode.append);
        await lock.lock(FileLock.exclusive, 0, 1 << 40);
        try {
          for (var i = 0; i < 40; i++) {
            input.add(Uint8List(70000));
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
          await failure.timeout(limit);
        } finally {
          await lock.close();
        }
        unawaited(input.close());
        await s.writeFromStream('k', Stream.value([9])).timeout(limit);
        expect(await s.readBytes('k'), equals([9]));
      },
      skip: Platform.isWindows ? false : 'Only Windows file locks stop writes',
    );

    test(
      'a disk error in a short write reports its real cause at the end',
      () async {
        final input = StreamController<List<int>>();
        final failure = expectLater(
          s.writeFromStream('k', input.stream),
          throwsA(
            isA<KvWriteException>().having(
              (e) => e.message,
              'message',
              isNot(contains('unknown writeId')),
            ),
          ),
        );
        input.add(Uint8List(70000));
        await untilTempExists();
        final temp = (await tempFiles()).single;
        final lock = await temp.open(mode: FileMode.append);
        await lock.lock(FileLock.exclusive, 0, 1 << 40);
        try {
          input.add(Uint8List(70000));
          await Future<void>.delayed(const Duration(milliseconds: 100));
          unawaited(input.close());
          await failure.timeout(limit);
        } finally {
          await lock.close();
        }
      },
      skip: Platform.isWindows ? false : 'Only Windows file locks stop writes',
    );

    test('aborting right after opening leaves the key writable', () async {
      for (var i = 0; i < 10; i++) {
        final controller = KvAbortController();
        final write = s.writeFromStream(
          'k$i',
          Stream.value([1]),
          signal: controller.signal,
        );
        controller.abort('changed my mind');
        await expectLater(write, throwsA(isA<KvAbortException>()));
        await s.writeFromStream('k$i', Stream.value([2])).timeout(limit);
        expect(await s.readBytes('k$i'), equals([2]));
      }
    });

    test('a write with an unsafe extension is refused before it starts',
        () async {
      final input = StreamController<List<int>>();
      await expectLater(
        s.writeFromStream('k', input.stream, extension: '../../evil'),
        throwsArgumentError,
      );
      // The caller's stream was released, so its own close can finish.
      await input.close().timeout(limit);
      expect(() => s.pathForKey('k', extension: 'a/b'), throwsArgumentError);
      await expectLater(s.delete('k', extension: 'a/b'), throwsArgumentError);
      await expectLater(
        s.readBytes('k', extension: 'a/b'),
        throwsArgumentError,
      );
      expect(await tempFiles(), isEmpty);
    });

    test('a value\'s folder removed from outside is recreated', () async {
      await s.writeFromStream('k', Stream.value([1]));
      await Directory(p.dirname(s.pathForKey('k'))).delete(recursive: true);
      await s.writeFromStream('k', Stream.value([2])).timeout(limit);
      expect(await s.readBytes('k'), equals([2]));

      final io = KvDirectIo(rootDirPath: dir.path);
      await Directory(p.dirname(io.pathForKey('d'))).create(recursive: true);
      await Directory(p.dirname(io.pathForKey('d'))).delete(recursive: true);
      await io.writeFromStream('d', Stream.value([3]));
      expect(await File(io.pathForKey('d')).readAsBytes(), equals([3]));
    });

    test('a delete sent right after a write runs after it', () async {
      final write = s.writeFromStream('k', Stream.value([1]));
      final delete = s.delete('k');
      await Future.wait([write, delete]).timeout(limit);
      expect(await s.exists('k'), isFalse);
    });

    test('a dead router fails calls in flight and closes the client', () async {
      final input = StreamController<List<int>>();
      final outcome = expectLater(
        s.writeFromStream('k', input.stream),
        throwsA(isA<KvStoreClosedException>()),
      );
      input.add([1]);
      await untilTempExists();

      s.debugRouterPort!.send('not a command');

      await outcome.timeout(limit);
      expect(s.isClosed, isTrue);
      await s.close().timeout(limit);

      final next = await MultiIsolateKvStoreClient.spawn(rootDirPath: dir.path);
      await next.writeFromStream('after', Stream.value([1])).timeout(limit);
      await next.close();
    });

    test('a dead worker fails calls in flight through the router', () async {
      final events = ReceivePort();
      final init = ReceivePort();
      await Isolate.spawn(kvRouterIsolateEntry, [
        dir.path,
        init.sendPort,
        1,
        1,
        false,
        65536,
        100,
        events.sendPort,
      ]);
      final router = await init.first as SendPort;
      final reply = ReceivePort();
      router.send(<String, dynamic>{
        'type': 'openWrite',
        'key': 'k',
        'ext': 'bin',
        'truncate': true,
        'replyPort': reply.sendPort,
        'writeRequestId': 1,
      });
      final ack = await reply.first as Map;
      (ack['workerPort'] as SendPort).send('not a command');

      final event = await events.first.timeout(limit) as Map;
      expect(event['error'], isNotNull);
    });

    test('two live subscribers both receive a write', () async {
      final a = s.subscribeLive('k').toList();
      final b = s.subscribeLive('k').toList();
      await Future<void>.delayed(const Duration(milliseconds: 100));
      await s.writeFromStream('k', Stream.value([5])).timeout(limit);
      expect(await a.timeout(limit), equals([[5]]));
      expect(await b.timeout(limit), equals([[5]]));
    });
  });

  group('durable writes', () {
    late Directory dir;

    setUp(() async {
      dir = await Directory.systemTemp.createTemp('kv_durable_');
    });

    tearDown(() async {
      await dir.delete(recursive: true);
    });

    test(
      'POSIX platforms sync through libc, not the fallback',
      () async {
        expect(await kvCanSyncThroughLibc(dir.path), isTrue);
      },
      skip: Platform.isWindows ? 'Windows uses a Dart file handle' : false,
    );

    test('syncing a file through a write handle succeeds', () async {
      final file = File(p.join(dir.path, 'value.bin'));
      await file.writeAsBytes([1, 2, 3]);
      await kvSyncFile(file);
      expect(await file.readAsBytes(), equals([1, 2, 3]));
    });

    test('syncing a missing file reports the failure', () async {
      await expectLater(
        kvSyncFile(File(p.join(dir.path, 'nested', 'missing.bin'))),
        throwsA(isA<FileSystemException>()),
      );
    });

    test('syncing a directory succeeds, non-ASCII path included', () async {
      final nested = await Directory(p.join(dir.path, 'méli-郵便')).create();
      await kvSyncDirectory(nested);
      final file = File(p.join(nested.path, 'value.bin'));
      await file.writeAsBytes([1]);
      await kvSyncFile(file);
    });

    test('worker writes publish the value, truncating and appending', () async {
      final s = await MultiIsolateKvStoreClient.spawn(rootDirPath: dir.path);
      await s.writeFromStream('k', Stream.value([1, 2]), durable: true);
      await s.writeFromStream(
        'k',
        Stream.value([3]),
        durable: true,
        truncateExisting: false,
      );
      expect(await s.readBytes('k'), equals([1, 2, 3]));
      await s.close();
    });

    test('direct writes publish the value, truncating and appending', () async {
      final io = KvDirectIo(rootDirPath: dir.path);
      await io.writeFromStream('k', Stream.value([1, 2]), durable: true);
      await io.writeFromStream(
        'k',
        Stream.value([3]),
        durable: true,
        truncateExisting: false,
      );
      expect(await File(io.pathForKey('k')).readAsBytes(), equals([1, 2, 3]));
    });

    test('fsyncOnClose publishes the value', () async {
      final s = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: dir.path,
        fsyncOnClose: true,
      );
      await s.writeFromStream('k', Stream.value([7]));
      expect(await s.readBytes('k'), equals([7]));
      await s.close();
    });
  });

  group('commit safety', () {
    late Directory dir;

    setUp(() async {
      dir = await Directory.systemTemp.createTemp('kv_commit_');
    });

    tearDown(() async {
      try {
        await dir.delete(recursive: true);
      } catch (_) {}
    });

    Stream<List<int>> slowValue(int fill) async* {
      for (var i = 0; i < 20; i++) {
        yield Uint8List(4096)..fillRange(0, 4096, fill);
        await Future<void>.delayed(const Duration(milliseconds: 2));
      }
    }

    void expectOneWritersValue(Uint8List bytes) {
      expect(bytes.length, equals(80 * 1024));
      expect(bytes.every((b) => b == bytes.first), isTrue);
    }

    test('two clients writing one key each publish a whole value', () async {
      final a = await MultiIsolateKvStoreClient.spawn(rootDirPath: dir.path);
      final b = await MultiIsolateKvStoreClient.spawn(rootDirPath: dir.path);
      for (var round = 0; round < 20; round++) {
        await Future.wait([
          a.writeFromStream('same', slowValue(1)),
          b.writeFromStream('same', slowValue(2)),
        ]);
        expectOneWritersValue(await a.readBytes('same'));
      }
      await a.close();
      await b.close();
    });

    test('two direct writers on one key each publish a whole value', () async {
      for (var round = 0; round < 20; round++) {
        final a = KvDirectIo(rootDirPath: dir.path);
        final b = KvDirectIo(rootDirPath: dir.path);
        await Future.wait([
          a.writeFromStream('same', slowValue(1)),
          b.writeFromStream('same', slowValue(2)),
        ]);
        expectOneWritersValue(await File(a.pathForKey('same')).readAsBytes());
      }
      final leftovers = await dir
          .list(recursive: true)
          .where((e) => e.path.endsWith('.tmp'))
          .toList();
      expect(leftovers, isEmpty);
    });

    test('a failed publish keeps the old value and fails fast', () async {
      final target = File(p.join(dir.path, 'value.bin'));
      await target.writeAsString('old');
      final missing = File(p.join(dir.path, 'value.bin.gone.tmp'));

      final sw = Stopwatch()..start();
      await expectLater(
        kvPublishTempFile(missing, target),
        throwsA(isA<FileSystemException>()),
      );
      expect(sw.elapsed, lessThan(const Duration(milliseconds: 500)));
      expect(await target.readAsString(), equals('old'));
    });

    test(
      'a reader blocking the rename keeps the old value',
      () async {
        final s = await MultiIsolateKvStoreClient.spawn(
          rootDirPath: dir.path,
          numWriteWorkers: 1,
        );
        await s.writeFromStream('held', Stream.value([1]));
        final path = s.pathForKey('held');
        final reader = await File(path).open();
        try {
          await expectLater(
            s.writeFromStream('held', Stream.value([2])),
            throwsA(isA<KvWriteException>()),
          );
        } finally {
          await reader.close();
        }
        expect(await File(path).readAsBytes(), equals([1]));
        await s.writeFromStream('held', Stream.value([3]));
        expect(await File(path).readAsBytes(), equals([3]));
        await s.close();
      },
      skip: Platform.isWindows ? false : 'POSIX renames over an open file',
    );

    test(
      'a rename waiting on a reader does not hold up other keys',
      () async {
        final s = await MultiIsolateKvStoreClient.spawn(
          rootDirPath: dir.path,
          numWriteWorkers: 1,
        );
        await s.writeFromStream('held', Stream.value([1]));
        final reader = await File(s.pathForKey('held')).open();
        final blocked = expectLater(
          s.writeFromStream('held', Stream.value([2])),
          throwsA(isA<KvWriteException>()),
        );
        await Future<void>.delayed(const Duration(milliseconds: 50));

        final sw = Stopwatch()..start();
        await s.writeFromStream('other', Stream.value([3]));
        expect(sw.elapsed, lessThan(const Duration(milliseconds: 500)));

        await blocked;
        await reader.close();
        await s.writeFromStream('held', Stream.value([4]));
        expect(await s.readBytes('held'), equals([4]));
        await s.close();
      },
      skip: Platform.isWindows ? false : 'POSIX renames over an open file',
    );

    test('opening a store removes old temp files anywhere under the root',
        () async {
      final old = File(p.join(dir.path, 'ab', 'cdef.bin.1.x.tmp'));
      final young = File(p.join(dir.path, 'ab', 'cdef.bin.2.y.tmp'));
      await old.parent.create(recursive: true);
      await old.writeAsString('crashed');
      await old.setLastModified(DateTime.now().subtract(kvStaleTempAge * 2));
      await young.writeAsString('another client, still writing');

      final s = await MultiIsolateKvStoreClient.spawn(rootDirPath: dir.path);
      final deadline = DateTime.now().add(const Duration(seconds: 10));
      while (await old.exists() && DateTime.now().isBefore(deadline)) {
        await Future<void>.delayed(const Duration(milliseconds: 20));
      }
      expect(await old.exists(), isFalse);
      expect(await young.exists(), isTrue);
      expect(await s.listStoredPaths(), isEmpty);
      await s.close();

      // Swept less than a day ago, so the next open leaves this one alone.
      await old.writeAsString('crashed again');
      await old.setLastModified(DateTime.now().subtract(kvStaleTempAge * 2));
      final again = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: dir.path,
      );
      await Future<void>.delayed(const Duration(milliseconds: 500));
      expect(await old.exists(), isTrue);
      await again.close();
    });

    test('a store\'s root can be deleted as soon as close returns', () async {
      for (var round = 0; round < 5; round++) {
        final root = Directory(p.join(dir.path, 'root$round'));
        for (var i = 0; i < 3000; i++) {
          final f = File(p.join(root.path, '${i % 64}', 'v$i.bin'));
          if (i < 64) await f.parent.create(recursive: true);
          await f.writeAsBytes(const [1]);
        }
        final s = await MultiIsolateKvStoreClient.spawn(rootDirPath: root.path);
        await s.close();
        await root.delete(recursive: true);
      }
    });

    test('close waits for a commit running beside the loop', () async {
      final s = await MultiIsolateKvStoreClient.spawn(
        rootDirPath: dir.path,
        numWriteWorkers: 1,
      );
      final writes = [
        for (var i = 0; i < 20; i++)
          s.writeFromStream('k$i', Stream.value([i])),
      ];
      await Future<void>.delayed(const Duration(milliseconds: 5));
      await s.close();
      for (var i = 0; i < 20; i++) {
        try {
          await writes[i];
          expect(await File(s.pathForKey('k$i')).readAsBytes(), equals([i]));
        } on KvStoreClosedException {
          // Close got in before this one sent its last chunk.
        }
      }
      final leftovers = await dir
          .list(recursive: true)
          .where((e) => e.path.endsWith('.tmp'))
          .toList();
      expect(leftovers, isEmpty);
    });
  });

  group('layout version migration', () {
    test('fresh root writes metadata and preserves data across respawn',
        () async {
      final dir = await Directory.systemTemp.createTemp('kv_layout_fresh_');
      try {
        final first = await MultiIsolateKvStoreClient.spawn(
          rootDirPath: dir.path,
          numWriteWorkers: 1,
        );
        await first.writeFromStream(
          'persist',
          Stream.value(utf8.encode('ok')),
          extension: 'txt',
        );
        await first.close();

        final meta = File(kvStoreMetaFilePath(dir.path));
        expect(await meta.exists(), isTrue);
        expect(
          jsonDecode(await meta.readAsString()),
          equals(<String, dynamic>{'layoutVersion': kKvStoreLayoutVersion}),
        );

        final second = await MultiIsolateKvStoreClient.spawn(
          rootDirPath: dir.path,
          numWriteWorkers: 1,
        );
        final bytes = <int>[];
        await for (final chunk
            in second.readStream('persist', extension: 'txt')) {
          bytes.addAll(chunk);
        }
        expect(utf8.decode(bytes), equals('ok'));
        await second.close();
      } finally {
        await dir.delete(recursive: true);
      }
    });

    test('recorded version mismatch wipes only when asked to', () async {
      final dir = await Directory.systemTemp.createTemp('kv_layout_stale_');
      try {
        await dir.create(recursive: true);
        final staleKeyPath = p.join(dir.path, 'stale-marker.txt');
        await File(staleKeyPath).writeAsString('old');

        await File(kvStoreMetaFilePath(dir.path)).writeAsString(
          jsonEncode(<String, dynamic>{'layoutVersion': 0}),
        );

        final client = await MultiIsolateKvStoreClient.spawn(
          rootDirPath: dir.path,
          numWriteWorkers: 1,
          wipeOnLayoutMismatch: true,
        );
        expect(await File(staleKeyPath).exists(), isFalse);
        await client.writeFromStream(
          'new',
          Stream.value(utf8.encode('fresh')),
          extension: 'txt',
        );
        await client.close();

        final meta = jsonDecode(
          await File(kvStoreMetaFilePath(dir.path)).readAsString(),
        ) as Map<String, dynamic>;
        expect(meta['layoutVersion'], equals(kKvStoreLayoutVersion));
      } finally {
        await dir.delete(recursive: true);
      }
    });

    group('values survive metadata that says nothing about them', () {
      Future<void> expectValuesKept(
        Future<void> Function(File meta) damage, {
        bool wipeOnLayoutMismatch = false,
      }) async {
        final dir = await Directory.systemTemp.createTemp('kv_layout_keep_');
        try {
          final first = await MultiIsolateKvStoreClient.spawn(
            rootDirPath: dir.path,
            numWriteWorkers: 1,
          );
          await first.writeFromStream('kept', Stream.value(utf8.encode('v')));
          await first.close();

          final meta = File(kvStoreMetaFilePath(dir.path));
          await damage(meta);

          final second = await MultiIsolateKvStoreClient.spawn(
            rootDirPath: dir.path,
            numWriteWorkers: 1,
            wipeOnLayoutMismatch: wipeOnLayoutMismatch,
          );
          expect(utf8.decode(await second.readBytes('kept')), equals('v'));
          await second.close();
          expect(
            jsonDecode(await meta.readAsString()),
            equals(<String, dynamic>{'layoutVersion': kKvStoreLayoutVersion}),
          );
        } finally {
          await dir.delete(recursive: true);
        }
      }

      test('deleted', () => expectValuesKept((meta) => meta.delete()));
      test('empty', () => expectValuesKept((meta) => meta.writeAsString('')));
      test(
        'not JSON',
        () => expectValuesKept((meta) => meta.writeAsString('{"layoutVer')),
      );
      test(
        'not UTF-8',
        () => expectValuesKept((meta) => meta.writeAsBytes([0xff, 0xfe, 0xfd])),
      );
      test(
        'no version',
        () => expectValuesKept((meta) => meta.writeAsString('{}')),
      );
      test(
        'deleted, with wipeOnLayoutMismatch',
        () => expectValuesKept(
          (meta) => meta.delete(),
          wipeOnLayoutMismatch: true,
        ),
      );
    });

    test('unreadable metadata fails the open and keeps every value', () async {
      final dir = await Directory.systemTemp.createTemp('kv_layout_locked_');
      try {
        final first = await MultiIsolateKvStoreClient.spawn(
          rootDirPath: dir.path,
          numWriteWorkers: 1,
        );
        await first.writeFromStream('kept', Stream.value(utf8.encode('v')));
        final valuePath = first.pathForKey('kept');
        await first.close();

        // A directory at the metadata path can't be read as a file on any
        // platform, and unlike a lock it behaves the same everywhere.
        final meta = File(kvStoreMetaFilePath(dir.path));
        await meta.delete();
        await Directory(meta.path).create();

        await expectLater(
          () => MultiIsolateKvStoreClient.spawn(
            rootDirPath: dir.path,
            numWriteWorkers: 1,
            wipeOnLayoutMismatch: true,
          ),
          throwsA(isA<FileSystemException>()),
        );
        expect(await File(valuePath).exists(), isTrue);
      } finally {
        await dir.delete(recursive: true);
      }
    });

    test('a mismatch throws by default and keeps every value', () async {
      final dir = await Directory.systemTemp.createTemp('kv_layout_default_');
      try {
        final marker = File(p.join(dir.path, 'marker.txt'));
        await marker.writeAsString('old');
        await File(kvStoreMetaFilePath(dir.path)).writeAsString(
          jsonEncode(<String, dynamic>{'layoutVersion': 0}),
        );

        await expectLater(
          () => MultiIsolateKvStoreClient.spawn(
            rootDirPath: dir.path,
            numWriteWorkers: 1,
          ),
          throwsA(isA<KvLayoutMismatchException>()),
        );
        expect(await marker.exists(), isTrue);
      } finally {
        await dir.delete(recursive: true);
      }
    });

    test('concurrent opens of a fresh root leave complete metadata', () async {
      final dir = await Directory.systemTemp.createTemp('kv_layout_race_');
      try {
        await Future.wait([
          for (var i = 0; i < 8; i++)
            ensureKvStoreLayout(rootDirPath: dir.path),
        ]);
        expect(
          jsonDecode(await File(kvStoreMetaFilePath(dir.path)).readAsString()),
          equals(<String, dynamic>{'layoutVersion': kKvStoreLayoutVersion}),
        );
        final leftovers = await dir
            .list()
            .where((e) => e.path.endsWith('.tmp'))
            .toList();
        expect(leftovers, isEmpty);
      } finally {
        await dir.delete(recursive: true);
      }
    });

    test('wipeOnLayoutMismatch false throws on mismatch', () async {
      final dir = await Directory.systemTemp.createTemp('kv_layout_optout_');
      try {
        await File(kvStoreMetaFilePath(dir.path)).writeAsString(
          jsonEncode(<String, dynamic>{'layoutVersion': 0}),
        );

        await expectLater(
          () => MultiIsolateKvStoreClient.spawn(
            rootDirPath: dir.path,
            numWriteWorkers: 1,
            wipeOnLayoutMismatch: false,
          ),
          throwsA(isA<KvLayoutMismatchException>()),
        );
      } finally {
        await dir.delete(recursive: true);
      }
    });
  });
}
