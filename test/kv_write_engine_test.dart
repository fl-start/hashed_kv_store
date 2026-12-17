import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:hashed_kv_store/hashed_kv_store.dart';
import 'package:test/test.dart';

Stream<List<int>> _text(String value) => Stream.value(utf8.encode(value));

void main() {
  late Directory tempDir;
  late KvWriteEngine engine;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('kv_write_engine_test_');
    engine = await KvWriteEngine.spawn(numWriteWorkers: 1);
  });

  tearDown(() async {
    await engine.close();
    if (await tempDir.exists()) await tempDir.delete(recursive: true);
  });

  Future<MultiIsolateKvStoreClient> openStore(String name, {int levels = 1}) =>
      engine.open(
        rootDirPath: '${tempDir.path}/$name',
        folderHierarchyLevels: levels,
      );

  test('stores on one engine keep the same key apart', () async {
    final a = await openStore('a');
    final b = await openStore('b', levels: 2);
    await Future.wait([
      a.writeFromStream('k', _text('from a'), extension: 'txt'),
      b.writeFromStream('k', _text('from b'), extension: 'txt'),
    ]);
    expect(utf8.decode(await a.readBytes('k', extension: 'txt')), 'from a');
    expect(utf8.decode(await b.readBytes('k', extension: 'txt')), 'from b');
    expect(File(b.pathForKey('k', extension: 'txt')).existsSync(), isTrue);
    expect(engine.storeCount, 2);
  });

  test('delete reaches only its own store', () async {
    final a = await openStore('a');
    final b = await openStore('b');
    await a.writeFromStream('k', _text('a'));
    await b.writeFromStream('k', _text('b'));
    await a.delete('k');
    expect(await a.exists('k'), isFalse);
    expect(await b.exists('k'), isTrue);
  });

  test('a live subscription sees only its own store\'s writes', () async {
    final a = await openStore('a');
    final b = await openStore('b');
    final seen = <String>[];
    final sub = a.subscribeLive('k').listen((c) => seen.add(utf8.decode(c)));
    await b.writeFromStream('k', _text('b'));
    await a.writeFromStream('k', _text('a'));
    await Future<void>.delayed(const Duration(milliseconds: 50));
    await sub.cancel();
    expect(seen, ['a']);
  });

  test('closing one store leaves the others working', () async {
    final a = await openStore('a');
    final b = await openStore('b');
    await a.close();
    expect(a.isClosed, isTrue);
    // The closed store's folder can be deleted right away.
    await Directory(a.rootDirPath).delete(recursive: true);
    await b.writeFromStream('k', _text('still works'));
    expect(utf8.decode(await b.readBytes('k')), 'still works');
    expect(engine.storeCount, 1);
    expect(() => a.writeFromStream('k', _text('x')), throwsStateError);
  });

  test('closing the engine closes its stores', () async {
    final a = await openStore('a');
    await a.writeFromStream('k', _text('a'));
    await engine.close();
    expect(engine.isClosed, isTrue);
    expect(a.isClosed, isTrue);
    expect(
        () => engine.open(rootDirPath: '${tempDir.path}/c'), throwsStateError);
  });

  test('a dead engine fails its stores so they can be reopened', () async {
    final a = await openStore('a');
    a.debugRouterPort!.send(<String, dynamic>{
      'type': 'openWrite',
      'key': 'k',
      'ext': 'bin',
      // A missing reply port makes the router throw and exit.
    });
    await Future<void>.delayed(const Duration(milliseconds: 500));
    expect(engine.isClosed, isTrue);
    expect(a.isClosed, isTrue);
    await expectLater(
      a.writeFromStream('k', _text('x')),
      throwsA(anything),
    );
  });
}
