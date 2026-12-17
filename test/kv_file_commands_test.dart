import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:hashed_kv_store/hashed_kv_store.dart';
import 'package:path/path.dart' as p;
import 'package:test/test.dart';

Stream<List<int>> _text(String value) => Stream.value(utf8.encode(value));

void main() {
  late Directory tempDir;
  late MultiIsolateKvStoreClient store;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('kv_file_commands_test_');
    store = await MultiIsolateKvStoreClient.spawn(
      rootDirPath: tempDir.path,
      numWriteWorkers: 2,
    );
  });

  tearDown(() async {
    await store.close();
    if (await tempDir.exists()) await tempDir.delete(recursive: true);
  });

  group('deleteFile', () {
    test('deletes a value by its absolute or relative path', () async {
      await store.writeFromStream('a', _text('a'));
      await store.writeFromStream('b', _text('b'));
      await store.deleteFile(store.pathForKey('a'));
      await store
          .deleteFile(p.relative(store.pathForKey('b'), from: tempDir.path));
      expect(await store.exists('a'), isFalse);
      expect(await store.exists('b'), isFalse);
    });

    test('deletes a file the layout does not know', () async {
      final legacy = File(p.join(tempDir.path, 'old', 'body.html'));
      await legacy.create(recursive: true);
      await store.deleteFile('old/body.html');
      expect(await legacy.exists(), isFalse);
    });

    test('a missing file is fine', () async {
      await store.deleteFile('nothing/here.bin');
    });

    test('refuses a path outside the folder', () async {
      expect(
        () => store.deleteFile(p.join(tempDir.parent.path, 'x.bin')),
        throwsArgumentError,
      );
    });

    test('runs after a write to the same file', () async {
      final data = StreamController<List<int>>();
      final write = store.writeFromStream('k', data.stream);
      data.add(utf8.encode('part'));
      await Future<void>.delayed(const Duration(milliseconds: 50));
      final delete = store.deleteFile(store.pathForKey('k'));
      data.add(utf8.encode(' more'));
      await data.close();
      await write;
      await delete;
      expect(await store.exists('k'), isFalse);
    });
  });

  group('renameFile', () {
    test('moves a file and replaces the target', () async {
      await store.writeFromStream('k', _text('value'));
      final from = store.pathForKey('k');
      final to = '$from.unreadable';
      await File(to).writeAsString('old');
      await store.renameFile(from, to);
      expect(await store.exists('k'), isFalse);
      expect(await File(to).readAsString(), 'value');
      await store.renameFile(to, from);
      expect(utf8.decode(await store.readBytes('k')), 'value');
    });

    test('fails when the file is missing', () async {
      await expectLater(
        store.renameFile('a.bin', 'b.bin'),
        throwsA(isA<KvWriteException>()),
      );
    });
  });

  group('clear', () {
    test('deletes everything and the store keeps working', () async {
      for (var i = 0; i < 20; i++) {
        await store.writeFromStream('k$i', _text('$i'));
      }
      await File(p.join(tempDir.path, 'loose.txt')).writeAsString('x');
      await store.clear();
      expect(await tempDir.list().toList(), isEmpty);
      await store.writeFromStream('k1', _text('again'));
      expect(utf8.decode(await store.readBytes('k1')), 'again');
    });

    test('a write running in the folder is aborted', () async {
      final data = StreamController<List<int>>();
      final write = store.writeFromStream('k', data.stream);
      data.add(utf8.encode('part'));
      await Future<void>.delayed(const Duration(milliseconds: 50));
      final aborted = expectLater(write, throwsA(isA<KvAbortException>()));
      await store.clear();
      data.add(utf8.encode(' more'));
      await data.close();
      await aborted;
      expect(await store.exists('k'), isFalse);
    });

    test('on an engine, clears only its own store', () async {
      final engine = await KvWriteEngine.spawn(numWriteWorkers: 2);
      addTearDown(engine.close);
      final one = await engine.open(rootDirPath: p.join(tempDir.path, 'one'));
      final two = await engine.open(rootDirPath: p.join(tempDir.path, 'two'));
      await one.writeFromStream('k', _text('1'));
      await two.writeFromStream('k', _text('2'));
      await one.clear();
      expect(await one.exists('k'), isFalse);
      expect(utf8.decode(await two.readBytes('k')), '2');
    });
  });
}
