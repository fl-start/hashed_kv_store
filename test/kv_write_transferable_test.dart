import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:hashed_kv_store/hashed_kv_store.dart';
import 'package:test/test.dart';

void _pack(SendPort reply) {
  reply.send(
    TransferableTypedData.fromList([utf8.encode('made on another isolate')]),
  );
}

void main() {
  late Directory tempDir;
  late MultiIsolateKvStoreClient store;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('kv_transferable_test_');
    store = await MultiIsolateKvStoreClient.spawn(rootDirPath: tempDir.path);
  });

  tearDown(() async {
    await store.close();
    if (await tempDir.exists()) await tempDir.delete(recursive: true);
  });

  test('writes a value packed on another isolate without reading it here',
      () async {
    final port = ReceivePort();
    await Isolate.spawn(_pack, port.sendPort);
    final packed = await port.first as TransferableTypedData;

    await store.writeTransferable('k', packed, extension: 'txt');

    expect(
      utf8.decode(await store.readBytes('k', extension: 'txt')),
      'made on another isolate',
    );
    // Handed to the writer: this isolate can no longer read it.
    expect(packed.materialize, throwsArgumentError);
  });

  test('replaces the old value', () async {
    await store.writeFromStream('k', Stream.value(utf8.encode('old value')));
    await store.writeTransferable(
      'k',
      TransferableTypedData.fromList([Uint8List.fromList(utf8.encode('new'))]),
    );
    expect(utf8.decode(await store.readBytes('k')), 'new');
  });

  test('works on a store opened on a shared engine', () async {
    final engine = await KvWriteEngine.spawn(numWriteWorkers: 1);
    addTearDown(engine.close);
    final shared = await engine.open(rootDirPath: '${tempDir.path}/shared');
    await shared.writeTransferable(
      'k',
      TransferableTypedData.fromList([utf8.encode('shared')]),
    );
    expect(utf8.decode(await shared.readBytes('k')), 'shared');
  });

  test('an aborted signal fails before anything is written', () async {
    final signal = KvAbortController()..abort('stop');
    await expectLater(
      store.writeTransferable(
        'k',
        TransferableTypedData.fromList([utf8.encode('x')]),
        signal: signal.signal,
      ),
      throwsA(isA<KvAbortException>()),
    );
    expect(await store.exists('k'), isFalse);
  });
}
