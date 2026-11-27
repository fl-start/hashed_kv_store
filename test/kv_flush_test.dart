import 'dart:async';
import 'dart:io';

import 'package:hashed_kv_store/hashed_kv_store.dart';
import 'package:hashed_kv_store/kv_commit.dart';
import 'package:test/test.dart';

/// The error a write gets on a full disk, with this platform's error number.
FileSystemException _diskFull() => FileSystemException(
      'writeFrom failed',
      'value.tmp',
      OSError('No space left on device', Platform.isWindows ? 112 : 28),
    );

/// Takes the first chunk, then fails on a later turn, as a refused write does.
class _FullDiskConsumer implements StreamConsumer<List<int>> {
  @override
  Future<void> addStream(Stream<List<int>> stream) {
    final result = Completer<void>();
    late StreamSubscription<List<int>> sub;
    sub = stream.listen((_) {
      sub.cancel();
      Timer.run(() => result.completeError(_diskFull()));
    });
    return result.future;
  }

  @override
  Future<void> close() async {}
}

void main() {
  test('a flush after a failed write throws instead of hanging', () async {
    final sink = IOSink(_FullDiskConsumer());
    sink.done.catchError((Object _) {});
    sink.add([1, 2, 3]);
    // Let the write fail before anyone flushes.
    await Future<void>.delayed(const Duration(milliseconds: 20));

    await expectLater(
      kvFlushSink(sink).timeout(const Duration(seconds: 5)),
      throwsA(isA<FileSystemException>()),
    );
  });

  test('a full disk is told apart from other write errors', () {
    expect(kvIsOutOfSpace(_diskFull()), isTrue);
    expect(
      kvIsOutOfSpace(kvWriteExceptionFrom(kvErrorMessage(_diskFull()))),
      isTrue,
    );
    expect(
      kvIsOutOfSpace(
        const FileSystemException('open failed', 'x', OSError('denied', 13)),
      ),
      isFalse,
    );
    expect(kvIsOutOfSpace(StateError('closed')), isFalse);
  });
}
