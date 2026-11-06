import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'kv_exceptions.dart';
import 'kv_layout_version.dart';

/// Ensures [rootDirPath] is usable with [kKvStoreLayoutVersion].
///
/// Stored values are only ever deleted for a recorded version that differs from
/// the package's, and only when [wipeOnLayoutMismatch] asks for it. Metadata
/// that is missing or damaged says nothing about the values next to it, so it
/// is rewritten and the values are kept. A failed read of the metadata throws,
/// leaving everything on disk untouched.
Future<void> ensureKvStoreLayout({
  required String rootDirPath,
  bool wipeOnLayoutMismatch = false,
}) async {
  if (await File(rootDirPath).exists()) {
    return;
  }

  final root = Directory(rootDirPath);
  if (!await root.exists()) {
    await root.create(recursive: true);
  }

  final metaFile = File(kvStoreMetaFilePath(rootDirPath));
  final storedVersion = await _readStoredLayoutVersion(metaFile);

  if (storedVersion == kKvStoreLayoutVersion) {
    return;
  }

  if (storedVersion == null) {
    await _writeLayoutMeta(metaFile);
    return;
  }

  if (!wipeOnLayoutMismatch) {
    throw KvLayoutMismatchException(
      rootDirPath: rootDirPath,
      storedVersion: storedVersion,
      expectedVersion: kKvStoreLayoutVersion,
    );
  }

  await _wipeRootContents(rootDirPath);
  await _writeLayoutMeta(metaFile);
}

/// The recorded version, or null when the file is absent or holds no version.
///
/// Lasting I/O errors propagate: a file that can't be read may still be intact.
Future<int?> _readStoredLayoutVersion(File metaFile) async {
  final List<int> bytes;
  try {
    bytes = await _readRetryingBriefly(metaFile);
  } on PathNotFoundException {
    return null;
  }

  try {
    final decoded = jsonDecode(utf8.decode(bytes));
    if (decoded is! Map) return null;
    final version = decoded['layoutVersion'];
    if (version is int) return version;
    if (version is num) return version.toInt();
    return null;
  } on FormatException {
    return null;
  }
}

/// Another open renaming onto the file, or a scanner holding it, fails a read
/// on Windows for a moment, so a store isn't refused over that alone.
Future<List<int>> _readRetryingBriefly(File file) async {
  const attempts = 5;
  for (var attempt = 1;; attempt++) {
    try {
      return await file.readAsBytes();
    } on PathNotFoundException {
      rethrow;
    } on FileSystemException {
      if (attempt == attempts) rethrow;
      await Future<void>.delayed(const Duration(milliseconds: 20));
    }
  }
}

Future<void> _wipeRootContents(String rootDirPath) async {
  final root = Directory(rootDirPath);
  if (!await root.exists()) return;

  await for (final entity in root.list(followLinks: false)) {
    if (entity is File) {
      await entity.delete();
    } else if (entity is Directory) {
      await entity.delete(recursive: true);
    }
  }
}

/// Writes the metadata through a temp file, so a crash can't leave it torn and
/// concurrent opens of the same root each publish a complete file.
Future<void> _writeLayoutMeta(File metaFile) async {
  final suffix = Random.secure().nextInt(1 << 32).toRadixString(16);
  final tempFile = File('${metaFile.path}.$pid.$suffix.tmp');
  await tempFile.writeAsString(
    jsonEncode(<String, dynamic>{'layoutVersion': kKvStoreLayoutVersion}),
    flush: true,
  );
  try {
    await tempFile.rename(metaFile.path);
  } on FileSystemException {
    try {
      await tempFile.delete();
    } on FileSystemException catch (_) {}
    // Windows refuses a rename onto a file another open is renaming onto. That
    // open has then written the same metadata, so only a real failure throws.
    if (await _readStoredLayoutVersion(metaFile) != kKvStoreLayoutVersion) {
      rethrow;
    }
  }
}
