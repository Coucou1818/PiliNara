import 'dart:ffi' as ffi;
import 'dart:io' show File, Platform;

import 'package:ffi/ffi.dart' show Utf8, Utf8Pointer;
import 'package:flutter/foundation.dart' show debugPrint, kDebugMode;
import 'package:path/path.dart' as path;

typedef _FreeStringNative = ffi.Void Function(ffi.Pointer<Utf8> ptr);
typedef _FreeStringDart = void Function(ffi.Pointer<Utf8> ptr);

/// Shared Windows FFI loader for `pili_core.dll` (safe across main & worker isolates).
abstract final class PiliCoreLib {
  static ffi.DynamicLibrary? _lib;
  static _FreeStringDart? _freeString;
  static bool _loadAttempted = false;

  static bool get isSupported => Platform.isWindows;

  static bool get isAvailable => open() != null;

  static ffi.DynamicLibrary? open() {
    if (!isSupported) return null;
    if (_lib != null) return _lib;
    if (_loadAttempted) return null;
    _loadAttempted = true;

    try {
      final exeDir = File(Platform.resolvedExecutable).parent.path;
      final besideExe = path.join(exeDir, 'pili_core.dll');
      final lib = File(besideExe).existsSync()
          ? ffi.DynamicLibrary.open(besideExe)
          : ffi.DynamicLibrary.open('pili_core.dll');
      _freeString = lib.lookupFunction<_FreeStringNative, _FreeStringDart>(
        'pili_core_free_string',
      );
      _lib = lib;
      return lib;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('PiliCoreLib open failed: $e');
      }
      return null;
    }
  }

  /// Convert a Rust-owned `*mut c_char` into a Dart [String] and immediately free it.
  static String? consumeCString(ffi.Pointer<Utf8> ptr) {
    if (ptr == ffi.nullptr) return null;
    try {
      return ptr.toDartString();
    } finally {
      _freeString?.call(ptr);
    }
  }
}
