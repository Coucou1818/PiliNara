import 'dart:async';
import 'dart:convert' show jsonDecode, jsonEncode;
import 'dart:ffi' as ffi;
import 'dart:io' show Platform;
import 'dart:isolate';

import 'package:PiliPlus/rust_core/pili_core_lib.dart';
import 'package:ffi/ffi.dart' show Utf8, StringUtf8Pointer, calloc;
import 'package:flutter/foundation.dart' show debugPrint, kDebugMode;

typedef _DlStartNative =
    ffi.Uint64 Function(
      ffi.Pointer<Utf8> urlsJson,
      ffi.Pointer<Utf8> headersJson,
      ffi.Pointer<Utf8> destPath,
      ffi.Uint32 concurrency,
    );
typedef _DlStartDart =
    int Function(
      ffi.Pointer<Utf8> urlsJson,
      ffi.Pointer<Utf8> headersJson,
      ffi.Pointer<Utf8> destPath,
      int concurrency,
    );

typedef _DlPollNative = ffi.Pointer<Utf8> Function(ffi.Uint64 taskId);
typedef _DlPollDart = ffi.Pointer<Utf8> Function(int taskId);

typedef _DlCancelNative =
    ffi.Void Function(ffi.Uint64 taskId, ffi.Uint8 deleteFile);
typedef _DlCancelDart = void Function(int taskId, int deleteFile);

typedef _DlRemoveNative = ffi.Void Function(ffi.Uint64 taskId);
typedef _DlRemoveDart = void Function(int taskId);

typedef _MuxMp4Native =
    ffi.Pointer<Utf8> Function(
      ffi.Pointer<Utf8> videoPath,
      ffi.Pointer<Utf8> audioPath,
      ffi.Pointer<Utf8> outputPath,
    );
typedef _MuxMp4Dart =
    ffi.Pointer<Utf8> Function(
      ffi.Pointer<Utf8> videoPath,
      ffi.Pointer<Utf8> audioPath,
      ffi.Pointer<Utf8> outputPath,
    );

class RustDownloadSnapshot {
  final String state;
  final int downloaded;
  final int total;
  final int speedBps;
  final int activeUrlIdx;
  final String? error;

  const RustDownloadSnapshot({
    required this.state,
    required this.downloaded,
    required this.total,
    required this.speedBps,
    required this.activeUrlIdx,
    this.error,
  });

  factory RustDownloadSnapshot.fromJson(Map<String, dynamic> json) =>
      RustDownloadSnapshot(
        state: json['state'] as String? ?? 'failed',
        downloaded: (json['downloaded'] as num?)?.toInt() ?? 0,
        total: (json['total'] as num?)?.toInt() ?? 0,
        speedBps: (json['speed_bps'] as num?)?.toInt() ?? 0,
        activeUrlIdx: (json['active_url_idx'] as num?)?.toInt() ?? 0,
        error: json['error'] as String?,
      );
}

class RustMuxResult {
  final bool ok;
  final int bytes;
  final int durationMs;
  final String mode;
  final String? error;

  const RustMuxResult({
    required this.ok,
    required this.bytes,
    required this.durationMs,
    required this.mode,
    this.error,
  });

  factory RustMuxResult.fromJson(Map<String, dynamic> json) => RustMuxResult(
    ok: json['ok'] as bool? ?? false,
    bytes: (json['bytes'] as num?)?.toInt() ?? 0,
    durationMs: (json['duration_ms'] as num?)?.toInt() ?? 0,
    mode: json['mode'] as String? ?? '',
    error: json['error'] as String?,
  );
}

/// Windows FFI bridge for Rust multi-CDN chunked downloader & pure-Rust lossless MP4 remuxer.
abstract final class RustDownloader {
  static _DlStartDart? _dlStart;
  static _DlPollDart? _dlPoll;
  static _DlCancelDart? _dlCancel;
  static _DlRemoveDart? _dlRemove;
  static _MuxMp4Dart? _muxMp4;
  static bool _bound = false;

  static bool get isSupported => Platform.isWindows;

  static bool get isAvailable => _ensureBound();

  static bool _ensureBound() {
    if (!isSupported) return false;
    if (_bound) return _dlStart != null;
    _bound = true;

    final lib = PiliCoreLib.open();
    if (lib == null) return false;
    try {
      _dlStart = lib.lookupFunction<_DlStartNative, _DlStartDart>(
        'pili_core_dl_start',
      );
      _dlPoll = lib.lookupFunction<_DlPollNative, _DlPollDart>(
        'pili_core_dl_poll',
      );
      _dlCancel = lib.lookupFunction<_DlCancelNative, _DlCancelDart>(
        'pili_core_dl_cancel',
      );
      _dlRemove = lib.lookupFunction<_DlRemoveNative, _DlRemoveDart>(
        'pili_core_dl_remove',
      );
      _muxMp4 = lib.lookupFunction<_MuxMp4Native, _MuxMp4Dart>(
        'pili_core_mux_mp4',
      );
      return true;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustDownloader bind failed: $e');
      }
      _dlStart = null;
      return false;
    }
  }

  static int startTask({
    required List<String> urls,
    required Map<String, String> headers,
    required String destPath,
    int concurrency = 4,
  }) {
    if (!_ensureBound() || _dlStart == null) return 0;
    final urlsPtr = jsonEncode(urls).toNativeUtf8();
    final hdrsPtr = jsonEncode(headers).toNativeUtf8();
    final destPtr = destPath.toNativeUtf8();
    try {
      return _dlStart!(urlsPtr, hdrsPtr, destPtr, concurrency.clamp(1, 8));
    } catch (e) {
      if (kDebugMode) debugPrint('RustDownloader startTask error: $e');
      return 0;
    } finally {
      calloc
        ..free(urlsPtr)
        ..free(hdrsPtr)
        ..free(destPtr);
    }
  }

  static RustDownloadSnapshot? pollTask(int taskId) {
    if (taskId <= 0 || !_ensureBound() || _dlPoll == null) return null;
    try {
      final raw = PiliCoreLib.consumeCString(_dlPoll!(taskId));
      if (raw == null || raw.isEmpty) return null;
      final map = jsonDecode(raw);
      if (map is Map<String, dynamic>) {
        return RustDownloadSnapshot.fromJson(map);
      }
    } catch (_) {}
    return null;
  }

  static void cancelTask(int taskId, {bool deleteFile = false}) {
    if (taskId <= 0 || !_ensureBound() || _dlCancel == null) return;
    try {
      _dlCancel!(taskId, deleteFile ? 1 : 0);
    } catch (_) {}
  }

  static void removeTask(int taskId) {
    if (taskId <= 0 || !_ensureBound() || _dlRemove == null) return;
    try {
      _dlRemove!(taskId);
    } catch (_) {}
  }

  static Future<RustMuxResult> muxToMp4({
    required String videoPath,
    String? audioPath,
    required String outputPath,
  }) async {
    if (!isSupported) {
      return const RustMuxResult(
        ok: false,
        bytes: 0,
        durationMs: 0,
        mode: '',
        error: 'Rust MP4 muxer is only available on Windows',
      );
    }
    return Isolate.run(
      () => _muxMp4Sync(videoPath, audioPath ?? '', outputPath),
    );
  }

  static RustMuxResult _muxMp4Sync(
    String videoPath,
    String audioPath,
    String outputPath,
  ) {
    if (!_ensureBound() || _muxMp4 == null) {
      return const RustMuxResult(
        ok: false,
        bytes: 0,
        durationMs: 0,
        mode: '',
        error: 'pili_core.dll not loaded',
      );
    }
    final vPtr = videoPath.toNativeUtf8();
    final aPtr = audioPath.toNativeUtf8();
    final oPtr = outputPath.toNativeUtf8();
    try {
      final raw = PiliCoreLib.consumeCString(_muxMp4!(vPtr, aPtr, oPtr));
      if (raw == null || raw.isEmpty) {
        return const RustMuxResult(
          ok: false,
          bytes: 0,
          durationMs: 0,
          mode: '',
          error: 'empty mux response',
        );
      }
      final map = jsonDecode(raw);
      if (map is Map<String, dynamic>) {
        return RustMuxResult.fromJson(map);
      }
      return const RustMuxResult(
        ok: false,
        bytes: 0,
        durationMs: 0,
        mode: '',
        error: 'invalid mux response',
      );
    } catch (e) {
      return RustMuxResult(
        ok: false,
        bytes: 0,
        durationMs: 0,
        mode: '',
        error: e.toString(),
      );
    } finally {
      calloc
        ..free(vPtr)
        ..free(aPtr)
        ..free(oPtr);
    }
  }
}
