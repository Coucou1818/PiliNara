import 'dart:async';
import 'dart:convert' show jsonDecode, jsonEncode;
import 'dart:ffi' as ffi;
import 'dart:io' show Platform;

import 'package:PiliPlus/rust_core/pili_core_lib.dart';
import 'package:ffi/ffi.dart' show Utf8, StringUtf8Pointer, calloc;
import 'package:flutter/foundation.dart' show debugPrint, kDebugMode;

typedef _ProbeStartNative = ffi.Uint64 Function(ffi.Pointer<Utf8> reqJson);
typedef _ProbeStartDart = int Function(ffi.Pointer<Utf8> reqJson);

typedef _ProbePollNative = ffi.Pointer<Utf8> Function(ffi.Uint64 jobId);
typedef _ProbePollDart = ffi.Pointer<Utf8> Function(int jobId);

typedef _ProbeCancelNative = ffi.Void Function(ffi.Uint64 jobId);
typedef _ProbeCancelDart = void Function(int jobId);

typedef _ProbeRemoveNative = ffi.Void Function(ffi.Uint64 jobId);
typedef _ProbeRemoveDart = void Function(int jobId);

class RustCdnProbeItem {
  final String id;
  final bool ok;
  final int ttfbMs;
  final double speedMbps;
  final int bytes;
  final int status;
  final String? error;

  const RustCdnProbeItem({
    required this.id,
    required this.ok,
    required this.ttfbMs,
    required this.speedMbps,
    required this.bytes,
    required this.status,
    this.error,
  });

  factory RustCdnProbeItem.fromJson(Map<String, dynamic> json) =>
      RustCdnProbeItem(
        id: json['id'] as String? ?? '',
        ok: json['ok'] as bool? ?? false,
        ttfbMs: (json['ttfb_ms'] as num?)?.toInt() ?? 0,
        speedMbps: (json['speed_mbps'] as num?)?.toDouble() ?? 0.0,
        bytes: (json['bytes'] as num?)?.toInt() ?? 0,
        status: (json['status'] as num?)?.toInt() ?? 0,
        error: json['error'] as String?,
      );

  String formatDisplay() {
    if (!ok) {
      return error?.isNotEmpty == true ? error! : '测速失败';
    }
    return '${speedMbps.toStringAsPrecision(3)}MB/s · ${ttfbMs}ms';
  }
}

class RustCdnProbePoll {
  final bool done;
  final int completed;
  final int total;
  final List<RustCdnProbeItem> results;

  const RustCdnProbePoll({
    required this.done,
    required this.completed,
    required this.total,
    required this.results,
  });

  factory RustCdnProbePoll.fromJson(Map<String, dynamic> json) =>
      RustCdnProbePoll(
        done: json['done'] as bool? ?? false,
        completed: (json['completed'] as num?)?.toInt() ?? 0,
        total: (json['total'] as num?)?.toInt() ?? 0,
        results: ((json['results'] as List<dynamic>?) ?? const [])
            .map((e) => RustCdnProbeItem.fromJson(e as Map<String, dynamic>))
            .toList(growable: false),
      );
}

abstract final class RustCdnProbe {
  static _ProbeStartDart? _start;
  static _ProbePollDart? _poll;
  static _ProbeCancelDart? _cancel;
  static _ProbeRemoveDart? _remove;
  static bool _bound = false;

  static bool get isSupported => Platform.isWindows;

  static bool get isAvailable => _ensureBound();

  static bool _ensureBound() {
    if (!isSupported) return false;
    if (_bound) return _start != null;
    _bound = true;

    final lib = PiliCoreLib.open();
    if (lib == null) return false;
    try {
      _start = lib.lookupFunction<_ProbeStartNative, _ProbeStartDart>(
        'pili_core_cdn_probe_start',
      );
      _poll = lib.lookupFunction<_ProbePollNative, _ProbePollDart>(
        'pili_core_cdn_probe_poll',
      );
      _cancel = lib.lookupFunction<_ProbeCancelNative, _ProbeCancelDart>(
        'pili_core_cdn_probe_cancel',
      );
      _remove = lib.lookupFunction<_ProbeRemoveNative, _ProbeRemoveDart>(
        'pili_core_cdn_probe_remove',
      );
      return true;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustCdnProbe bind failed: $e');
      }
      _start = null;
      return false;
    }
  }

  static int start({
    required List<({String id, String url})> targets,
    required Map<String, String> headers,
    int concurrency = 6,
    int maxBytes = 1536 * 1024,
    int timeoutMs = 4500,
  }) {
    if (!_ensureBound() || _start == null || targets.isEmpty) return 0;
    final payload = jsonEncode(<String, dynamic>{
      'targets': [
        for (final t in targets) {'id': t.id, 'url': t.url},
      ],
      'headers': headers,
      'concurrency': concurrency,
      'max_bytes': maxBytes,
      'timeout_ms': timeoutMs,
    });
    final ptr = payload.toNativeUtf8();
    try {
      return _start!(ptr);
    } finally {
      calloc.free(ptr);
    }
  }

  static RustCdnProbePoll? poll(int jobId) {
    if (jobId <= 0 || !_ensureBound() || _poll == null) return null;
    try {
      final raw = PiliCoreLib.consumeCString(_poll!(jobId));
      if (raw == null || raw.isEmpty) return null;
      final map = jsonDecode(raw);
      if (map is Map<String, dynamic>) {
        return RustCdnProbePoll.fromJson(map);
      }
    } catch (_) {}
    return null;
  }

  static void cancel(int jobId) {
    if (jobId <= 0 || !_ensureBound() || _cancel == null) return;
    try {
      _cancel!(jobId);
    } catch (_) {}
  }

  static void remove(int jobId) {
    if (jobId <= 0 || !_ensureBound() || _remove == null) return;
    try {
      _remove!(jobId);
    } catch (_) {}
  }
}
