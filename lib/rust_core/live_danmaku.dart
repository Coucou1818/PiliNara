import 'dart:convert' show jsonDecode, jsonEncode;
import 'dart:ffi' as ffi;
import 'dart:io' show Platform;

import 'package:PiliPlus/rust_core/pili_core_lib.dart';
import 'package:ffi/ffi.dart' show Utf8, StringUtf8Pointer, calloc;
import 'package:flutter/foundation.dart' show debugPrint, kDebugMode;

typedef _LiveConnectNative = ffi.Uint64 Function(ffi.Pointer<Utf8> cfgJson);
typedef _LiveConnectDart = int Function(ffi.Pointer<Utf8> cfgJson);

typedef _LivePollNative =
    ffi.Pointer<Utf8> Function(ffi.Uint64 sessionId, ffi.Uint32 maxItems);
typedef _LivePollDart =
    ffi.Pointer<Utf8> Function(int sessionId, int maxItems);

typedef _LiveCloseNative = ffi.Void Function(ffi.Uint64 sessionId);
typedef _LiveCloseDart = void Function(int sessionId);

class RustLiveBatch {
  final bool connected;
  final int reconnects;
  final int kept;
  final int dropped;
  final List<dynamic> messages;

  const RustLiveBatch({
    required this.connected,
    required this.reconnects,
    required this.kept,
    required this.dropped,
    required this.messages,
  });

  factory RustLiveBatch.fromJson(Map<String, dynamic> json) => RustLiveBatch(
    connected: json['connected'] as bool? ?? false,
    reconnects: (json['reconnects'] as num?)?.toInt() ?? 0,
    kept: (json['kept'] as num?)?.toInt() ?? 0,
    dropped: (json['dropped'] as num?)?.toInt() ?? 0,
    messages: (json['messages'] as List<dynamic>?) ?? const [],
  );
}

abstract final class RustLiveDanmaku {
  static _LiveConnectDart? _connect;
  static _LivePollDart? _poll;
  static _LiveCloseDart? _close;
  static bool _bound = false;

  static const List<String> defaultAllowCmds = <String>[
    'DANMU_MSG',
    'SUPER_CHAT_MESSAGE',
    'WATCHED_CHANGE',
    'ONLINE_RANK_COUNT',
    'ROOM_CHANGE',
  ];

  static bool get isSupported => Platform.isWindows;

  static bool get isAvailable => _ensureBound();

  static bool _ensureBound() {
    if (!isSupported) return false;
    if (_bound) return _connect != null;
    _bound = true;

    final lib = PiliCoreLib.open();
    if (lib == null) return false;
    try {
      _connect = lib.lookupFunction<_LiveConnectNative, _LiveConnectDart>(
        'pili_core_live_connect',
      );
      _poll = lib.lookupFunction<_LivePollNative, _LivePollDart>(
        'pili_core_live_poll',
      );
      _close = lib.lookupFunction<_LiveCloseNative, _LiveCloseDart>(
        'pili_core_live_close',
      );
      return true;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustLiveDanmaku bind failed: $e');
      }
      _connect = null;
      return false;
    }
  }

  static int connect({
    required List<String> servers,
    required int roomId,
    required int uid,
    required String token,
    List<String> allowCmds = defaultAllowCmds,
  }) {
    if (!_ensureBound() || _connect == null || servers.isEmpty) return 0;
    final payload = jsonEncode(<String, dynamic>{
      'servers': servers,
      'room_id': roomId,
      'uid': uid,
      'token': token,
      'allow_cmds': allowCmds,
    });
    final ptr = payload.toNativeUtf8();
    try {
      return _connect!(ptr);
    } finally {
      calloc.free(ptr);
    }
  }

  static RustLiveBatch? poll(int sessionId, {int maxItems = 200}) {
    if (sessionId <= 0 || !_ensureBound() || _poll == null) return null;
    try {
      final raw = PiliCoreLib.consumeCString(_poll!(sessionId, maxItems));
      if (raw == null || raw.isEmpty) return null;
      final map = jsonDecode(raw);
      if (map is Map<String, dynamic>) {
        return RustLiveBatch.fromJson(map);
      }
    } catch (_) {}
    return null;
  }

  static void close(int sessionId) {
    if (sessionId <= 0 || !_ensureBound() || _close == null) return;
    try {
      _close!(sessionId);
    } catch (_) {}
  }
}
