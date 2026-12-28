import 'dart:convert' show jsonDecode, jsonEncode, utf8;
import 'dart:ffi' as ffi;
import 'dart:io' show Platform;

import 'package:PiliPlus/rust_core/pili_core_lib.dart';
import 'package:PiliPlus/utils/storage.dart';
import 'package:PiliPlus/utils/storage_key.dart';
import 'package:PiliPlus/utils/storage_pref.dart';
import 'package:ffi/ffi.dart' show Utf8, StringUtf8Pointer, calloc;
import 'package:flutter/foundation.dart' show debugPrint, kDebugMode;

typedef _StartProxyNative = ffi.Uint16 Function(ffi.Uint32 concurrency);
typedef _StartProxyDart = int Function(int concurrency);

typedef _SetConcurrencyNative = ffi.Void Function(ffi.Uint32 concurrency);
typedef _SetConcurrencyDart = void Function(int concurrency);

typedef _RegisterStreamNative =
    ffi.Uint64 Function(
      ffi.Pointer<Utf8> urlsJson,
      ffi.Pointer<Utf8> headersJson,
    );
typedef _RegisterStreamDart =
    int Function(
      ffi.Pointer<Utf8> urlsJson,
      ffi.Pointer<Utf8> headersJson,
    );

typedef _GetStatsNative =
    ffi.Size Function(
      ffi.Pointer<ffi.Uint8> outBuf,
      ffi.Size bufLen,
    );
typedef _GetStatsDart =
    int Function(
      ffi.Pointer<ffi.Uint8> outBuf,
      int bufLen,
    );

class RustProxyStats {
  final int port;
  final int concurrency;
  final int activeStreams;
  final int bytesServed;
  final int cacheHits;
  final int failovers;

  const RustProxyStats({
    required this.port,
    required this.concurrency,
    required this.activeStreams,
    required this.bytesServed,
    required this.cacheHits,
    required this.failovers,
  });

  factory RustProxyStats.fromJson(Map<String, dynamic> json) => RustProxyStats(
    port: (json['port'] as num?)?.toInt() ?? 0,
    concurrency: (json['concurrency'] as num?)?.toInt() ?? 4,
    activeStreams: (json['active_streams'] as num?)?.toInt() ?? 0,
    bytesServed: (json['bytes_served'] as num?)?.toInt() ?? 0,
    cacheHits: (json['cache_hits'] as num?)?.toInt() ?? 0,
    failovers: (json['failovers'] as num?)?.toInt() ?? 0,
  );

  String formatSummary() {
    final mb = (bytesServed / (1024 * 1024)).toStringAsFixed(1);
    return '运行中 (127.0.0.1:$port)｜已加速 $mb MB｜缓存命中 $cacheHits｜切换节点 $failovers';
  }
}

/// Windows FFI bridge for `pili_core.dll` (Rust multi-CDN Range stream proxy).
/// Safely degrades to a no-op on unsupported platforms or when the DLL is absent.
abstract final class RustStreamProxy {
  static _StartProxyDart? _startProxy;
  static _SetConcurrencyDart? _setConcurrency;
  static _RegisterStreamDart? _registerStream;
  static _GetStatsDart? _getStats;

  static bool _bound = false;
  static int _port = 0;

  static const _maxCandidateEntries = 64;
  static final Map<String, List<String>> _candidates = {};

  static const _replaceableHostSuffixes = [
    '.bilivideo.com',
    '.bilivideo.cn',
    '.acgvideo.com',
    '.edge.mountaintoys.cn',
  ];

  static bool _canReplaceAsUpos(Uri uri) {
    if (!uri.path.startsWith('/upgcxcode/')) {
      return false;
    }
    final uparams = uri.queryParameters['uparams'];
    if (uparams != null && uparams.isNotEmpty) {
      for (final rawKey in uparams.split(',')) {
        final key = rawKey.trim();
        if (key.isEmpty) continue;
        final value = uri.queryParameters[key];
        if (value == null || value.isEmpty) {
          return false;
        }
      }
    }
    return true;
  }

  static bool get isSupported => Platform.isWindows;

  static bool get isRunning => _port > 0;

  static int get port => _port;

  static bool _ensureBound() {
    if (!isSupported) return false;
    if (_bound) return _startProxy != null;
    _bound = true;

    final lib = PiliCoreLib.open();
    if (lib == null) return false;
    try {
      _startProxy = lib.lookupFunction<_StartProxyNative, _StartProxyDart>(
        'pili_core_start_proxy',
      );
      _setConcurrency = lib
          .lookupFunction<_SetConcurrencyNative, _SetConcurrencyDart>(
            'pili_core_set_concurrency',
          );
      _registerStream = lib
          .lookupFunction<_RegisterStreamNative, _RegisterStreamDart>(
            'pili_core_register_stream',
          );
      _getStats = lib.lookupFunction<_GetStatsNative, _GetStatsDart>(
        'pili_core_get_stats',
      );
      return true;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustStreamProxy bind failed: $e');
      }
      _startProxy = null;
      return false;
    }
  }

  /// Lazily start the background Rust HTTP proxy if enabled.
  static int ensureStarted() {
    if (!isSupported || !Pref.enableRustStreamProxy) return 0;
    if (!_ensureBound()) return 0;
    try {
      final p = _startProxy!(Pref.rustProxyConcurrency);
      if (p > 0) {
        _port = p;
      }
      return _port;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustStreamProxy start failed: $e');
      }
      return 0;
    }
  }

  /// Dynamically update Rust worker concurrency without restarting the proxy.
  static void updateConcurrency(int concurrency) {
    if (!isSupported || _setConcurrency == null) return;
    try {
      _setConcurrency!(concurrency.clamp(1, 8));
    } catch (_) {}
  }

  /// Saved fastest CDN hosts measured by Rust concurrent CDN probe.
  static List<String> get fastCdnHosts {
    try {
      final raw = GStorage.localCache.get(LocalCacheKey.rustFastCdnHosts);
      if (raw is List) {
        return raw.whereType<String>().where((s) => s.isNotEmpty).toList();
      }
    } catch (_) {}
    return const <String>[];
  }

  static Future<void> saveFastCdnHosts(List<String> hosts) async {
    try {
      final trimmed = hosts.take(3).toList(growable: false);
      if (trimmed.isEmpty) {
        await GStorage.localCache.delete(LocalCacheKey.rustFastCdnHosts);
      } else {
        await GStorage.localCache.put(LocalCacheKey.rustFastCdnHosts, trimmed);
      }
    } catch (_) {}
  }

  /// Synthesize extra candidate URLs using probed fast CDN hosts for safe `/upgcxcode/` streams.
  static List<String> augmentWithFastHosts(List<String> baseUrls) {
    final fastHosts = fastCdnHosts;
    if (fastHosts.isEmpty || baseUrls.isEmpty) return baseUrls;

    Uri? templateUri;
    for (final u in baseUrls) {
      final uri = Uri.tryParse(u);
      if (uri == null) continue;
      final lowerHost = uri.host.toLowerCase();
      if (_canReplaceAsUpos(uri) &&
          uri.queryParameters['os'] != 'mcdn' &&
          !lowerHost.contains('akamaized') &&
          _replaceableHostSuffixes.any(lowerHost.endsWith)) {
        templateUri = uri;
        break;
      }
    }
    if (templateUri == null) return baseUrls;

    final merged = List<String>.from(baseUrls);
    for (final host in fastHosts) {
      final candidate = templateUri
          .replace(scheme: 'https', host: host, port: 443)
          .toString();
      if (!merged.contains(candidate)) {
        merged.add(candidate);
      }
    }
    return merged;
  }

  /// Record primary + backup candidate CDN URLs for a resolved media URL.
  static void recordCandidates(String selectedUrl, Iterable<String> allUrls) {
    if (!isSupported) return;
    if (!selectedUrl.startsWith('http://') &&
        !selectedUrl.startsWith('https://')) {
      return;
    }
    final list = <String>[selectedUrl];
    for (final u in allUrls) {
      if ((u.startsWith('http://') || u.startsWith('https://')) &&
          !list.contains(u)) {
        list.add(u);
      }
    }
    final augmented = augmentWithFastHosts(list);
    _candidates.remove(selectedUrl);
    _candidates[selectedUrl] = augmented;
    while (_candidates.length > _maxCandidateEntries) {
      _candidates.remove(_candidates.keys.first);
    }
  }

  /// Return all known candidate URLs for [url] (also used by Rust downloader).
  static List<String> candidatesFor(String url, [Iterable<String>? extra]) {
    final list = <String>[url];
    final known = _candidates[url];
    if (known != null) {
      for (final u in known) {
        if (!list.contains(u)) list.add(u);
      }
    }
    if (extra != null) {
      for (final u in extra) {
        if ((u.startsWith('http://') || u.startsWith('https://')) &&
            !list.contains(u)) {
          list.add(u);
        }
      }
    }
    return augmentWithFastHosts(list);
  }

  /// If enabled and running, registers the stream (with backup CDN URLs) in Rust
  /// and returns `http://127.0.0.1:{port}/stream/{id}`. Otherwise returns [url].
  static String wrapIfEnabled(
    String url, {
    required String userAgent,
    required String referer,
  }) {
    if (!isSupported || !Pref.enableRustStreamProxy) return url;
    if (!url.startsWith('http://') && !url.startsWith('https://')) {
      return url;
    }
    if (url.startsWith('http://127.0.0.1:')) {
      return url;
    }
    final p = ensureStarted();
    if (p <= 0 || _registerStream == null) return url;

    final candidateUrls = candidatesFor(url);
    final urlsJson = jsonEncode(candidateUrls);
    final headersJson = jsonEncode(<String, String>{
      'User-Agent': userAgent,
      'Referer': referer,
    });

    final urlsPtr = urlsJson.toNativeUtf8();
    final headersPtr = headersJson.toNativeUtf8();
    try {
      final streamId = _registerStream!(urlsPtr, headersPtr);
      if (streamId > 0) {
        return 'http://127.0.0.1:$p/stream/$streamId';
      }
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustStreamProxy register failed: $e');
      }
    } finally {
      calloc
        ..free(urlsPtr)
        ..free(headersPtr);
    }
    return url;
  }

  static RustProxyStats? getStats() {
    if (!isSupported || !isRunning || _getStats == null) return null;
    const bufSize = 1024;
    final ptr = calloc<ffi.Uint8>(bufSize);
    try {
      final written = _getStats!(ptr, bufSize);
      if (written <= 0) return null;
      final str = utf8.decode(ptr.asTypedList(written));
      final map = jsonDecode(str);
      if (map is Map<String, dynamic>) {
        return RustProxyStats.fromJson(map);
      }
    } catch (_) {
    } finally {
      calloc.free(ptr);
    }
    return null;
  }
}
