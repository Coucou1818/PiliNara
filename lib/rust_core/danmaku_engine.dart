import 'dart:async';
import 'dart:convert' show jsonDecode, jsonEncode;
import 'dart:ffi' as ffi;
import 'dart:io' show Platform;
import 'dart:isolate';
import 'dart:typed_data';

import 'package:PiliPlus/grpc/bilibili/community/service/dm/v1.pb.dart';
import 'package:PiliPlus/pages/danmaku/mask/parser.dart';
import 'package:PiliPlus/rust_core/pili_core_lib.dart';
import 'package:PiliPlus/utils/danmaku_merge/models.dart';
import 'package:PiliPlus/utils/danmaku_merge/pinyin_encoder.dart';
import 'package:characters/characters.dart';
import 'package:ffi/ffi.dart' show Utf8, StringUtf8Pointer, calloc;
import 'package:flutter/foundation.dart' show debugPrint, kDebugMode;

typedef _ParseWebMaskNative =
    ffi.Pointer<Utf8> Function(
      ffi.Pointer<ffi.Uint8> dataPtr,
      ffi.Size dataLen,
    );
typedef _ParseWebMaskDart =
    ffi.Pointer<Utf8> Function(
      ffi.Pointer<ffi.Uint8> dataPtr,
      int dataLen,
    );

typedef _InitPinyinNative = ffi.Int32 Function(ffi.Pointer<Utf8> dictUtf8);
typedef _InitPinyinDart = int Function(ffi.Pointer<Utf8> dictUtf8);

typedef _MergeSubmitNative = ffi.Uint64 Function(ffi.Pointer<Utf8> reqJson);
typedef _MergeSubmitDart = int Function(ffi.Pointer<Utf8> reqJson);

typedef _MergePollNative = ffi.Pointer<Utf8> Function(ffi.Uint64 jobId);
typedef _MergePollDart = ffi.Pointer<Utf8> Function(int jobId);

typedef _MergeCancelNative = ffi.Void Function(ffi.Uint64 jobId);
typedef _MergeCancelDart = void Function(int jobId);

typedef _DensityNative =
    ffi.Pointer<Utf8> Function(
      ffi.Pointer<ffi.Int32> progressPtr,
      ffi.Pointer<ffi.Uint32> textLensPtr,
      ffi.Pointer<ffi.Int32> fontSizesPtr,
      ffi.Size count,
      ffi.Int32 durationMs,
    );
typedef _DensityDart =
    ffi.Pointer<Utf8> Function(
      ffi.Pointer<ffi.Int32> progressPtr,
      ffi.Pointer<ffi.Uint32> textLensPtr,
      ffi.Pointer<ffi.Int32> fontSizesPtr,
      int count,
      int durationMs,
    );

/// Windows FFI bridge for Rust Danmaku engines:
/// 1. Portrait WebMask binary/GZip/SVG parser
/// 2. Pakku-style danmaku smart clustering (offloaded to Rust threadpool)
/// 3. Gaussian-smoothed high-energy danmaku density curve
abstract final class RustDanmakuEngine {
  static _ParseWebMaskDart? _parseWebMask;
  static _InitPinyinDart? _initPinyin;
  static _MergeSubmitDart? _mergeSubmit;
  static _MergePollDart? _mergePoll;
  static _MergeCancelDart? _mergeCancel;
  static _DensityDart? _density;

  static bool _bound = false;
  static bool _pinyinLoaded = false;
  static Future<void>? _pinyinLoading;

  static bool get isSupported => Platform.isWindows;

  static bool get isAvailable => _ensureBound();

  static bool _ensureBound() {
    if (!isSupported) return false;
    if (_bound) return _parseWebMask != null;
    _bound = true;

    final lib = PiliCoreLib.open();
    if (lib == null) return false;
    try {
      _parseWebMask = lib
          .lookupFunction<_ParseWebMaskNative, _ParseWebMaskDart>(
            'pili_core_parse_webmask_segment',
          );
      _initPinyin = lib.lookupFunction<_InitPinyinNative, _InitPinyinDart>(
        'pili_core_danmaku_init_pinyin',
      );
      _mergeSubmit = lib.lookupFunction<_MergeSubmitNative, _MergeSubmitDart>(
        'pili_core_danmaku_merge_submit',
      );
      _mergePoll = lib.lookupFunction<_MergePollNative, _MergePollDart>(
        'pili_core_danmaku_merge_poll',
      );
      _mergeCancel = lib.lookupFunction<_MergeCancelNative, _MergeCancelDart>(
        'pili_core_danmaku_merge_cancel',
      );
      _density = lib.lookupFunction<_DensityNative, _DensityDart>(
        'pili_core_danmaku_density',
      );
      return true;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('RustDanmakuEngine bind failed: $e');
      }
      _parseWebMask = null;
      return false;
    }
  }

  /// Parse a compressed WebMask segment in a background isolate via Rust FFI.
  /// Returns `null` if Rust core is unavailable so caller can fall back to Dart.
  static Future<WebMaskSegmentData?> parseWebMaskSegmentAsync(
    Uint8List compressed,
  ) async {
    if (!isSupported || !isAvailable) return null;
    return Isolate.run(() => _parseWebMaskSegmentSync(compressed));
  }

  static WebMaskSegmentData? _parseWebMaskSegmentSync(Uint8List compressed) {
    if (!_ensureBound() || _parseWebMask == null || compressed.isEmpty) {
      return null;
    }
    final dataPtr = calloc<ffi.Uint8>(compressed.length);
    try {
      dataPtr.asTypedList(compressed.length).setAll(0, compressed);
      final raw = PiliCoreLib.consumeCString(
        _parseWebMask!(dataPtr, compressed.length),
      );
      if (raw == null || raw.isEmpty) return null;
      final map = jsonDecode(raw);
      if (map is! Map<String, dynamic>) return null;
      if (map['ok'] != true) {
        throw FormatException(
          map['error'] as String? ?? 'Invalid webmask segment',
        );
      }
      final rawFrames = map['frames'] as List<dynamic>?;
      if (rawFrames == null || rawFrames.isEmpty) {
        throw const FormatException('Empty webmask segment');
      }
      final frames = <WebMaskFrameData>[];
      for (final item in rawFrames) {
        final f = item as Map<String, dynamic>;
        final timeMs = (f['t'] as num).toInt();
        final vb = f['v'] as List<dynamic>?;
        final rawPaths = f['p'] as List<dynamic>?;
        if (vb == null || rawPaths == null) {
          frames.add(WebMaskFrameData.invalid(timeMs));
          continue;
        }
        final viewBox = List<double>.unmodifiable(
          vb.map((e) => (e as num).toDouble()),
        );
        final paths = List<WebMaskPathData>.unmodifiable(
          rawPaths.map((p) {
            final pm = p as Map<String, dynamic>;
            final mat = (pm['m'] as List<dynamic>)
                .map((e) => (e as num).toDouble())
                .toList(growable: false);
            return WebMaskPathData(
              data: pm['d'] as String,
              transform: List<double>.unmodifiable(mat),
            );
          }),
        );
        frames.add(
          WebMaskFrameData(timeMs: timeMs, viewBox: viewBox, paths: paths),
        );
      }
      return WebMaskSegmentData(List<WebMaskFrameData>.unmodifiable(frames));
    } finally {
      calloc.free(dataPtr);
    }
  }

  static Future<void> ensurePinyinLoaded(
    Future<String> Function(String path) dictionaryLoader,
  ) async {
    if (_pinyinLoaded || !_ensureBound() || _initPinyin == null) return;
    final pending = _pinyinLoading;
    if (pending != null) {
      await pending;
      return;
    }
    final future = () async {
      final dictContent = await dictionaryLoader(
        DanmakuPinyinEncoder.assetPath,
      );
      final ptr = dictContent.toNativeUtf8();
      try {
        final loaded = _initPinyin!(ptr);
        if (loaded > 0) {
          _pinyinLoaded = true;
          if (kDebugMode) {
            debugPrint(
              '[RustDanmakuEngine] loaded $loaded pinyin entries into pili_core',
            );
          }
        }
      } finally {
        calloc.free(ptr);
      }
    }();
    _pinyinLoading = future;
    try {
      await future;
    } finally {
      if (identical(_pinyinLoading, future)) {
        _pinyinLoading = null;
      }
    }
  }

  /// Offload Pakku-style danmaku segment clustering to Rust's native worker threadpool.
  /// Preserves 100% of original Protobuf fields on [DanmakuElem].
  static Future<List<DanmakuElem>?> mergeSegmentAsync({
    required DanmakuMergeConfig config,
    required List<DanmakuElem> currentSegment,
    required List<DanmakuElem> nextSegmentPrefix,
    required Future<String> Function(String path) dictionaryLoader,
  }) async {
    final res = await mergeSegmentWithCutoffAsync(
      config: config,
      currentSegment: currentSegment,
      nextSegmentPrefix: nextSegmentPrefix,
      dictionaryLoader: dictionaryLoader,
    );
    return res?.merged;
  }

  /// Two-phase variant supporting [cutoffProgress] (PiliNara 2.2.2+):
  /// clusters whose root progress >= [cutoffProgress] are deferred into
  /// `deferredTail` for boundary re-merging once the next segment arrives.
  static Future<({List<DanmakuElem> merged, List<DanmakuElem> deferredTail})?>
  mergeSegmentWithCutoffAsync({
    required DanmakuMergeConfig config,
    required List<DanmakuElem> currentSegment,
    required List<DanmakuElem> nextSegmentPrefix,
    int? cutoffProgress,
    required Future<String> Function(String path) dictionaryLoader,
  }) async {
    if (!config.enabled || currentSegment.isEmpty) {
      return (merged: currentSegment, deferredTail: const <DanmakuElem>[]);
    }
    if (!_ensureBound() || _mergeSubmit == null || _mergePoll == null) {
      return null;
    }
    if (config.usePinyin && config.maxDistance > 0 && !_pinyinLoaded) {
      await ensurePinyinLoaded(dictionaryLoader);
    }

    final reqPayload = <String, dynamic>{
      'config': <String, dynamic>{
        'enabled': config.enabled,
        'window_ms': config.windowMs,
        'max_distance': config.maxDistance,
        'max_cosine': config.maxCosine,
        'representative_percent': config.representativePercent,
        'use_pinyin': config.usePinyin,
        'cross_mode': config.crossMode,
        'skip_subtitle': config.skipSubtitle,
        'skip_advanced': config.skipAdvanced,
        'skip_bottom': config.skipBottom,
      },
      if (cutoffProgress != null) 'cutoff_progress': cutoffProgress,
      'current': [
        for (var i = 0; i < currentSegment.length; i++)
          <String, dynamic>{
            'i': i,
            'p': currentSegment[i].progress,
            'm': currentSegment[i].mode,
            'pl': currentSegment[i].pool,
            's': currentSegment[i].isSelf,
            'c': currentSegment[i].content,
          },
      ],
      'next': [
        for (var i = 0; i < nextSegmentPrefix.length; i++)
          <String, dynamic>{
            'i': i,
            'p': nextSegmentPrefix[i].progress,
            'm': nextSegmentPrefix[i].mode,
            'pl': nextSegmentPrefix[i].pool,
            's': nextSegmentPrefix[i].isSelf,
            'c': nextSegmentPrefix[i].content,
          },
      ],
    };

    final reqPtr = jsonEncode(reqPayload).toNativeUtf8();
    int jobId = 0;
    try {
      jobId = _mergeSubmit!(reqPtr);
    } finally {
      calloc.free(reqPtr);
    }
    if (jobId <= 0) return null;

    try {
      String? rawResp;
      for (var tries = 0; tries < 2500; tries++) {
        rawResp = PiliCoreLib.consumeCString(_mergePoll!(jobId));
        if (rawResp != null) break;
        await Future<void>.delayed(const Duration(milliseconds: 6));
      }
      if (rawResp == null) {
        _mergeCancel?.call(jobId);
        return null;
      }

      final decoded = jsonDecode(rawResp);
      if (decoded is! Map<String, dynamic> || decoded['ok'] != true) {
        return null;
      }
      final items = decoded['items'] as List<dynamic>?;
      if (items == null) return null;

      final curLen = currentSegment.length;
      final output = <DanmakuElem>[];
      for (final rawItem in items) {
        final m = rawItem as Map<String, dynamic>;
        final src = (m['src'] as num).toInt();
        final count = (m['n'] as num).toInt();
        final chosenContent = m['c'] as String?;
        final sourceElem = src < curLen
            ? currentSegment[src]
            : nextSegmentPrefix[src - curLen];
        if (count <= 1 && chosenContent == null) {
          output.add(sourceElem);
        } else {
          final rep = sourceElem.deepCopy()..count = count;
          if (chosenContent != null) {
            rep.content = chosenContent;
          }
          output.add(rep);
        }
      }

      final rawTail = decoded['tail'] as List<dynamic>?;
      final deferredTail = rawTail == null || rawTail.isEmpty
          ? const <DanmakuElem>[]
          : [
              for (final idx in rawTail)
                if ((idx as num).toInt() >= 0 && idx.toInt() < curLen)
                  currentSegment[idx.toInt()],
            ];
      return (merged: output, deferredTail: deferredTail);
    } catch (e) {
      _mergeCancel?.call(jobId);
      if (kDebugMode) {
        debugPrint('[RustDanmakuEngine] mergeSegmentWithCutoffAsync failed: $e');
      }
      return null;
    }
  }

  /// Compute Gaussian-smoothed danmaku density trend in native Rust.
  /// Returns `null` if unavailable or empty so caller can fall back to Dart.
  static List<double>? computeDensityTrend(
    List<DanmakuElem> validElems,
    int durationMs,
  ) {
    if (validElems.isEmpty ||
        durationMs <= 0 ||
        !_ensureBound() ||
        _density == null) {
      return null;
    }
    final n = validElems.length;
    final pPtr = calloc<ffi.Int32>(n);
    final tlPtr = calloc<ffi.Uint32>(n);
    final fsPtr = calloc<ffi.Int32>(n);
    try {
      final pList = pPtr.asTypedList(n);
      final tlList = tlPtr.asTypedList(n);
      final fsList = fsPtr.asTypedList(n);
      for (var i = 0; i < n; i++) {
        final e = validElems[i];
        pList[i] = e.progress;
        tlList[i] = e.content.characters.length;
        fsList[i] = e.fontsize;
      }
      final raw = PiliCoreLib.consumeCString(
        _density!(pPtr, tlPtr, fsPtr, n, durationMs),
      );
      if (raw == null || raw.isEmpty) return null;
      final list = jsonDecode(raw);
      if (list is List<dynamic> && list.isNotEmpty) {
        return list.map((v) => (v as num).toDouble()).toList(growable: false);
      }
      return null;
    } catch (e) {
      if (kDebugMode) {
        debugPrint('[RustDanmakuEngine] computeDensityTrend failed: $e');
      }
      return null;
    } finally {
      calloc
        ..free(pPtr)
        ..free(tlPtr)
        ..free(fsPtr);
    }
  }
}
