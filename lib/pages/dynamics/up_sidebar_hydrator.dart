import 'dart:async';

import 'package:PiliPlus/http/dynamics.dart';
import 'package:PiliPlus/http/loading_state.dart';
import 'package:PiliPlus/models/dynamics/result.dart';
import 'package:PiliPlus/models/dynamics/up.dart';
import 'package:PiliPlus/utils/accounts.dart';
import 'package:PiliPlus/utils/storage_pref.dart';
import 'package:get/get.dart';

class _DynamicAuthorActivity {
  _DynamicAuthorActivity({
    required this.mid,
    required this.uname,
    this.face,
    required this.lastActiveTs,
  });

  final int mid;
  String uname;
  String? face;
  int lastActiveTs;
}

/// BiliPai-inspired multi-source UP sidebar store:
/// merges full followings (default order, no 250-cap attention limit),
/// portal/uplist red dots across all pages, live users, and active authors
/// observed directly in the loaded dynamic timeline.
/// Supports instant pin persistence and search-triggered hydration.
class DynamicUpSidebarStore {
  static const Duration _followingsCacheTtl = Duration(minutes: 5);
  static const int _followingsPageSize = 50;
  static const int _maxFollowingsPages = 60;
  static const int _maxUplistPages = 20;

  int _generation = 0;
  LiveUsers? _portalLiveUsers;
  final Set<int> _liveMids = <int>{};
  final Map<int, UpItem> _portalUsers = <int, UpItem>{};
  final Map<int, int> _portalOrder = <int, int>{};
  final Map<int, bool> _redDotMap = <int, bool>{};
  final List<UpItem> _allFollowings = <UpItem>[];
  final Map<int, _DynamicAuthorActivity> _dynamicAuthors =
      <int, _DynamicAuthorActivity>{};
  DateTime? _followingsLoadedAt;
  bool _followingsFullyLoaded = false;
  int? _reportedFollowingsTotal;

  late final RxList<int> pinnedMids = Pref.dynamicsPinnedMids.obs;
  final RxBool isHydratingAllUps = false.obs;

  int get generation => _generation;
  int? get reportedFollowingsTotal => _reportedFollowingsTotal;
  bool get hasFollowingsCache => _allFollowings.isNotEmpty;
  bool get followingsFullyLoaded => _followingsFullyLoaded;
  bool isPinned(int mid) => pinnedMids.contains(mid);
  bool isLiveUp(int mid) => _liveMids.contains(mid);

  bool get isFollowingsStale =>
      _followingsLoadedAt == null ||
      DateTime.now().difference(_followingsLoadedAt!) >= _followingsCacheTtl;

  int nextGeneration() => ++_generation;

  void cancelPending() {
    _generation++;
    isHydratingAllUps.value = false;
  }

  void resetAll() {
    _generation++;
    _portalLiveUsers = null;
    _liveMids.clear();
    _portalUsers.clear();
    _portalOrder.clear();
    _redDotMap.clear();
    _allFollowings.clear();
    _dynamicAuthors.clear();
    _followingsLoadedAt = null;
    _followingsFullyLoaded = false;
    _reportedFollowingsTotal = null;
    isHydratingAllUps.value = false;
  }

  bool markRead(int mid) {
    if (mid <= 0) return false;
    if (_redDotMap[mid] == true) {
      _redDotMap[mid] = false;
      _portalUsers[mid]?.hasUpdate = false;
      return true;
    }
    return false;
  }

  bool togglePin(int mid) {
    if (mid <= 0 || mid == Accounts.main.mid) return false;
    final bool nowPinned;
    if (pinnedMids.contains(mid)) {
      pinnedMids.remove(mid);
      nowPinned = false;
    } else {
      pinnedMids.insert(0, mid);
      nowPinned = true;
    }
    Pref.dynamicsPinnedMids = pinnedMids;
    return nowPinned;
  }

  void absorbPortalResponse(
    FollowUpModel res, {
    required bool isRefresh,
    required int currentMid,
  }) {
    if (isRefresh) {
      _portalLiveUsers = res.liveUsers;
      _portalUsers.clear();
      _portalOrder.clear();
      _redDotMap.clear();
    }
    if (res.upList case final upList?) {
      for (final item in upList) {
        _mergePortalItem(item, currentMid: currentMid);
      }
    }
  }

  bool absorbDynamicAuthors(List<DynamicItemModel>? items) {
    if (items == null || items.isEmpty) return false;
    final selfMid = Accounts.main.mid;
    var changed = false;
    for (final item in items) {
      final author = item.modules.moduleAuthor;
      if (author == null) continue;
      final mid = author.mid;
      if (mid == null || mid <= 0 || mid == selfMid) continue;
      final authorType = author.type;
      if (authorType == 'AUTHOR_TYPE_PGC' ||
          authorType == 'AUTHOR_TYPE_UGC_SEASON') {
        continue;
      }
      final name = author.name?.trim();
      if (name == null || name.isEmpty) continue;
      final face = author.face;
      final pubTs = author.pubTs ?? 0;

      final existing = _dynamicAuthors[mid];
      if (existing == null) {
        _dynamicAuthors[mid] = _DynamicAuthorActivity(
          mid: mid,
          uname: name,
          face: face,
          lastActiveTs: pubTs,
        );
        changed = true;
      } else {
        if (pubTs > existing.lastActiveTs) {
          existing.lastActiveTs = pubTs;
          changed = true;
        }
        if ((existing.face == null || existing.face!.isEmpty) &&
            face != null &&
            face.isNotEmpty) {
          existing.face = face;
          changed = true;
        }
        if (existing.uname.isEmpty && name.isNotEmpty) {
          existing.uname = name;
          changed = true;
        }
      }
    }
    return changed;
  }

  void _mergePortalItem(UpItem item, {required int currentMid}) {
    final mid = item.mid;
    if (mid <= 0) return;
    _portalOrder.putIfAbsent(mid, () => _portalOrder.length);
    final existing = _portalUsers[mid];
    if (existing == null) {
      _portalUsers[mid] = UpItem(
        mid: mid,
        uname: item.uname,
        face: item.face,
        hasUpdate: item.hasUpdate,
      );
    } else {
      if ((existing.face == null || existing.face!.isEmpty) &&
          item.face != null &&
          item.face!.isNotEmpty) {
        existing.face = item.face;
      }
      if ((existing.uname == null || existing.uname!.isEmpty) &&
          item.uname != null &&
          item.uname!.isNotEmpty) {
        existing.uname = item.uname;
      }
      if (item.hasUpdate == true) {
        existing.hasUpdate = true;
      }
    }
    if (item.hasUpdate == true && mid != currentMid) {
      _redDotMap[mid] = true;
    } else {
      _redDotMap.putIfAbsent(mid, () => false);
    }
  }

  FollowUpModel buildMergedModel({
    required bool showAllUp,
    bool? hasMore,
    String? offset,
  }) {
    final selfMid = Accounts.main.mid;
    final mergedMap = <int, UpItem>{};
    final followingOrder = <int, int>{};

    if (showAllUp) {
      for (var i = 0; i < _allFollowings.length; i++) {
        final item = _allFollowings[i];
        if (item.mid <= 0 || item.mid == selfMid) continue;
        followingOrder.putIfAbsent(item.mid, () => i);
        mergedMap[item.mid] = UpItem(
          mid: item.mid,
          uname: item.uname,
          face: item.face,
          hasUpdate: _redDotMap[item.mid] ?? false,
        );
      }
    }

    for (final entry in _portalUsers.entries) {
      final mid = entry.key;
      if (mid <= 0 || mid == selfMid) continue;
      final item = entry.value;
      final hasUpdate = _redDotMap[mid] ?? (item.hasUpdate ?? false);
      final existing = mergedMap[mid];
      if (existing == null) {
        mergedMap[mid] = UpItem(
          mid: mid,
          uname: item.uname,
          face: item.face,
          hasUpdate: hasUpdate,
        );
      } else {
        if ((existing.face == null || existing.face!.isEmpty) &&
            item.face != null &&
            item.face!.isNotEmpty) {
          existing.face = item.face;
        }
        if ((existing.uname == null || existing.uname!.isEmpty) &&
            item.uname != null &&
            item.uname!.isNotEmpty) {
          existing.uname = item.uname;
        }
        existing.hasUpdate = hasUpdate;
      }
    }

    _liveMids.clear();
    final liveItems = _portalLiveUsers?.items;
    if (liveItems != null) {
      for (final live in liveItems) {
        if (live.mid <= 0 || live.mid == selfMid) continue;
        _liveMids.add(live.mid);
        if (showAllUp) {
          final existing = mergedMap[live.mid];
          if (existing == null) {
            mergedMap[live.mid] = UpItem(
              mid: live.mid,
              uname: live.uname,
              face: live.face,
              hasUpdate: _redDotMap[live.mid] ?? false,
            );
          } else {
            if ((existing.face == null || existing.face!.isEmpty) &&
                live.face != null &&
                live.face!.isNotEmpty) {
              existing.face = live.face;
            }
            if ((existing.uname == null || existing.uname!.isEmpty) &&
                live.uname != null &&
                live.uname!.isNotEmpty) {
              existing.uname = live.uname;
            }
          }
        }
      }
    }

    if (showAllUp) {
      for (final entry in _dynamicAuthors.entries) {
        final mid = entry.key;
        if (mid <= 0 || mid == selfMid) continue;
        final author = entry.value;
        final existing = mergedMap[mid];
        if (existing == null) {
          mergedMap[mid] = UpItem(
            mid: mid,
            uname: author.uname,
            face: author.face,
            hasUpdate: _redDotMap[mid] ?? false,
          );
        } else {
          if ((existing.face == null || existing.face!.isEmpty) &&
              author.face != null &&
              author.face!.isNotEmpty) {
            existing.face = author.face;
          }
          if ((existing.uname == null || existing.uname!.isEmpty) &&
              author.uname.isNotEmpty) {
            existing.uname = author.uname;
          }
        }
      }
    }

    final pinIndex = <int, int>{};
    for (var i = 0; i < pinnedMids.length; i++) {
      pinIndex[pinnedMids[i]] = i;
    }

    final sorted = mergedMap.values.toList();
    sorted.sort((a, b) {
      final pinA = pinIndex[a.mid];
      final pinB = pinIndex[b.mid];
      if (pinA != null || pinB != null) {
        if (pinA == null) return 1;
        if (pinB == null) return -1;
        return pinA.compareTo(pinB);
      }

      if (showAllUp) {
        final liveA = _liveMids.contains(a.mid);
        final liveB = _liveMids.contains(b.mid);
        if (liveA != liveB) return liveA ? -1 : 1;
      }

      final dotA = a.hasUpdate == true;
      final dotB = b.hasUpdate == true;
      if (dotA != dotB) return dotA ? -1 : 1;

      if (showAllUp) {
        final tsA = _dynamicAuthors[a.mid]?.lastActiveTs ?? 0;
        final tsB = _dynamicAuthors[b.mid]?.lastActiveTs ?? 0;
        if (tsA != tsB) return tsB.compareTo(tsA);
      }

      final portalA = _portalOrder[a.mid];
      final portalB = _portalOrder[b.mid];
      if (portalA != null || portalB != null) {
        if (portalA == null) return 1;
        if (portalB == null) return -1;
        return portalA.compareTo(portalB);
      }

      final followA = followingOrder[a.mid] ?? 0x3fffffff;
      final followB = followingOrder[b.mid] ?? 0x3fffffff;
      if (followA != followB) return followA.compareTo(followB);

      return (a.uname ?? '').compareTo(b.uname ?? '');
    });

    return FollowUpModel(
      liveUsers: _portalLiveUsers,
      upList: sorted,
      hasMore: hasMore,
      offset: offset,
    );
  }

  Future<void> hydrateAll({
    required int gen,
    required String? initialOffset,
    required bool initialHasMore,
    required bool forceFollowings,
    required bool Function() isCancelled,
    required int Function() getCurrentMid,
    required void Function() onUpdated,
  }) async {
    if (!Accounts.main.isLogin || Accounts.main.mid <= 0) return;
    bool aborted() => isCancelled() || gen != _generation;
    isHydratingAllUps.value = true;
    try {
      // 1. Collect all remaining red-dot pages from /uplist.
      if (initialHasMore && initialOffset != null && initialOffset.isNotEmpty) {
        String? offset = initialOffset;
        final seenOffsets = <String>{};
        for (var p = 0; p < _maxUplistPages; p++) {
          if (aborted()) return;
          if (offset == null || offset.isEmpty || !seenOffsets.add(offset)) {
            break;
          }
          final res = await DynamicsHttp.dynUpList(offset);
          if (aborted()) return;
          if (res case Success(:final response)) {
            final items = response.upList;
            var madeProgress = false;
            if (items != null && items.isNotEmpty) {
              final curMid = getCurrentMid();
              for (final item in items) {
                if (item.mid <= 0) continue;
                if (!_portalUsers.containsKey(item.mid)) {
                  madeProgress = true;
                }
                _mergePortalItem(item, currentMid: curMid);
              }
            }
            onUpdated();
            if (response.hasMore != true || !madeProgress) break;
            offset = response.offset;
          } else {
            break;
          }
        }
      }

      if (aborted()) return;

      // 2. Paginate complete followings in default order (no 250-cap attention limit).
      final myMid = Accounts.main.mid;
      if (!forceFollowings &&
          _followingsFullyLoaded &&
          _allFollowings.isNotEmpty) {
        final p1 = await DynamicsHttp.followings(
          vmid: myMid,
          pn: 1,
          ps: _followingsPageSize,
          orderType: '',
        );
        if (aborted()) return;
        if (p1 case Success(:final response)) {
          if (response.total != null && response.total! > 0) {
            _reportedFollowingsTotal = response.total;
          }
          final items = response.upList;
          if (items != null && items.isNotEmpty) {
            final existingMids = _allFollowings.map((e) => e.mid).toSet();
            final newlyFollowed = items
                .where((e) => e.mid > 0 && !existingMids.contains(e.mid))
                .toList();
            if (newlyFollowed.isNotEmpty) {
              _allFollowings.insertAll(0, newlyFollowed);
              onUpdated();
            }
          }
        }
        return;
      }

      final isColdStart = _allFollowings.isEmpty;
      final fetched = <UpItem>[];
      final seenMids = <int>{};
      int? reportedTotal;
      bool reachedEnd = false;

      for (var pn = 1; pn <= _maxFollowingsPages; pn++) {
        if (aborted()) return;
        final res = await DynamicsHttp.followings(
          vmid: myMid,
          pn: pn,
          ps: _followingsPageSize,
          orderType: '',
        );
        if (aborted()) return;
        if (res case Success(:final response)) {
          if (response.total != null && response.total! > 0) {
            reportedTotal = response.total;
            _reportedFollowingsTotal = reportedTotal;
          }
          final items = response.upList;
          if (items == null || items.isEmpty) {
            reachedEnd = true;
            break;
          }
          var pageAdded = 0;
          for (final item in items) {
            if (item.mid > 0 && seenMids.add(item.mid)) {
              fetched.add(item);
              pageAdded++;
            }
          }
          if (isColdStart && (pn <= 2 || pn % 2 == 0)) {
            _allFollowings
              ..clear()
              ..addAll(fetched);
            onUpdated();
          }
          if (items.length < _followingsPageSize ||
              pageAdded == 0 ||
              (reportedTotal != null && fetched.length >= reportedTotal)) {
            reachedEnd = true;
            break;
          }
          await Future<void>.delayed(const Duration(milliseconds: 60));
        } else {
          break;
        }
      }

      if (aborted()) return;
      if (reachedEnd) {
        _allFollowings
          ..clear()
          ..addAll(fetched);
        _followingsFullyLoaded = true;
        _followingsLoadedAt = DateTime.now();
        onUpdated();
      } else if (fetched.isNotEmpty &&
          (isColdStart || fetched.length >= _allFollowings.length)) {
        _allFollowings
          ..clear()
          ..addAll(fetched);
        _followingsFullyLoaded = false;
        onUpdated();
      }
    } finally {
      if (!isCancelled() && gen == _generation) {
        isHydratingAllUps.value = false;
      }
    }
  }
}
