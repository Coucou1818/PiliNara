import 'package:PiliPlus/common/widgets/image/network_img_layer.dart';
import 'package:PiliPlus/models/dynamics/up.dart';
import 'package:PiliPlus/pages/dynamics/controller.dart';
import 'package:PiliPlus/utils/global_data.dart';
import 'package:flutter_smart_dialog/flutter_smart_dialog.dart';
import 'package:get/get.dart';
import 'package:material_ui/material_ui.dart';

void showUpSearchDialog(
  BuildContext context, {
  required DynamicsController controller,
  required ValueChanged<UpItem> onSelectUp,
}) {
  showDialog<void>(
    context: context,
    builder: (_) => _UpSearchDialog(
      controller: controller,
      onSelectUp: onSelectUp,
    ),
  );
}

void showUpActionDialog(
  BuildContext context, {
  required DynamicsController controller,
  required UpItem item,
  required bool isLive,
  required ValueChanged<UpItem> onSelectUp,
}) {
  final displayName = remarkedName(item.mid, item.uname ?? 'UID:${item.mid}');
  final pinned = controller.isPinned(item.mid);
  showDialog<void>(
    context: context,
    builder: (dialogContext) => SimpleDialog(
      clipBehavior: Clip.hardEdge,
      title: Text(
        displayName,
        maxLines: 1,
        overflow: TextOverflow.ellipsis,
        style: const TextStyle(fontSize: 16),
      ),
      contentPadding: const EdgeInsets.only(top: 4, bottom: 10),
      children: [
        if (isLive)
          ListTile(
            dense: true,
            leading: const Icon(Icons.motion_photos_on_outlined),
            title: const Text('查看 TA 的动态'),
            onTap: () {
              Navigator.pop(dialogContext);
              onSelectUp(item);
            },
          ),
        ListTile(
          dense: true,
          leading: Icon(pinned ? Icons.push_pin : Icons.push_pin_outlined),
          title: Text(pinned ? '取消置顶' : '置顶到最前'),
          onTap: () {
            Navigator.pop(dialogContext);
            final nowPinned = controller.togglePinUp(item.mid);
            SmartDialog.showToast(
              nowPinned ? '已置顶 $displayName' : '已取消置顶 $displayName',
            );
          },
        ),
        ListTile(
          dense: true,
          leading: const Icon(Icons.person_outline),
          title: const Text('查看 TA 的空间'),
          onTap: () {
            Navigator.pop(dialogContext);
            Get.toNamed('/member?mid=${item.mid}');
          },
        ),
      ],
    ),
  );
}

enum _UpSearchFilter { all, unread, pinned }

class _UpSearchDialog extends StatefulWidget {
  const _UpSearchDialog({
    required this.controller,
    required this.onSelectUp,
  });

  final DynamicsController controller;
  final ValueChanged<UpItem> onSelectUp;

  @override
  State<_UpSearchDialog> createState() => _UpSearchDialogState();
}

class _UpSearchDialogState extends State<_UpSearchDialog> {
  final TextEditingController _searchController = TextEditingController();
  String _query = '';
  _UpSearchFilter _filter = _UpSearchFilter.all;

  @override
  void initState() {
    super.initState();
    widget.controller.ensureAllFollowingsHydrated();
  }

  @override
  void dispose() {
    _searchController.dispose();
    super.dispose();
  }

  Widget _buildFilterChip(
    ColorScheme colorScheme, {
    required _UpSearchFilter value,
    required String label,
  }) {
    final selected = _filter == value;
    return InkWell(
      borderRadius: const BorderRadius.all(Radius.circular(14)),
      onTap: () => setState(() => _filter = value),
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 4),
        decoration: BoxDecoration(
          borderRadius: const BorderRadius.all(Radius.circular(14)),
          color: selected
              ? colorScheme.secondaryContainer
              : colorScheme.surfaceContainerHighest.withValues(alpha: 0.45),
        ),
        child: Text(
          label,
          style: TextStyle(
            fontSize: 12,
            color: selected
                ? colorScheme.onSecondaryContainer
                : colorScheme.onSurfaceVariant,
          ),
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final colorScheme = ColorScheme.of(context);
    final textTheme = TextTheme.of(context);
    return AlertDialog(
      clipBehavior: Clip.hardEdge,
      constraints: const BoxConstraints(maxWidth: 420),
      titlePadding: const EdgeInsets.fromLTRB(20, 18, 16, 8),
      contentPadding: const EdgeInsets.fromLTRB(16, 4, 16, 8),
      title: Obx(() {
        final upList =
            widget.controller.loadingState.value.dataOrNull?.upList ??
            const <UpItem>[];
        final hydrating = widget.controller.isHydratingAllUps.value;
        final total = widget.controller.reportedFollowingsTotal;
        final countLabel = hydrating && total != null && total > upList.length
            ? '${upList.length}/$total'
            : '${upList.length} 位';
        return Row(
          children: [
            const Expanded(
              child: Text(
                '搜索关注的 UP 主',
                style: TextStyle(fontSize: 17),
              ),
            ),
            if (hydrating)
              const Padding(
                padding: EdgeInsets.only(right: 8),
                child: SizedBox(
                  width: 14,
                  height: 14,
                  child: CircularProgressIndicator(strokeWidth: 2),
                ),
              ),
            Text(
              countLabel,
              style: textTheme.bodySmall?.copyWith(
                color: colorScheme.onSurfaceVariant,
              ),
            ),
          ],
        );
      }),
      content: SizedBox(
        width: 380,
        height: 430,
        child: Column(
          children: [
            TextField(
              controller: _searchController,
              autofocus: true,
              decoration: InputDecoration(
                isDense: true,
                hintText: '输入 UP 昵称、备注或 UID',
                prefixIcon: const Icon(Icons.search, size: 20),
                suffixIcon: _query.isNotEmpty
                    ? IconButton(
                        icon: const Icon(Icons.clear, size: 18),
                        onPressed: () {
                          _searchController.clear();
                          setState(() => _query = '');
                        },
                      )
                    : null,
                border: const OutlineInputBorder(),
              ),
              onChanged: (value) => setState(() => _query = value.trim()),
            ),
            const SizedBox(height: 8),
            Expanded(
              child: Obx(() {
                final upList =
                    widget.controller.loadingState.value.dataOrNull?.upList ??
                    const <UpItem>[];
                final pinnedSet = widget.controller.pinnedMids.toSet();
                final unreadCount =
                    upList.where((e) => e.hasUpdate == true).length;
                final pinnedCount =
                    upList.where((e) => pinnedSet.contains(e.mid)).length;
                final q = _query.toLowerCase();

                final filtered = upList.where((item) {
                  if (_filter == _UpSearchFilter.unread &&
                      item.hasUpdate != true) {
                    return false;
                  }
                  if (_filter == _UpSearchFilter.pinned &&
                      !pinnedSet.contains(item.mid)) {
                    return false;
                  }
                  if (q.isEmpty) return true;
                  final rawName = (item.uname ?? '').toLowerCase();
                  final remark = (remarkOf(item.mid) ?? '').toLowerCase();
                  final displayed = remarkedName(
                    item.mid,
                    item.uname ?? '',
                  ).toLowerCase();
                  return rawName.contains(q) ||
                      displayed.contains(q) ||
                      remark.contains(q) ||
                      item.mid.toString().contains(q);
                }).toList();

                return Column(
                  children: [
                    Align(
                      alignment: Alignment.centerLeft,
                      child: Wrap(
                        spacing: 6,
                        runSpacing: 6,
                        children: [
                          _buildFilterChip(
                            colorScheme,
                            value: _UpSearchFilter.all,
                            label: '全部 (${upList.length})',
                          ),
                          _buildFilterChip(
                            colorScheme,
                            value: _UpSearchFilter.unread,
                            label: '有更新 ($unreadCount)',
                          ),
                          _buildFilterChip(
                            colorScheme,
                            value: _UpSearchFilter.pinned,
                            label: '已置顶 ($pinnedCount)',
                          ),
                        ],
                      ),
                    ),
                    const SizedBox(height: 6),
                    Expanded(
                      child: filtered.isEmpty
                          ? Center(
                              child: Text(
                                _query.isEmpty ? '暂无符合条件的 UP 主' : '未找到匹配的 UP 主',
                                style: TextStyle(color: colorScheme.outline),
                              ),
                            )
                          : ListView.builder(
                              itemCount: filtered.length,
                              itemBuilder: (context, index) {
                                final item = filtered[index];
                                final rawName = item.uname ?? '';
                                final displayName = remarkedName(
                                  item.mid,
                                  rawName,
                                );
                                final isPinned = pinnedSet.contains(item.mid);
                                final isLive = widget.controller.isLiveUp(
                                  item.mid,
                                );
                                final hasUpdate = item.hasUpdate == true;
                                final tags = <String>[
                                  if (isLive) '直播中',
                                  if (hasUpdate) '有新动态',
                                  if (displayName != rawName &&
                                      rawName.isNotEmpty)
                                    rawName,
                                ];
                                return ListTile(
                                  dense: true,
                                  contentPadding: const EdgeInsets.symmetric(
                                    horizontal: 4,
                                  ),
                                  leading: Stack(
                                    clipBehavior: Clip.none,
                                    children: [
                                      NetworkImgLayer(
                                        width: 34,
                                        height: 34,
                                        src: item.face,
                                        type: .avatar,
                                      ),
                                      if (hasUpdate)
                                        Positioned(
                                          top: 0,
                                          right: 0,
                                          child: Badge(
                                            smallSize: 8,
                                            backgroundColor:
                                                colorScheme.primary,
                                          ),
                                        ),
                                    ],
                                  ),
                                  title: Text(
                                    displayName.isEmpty
                                        ? 'UID:${item.mid}'
                                        : displayName,
                                    maxLines: 1,
                                    overflow: TextOverflow.ellipsis,
                                  ),
                                  subtitle: tags.isNotEmpty
                                      ? Text(
                                          tags.join(' · '),
                                          maxLines: 1,
                                          overflow: TextOverflow.ellipsis,
                                          style: TextStyle(
                                            fontSize: 12,
                                            color: isLive || hasUpdate
                                                ? colorScheme.primary
                                                : colorScheme.outline,
                                          ),
                                        )
                                      : null,
                                  trailing: IconButton(
                                    tooltip: isPinned ? '取消置顶' : '置顶到最前',
                                    icon: Icon(
                                      isPinned
                                          ? Icons.push_pin
                                          : Icons.push_pin_outlined,
                                      size: 18,
                                      color: isPinned
                                          ? colorScheme.primary
                                          : colorScheme.outline,
                                    ),
                                    onPressed: () {
                                      final nowPinned = widget.controller
                                          .togglePinUp(item.mid);
                                      SmartDialog.showToast(
                                        nowPinned
                                            ? '已置顶 $displayName'
                                            : '已取消置顶 $displayName',
                                      );
                                    },
                                  ),
                                  onTap: () {
                                    Navigator.pop(context);
                                    widget.onSelectUp(item);
                                  },
                                );
                              },
                            ),
                    ),
                  ],
                );
              }),
            ),
          ],
        ),
      ),
      actions: [
        TextButton(
          onPressed: () => Navigator.pop(context),
          child: const Text('关闭'),
        ),
      ],
    );
  }
}
