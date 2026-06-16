# 增量备份与快照工具 - 设计说明

## 一、总体架构

项目分为 6 个核心模块，每个模块职责单一、可独立测试：

| 模块 | 文件 | 职责 |
|------|------|------|
| 数据模型 | [models.py](file:///d:/trae-bz/TraeProjects/25/models.py) | 定义核心数据结构：FileEntry、Snapshot、BlobInfo、RetentionPolicy 等 |
| 扫描器 | [scanner.py](file:///d:/trae-bz/TraeProjects/25/scanner.py) | 递归扫描文件树，计算 SHA-256 哈希，构建当前文件状态 |
| 增量计算 | [incremental.py](file:///d:/trae-bz/TraeProjects/25/incremental.py) | 对比当前状态与上次快照，检测新增/修改/删除，构建新快照的文件表 |
| 快照存储 | [storage.py](file:///d:/trae-bz/TraeProjects/25/storage.py) | 仓库管理、Blob 去重存储、快照链持久化、元数据索引 |
| 恢复引擎 | [restore.py](file:///d:/trae-bz/TraeProjects/25/restore.py) | 沿快照链组装完整文件树，按时间点恢复、差异对比 |
| 保留管理 | [retention.py](file:///d:/trae-bz/TraeProjects/25/retention.py) | 按保留策略筛选快照、安全删除旧快照并回收孤立 Blob |
| CLI 入口 | [ibackup.py](file:///d:/trae-bz/TraeProjects/25/ibackup.py) | 命令行接口，集成所有模块 |

---

## 二、核心机制详解

### 2.1 文件树扫描与变更检测

**扫描流程**（[scanner.py](file:///d:/trae-bz/TraeProjects/25/scanner.py#L92-L157)）：

1. **递归遍历**：`os.walk` 自顶向下遍历源目录，跳过 `.git`、`node_modules` 等排除目录
2. **快速模式**：`scan_quick()` 先检查 `mtime + size`，若与上一快照完全一致则跳过哈希计算（仅对新增/修改/元数据变化的文件做 SHA-256）
3. **完整模式**：`scan()` 对所有文件分块读取计算 SHA-256
4. **产出**：`Dict[path, FileEntry]`，path 使用 POSIX 风格相对路径（`a/b/c.txt`）

**变更检测算法**（[incremental.py](file:///d:/trae-bz/TraeProjects/25/incremental.py#L19-L75)）：

```
当前路径集合 C，上一快照路径集合 P
    新增路径 = C - P   → ChangeType.ADDED
    删除路径 = P - C   → ChangeType.DELETED
    公共路径 = C ∩ P   → 逐字段比较（sha256/size/is_dir）
                            不同 → MODIFIED，相同 → UNCHANGED
```

检测产出 `List[ChangeRecord]`，每条记录包含旧条目和新条目，供后续计算和追溯。

---

### 2.2 增量备份与引用机制

**只存储变化的文件**（[storage.py](file:///d:/trae-bz/TraeProjects/25/storage.py#L254-L292)）：

1. `IncrementalCalculator.compute_new_blobs()` 根据变更集计算"需新存储的 SHA-256 集合"
2. `SnapshotStorage.store_blob()` 在写入前检查 `_blob_index`：
   - 若 SHA 已存在 → **引用计数 +1**，记录所属快照 ID，不重复写磁盘
   - 若 SHA 不存在 → 写入 Blob 文件（可选 zlib 压缩，4 字节头 `IBZ1`），引用计数设为 1

**未变文件的引用**（[incremental.py](file:///d:/trae-bz/TraeProjects/25/incremental.py#L87-L115)）：

`_build_snapshot_files()` 构建新快照的完整文件表：
- 对于 ADDED/MODIFIED 路径：使用当前扫描的 `FileEntry`
- 对于 UNCHANGED 路径：**直接拷贝上一快照的 `FileEntry` 对象**（其 sha256 指向已有 Blob）
- 对于 DELETED 路径：不加入

因此，每个快照的 `files` 字段逻辑上包含该时刻全部文件的元数据，但物理 Blob 只有一份。

---

### 2.3 快照链：逻辑完整 vs 物理共享

**快照链结构**（[storage.py](file:///d:/trae-bz/TraeProjects/25/storage.py#L325-L333)）：

```
Snapshot {
  snapshot_id:  uuid4_hex
  parent_id:    上一快照ID / None（根快照）
  timestamp:    浮点数时间戳
  files:        { path: FileEntry }        ← 逻辑完整视图
  changes:      [ ChangeRecord ... ]       ← 相对父快照的增量
}
```

**物理存储布局**：

```
backup_repo/
├── config.json               仓库配置
├── index.json                快照轻量索引（id→timestamp/parent/num_files）
├── blob_index.json           Blob 索引：sha256 → {size, ref_count, [snapshot_ids]}
├── snapshots/
│   ├── <uuid4_1>.json        快照 1（根快照，含所有文件的 FileEntry）
│   ├── <uuid4_2>.json        快照 2（引用 + 增量）
│   └── ...
└── blobs/
    ├── 00/  01/  ...  ff/        按前 2 hex 分片的 256 个子目录
    │   └── <sha256[2:]>          Blob 内容（或压缩后的 IBZ1）
    └── ...
```

**逻辑完整性**：任意快照单独读取时，`Snapshot.files` 已包含该时刻所有路径的 `FileEntry` → 无需遍历链即可快速定位文件。

**物理共享**：不同快照中内容相同的文件 → 同一 `sha256` → 同一 Blob 文件，通过 `BlobInfo.ref_count` 管理生命周期。

---

### 2.4 时间点恢复：沿链组装

`RestoreEngine.assemble_filesystem()`（[restore.py](file:///d:/trae-bz/TraeProjects/25/restore.py#L15-L58)）展示了链式组装算法（同时保留直接读取的优化路径）：

1. **获取链**：`get_snapshot_chain(target_id)` 沿 `parent_id` 回溯至根，得到 `[目标, 父, 祖, ..., 根]`
2. **逆序重放**：从根 → 目标依次应用每条 `ChangeRecord`：
   - `ADDED` → 加入集合
   - `MODIFIED` → 替换条目
   - `DELETED` → 从集合移除
3. **校验修正**：将重放结果与目标快照直接的 `files` 字段对比，不一致则以直接数据为准（双重保险）

**实际恢复到磁盘**（[restore.py](file:///d:/trae-bz/TraeProjects/25/restore.py#L60-L150)）：

```
1. 先创建所有目录（按路径深度排序），恢复权限/mtime
2. 遍历文件条目：
   - sha256 → blobs/xx/yyyyy... 读取 Blob
   - 若压缩则 zlib 解压
   - 写入目标路径 → chmod → utime
3. 支持 include/exclude fnmatch 过滤、overwrite 策略
```

**单文件恢复**：`find_file_in_snapshot(snapshot_id, path)` O(1) 哈希查找 → 直接拷贝 Blob，无需遍历链。

---

### 2.5 保留策略与时间稀释

`RetentionPolicy` 支持 6 个独立的保留维度，可叠加使用（并集）：

| 维度 | 作用 | 时间桶划分 |
|------|------|-----------|
| `keep_last_n` | 保留最近 N 个 | - |
| `keep_hourly` | 保留每小时最新的 N 个 | `%Y-%m-%d_%H` |
| `keep_daily` | 保留每天最新的 N 个 | `%Y-%m-%d` |
| `keep_weekly` | 保留每周最新的 N 个 | ISO 周号 |
| `keep_monthly` | 保留每月最新的 N 个 | `%Y-%m` |
| `keep_yearly` | 保留每年最新的 N 个 | `%Y` |

**时间稀释算法**（[retention.py](file:///d:/trae-bz/TraeProjects/25/retention.py#L47-L64)）：

```python
def _select_by_bucket(snapshots, bucket_fn, count):
    按 bucket_fn(ts) 将快照分组 → 每组按时间倒序取最新 1 个
    按桶标识倒序（时间由近到远）取前 count 个桶的代表快照
```

**最终保留集合** = 6 个维度结果的并集；删除集合 = 全集 - 保留集。

---

### 2.6 删除中间快照：孤儿 Blob 回收

`SnapshotStorage.delete_snapshot()`（[storage.py](file:///d:/trae-bz/TraeProjects/25/storage.py#L362-L410)）采用"依赖分析 + 引用计数 + 交叉验证"的安全策略：

```
步骤 1: 收集"其他所有保留快照"引用过的 sha256 集合 = other_hashes
步骤 2: 遍历待删快照的每个文件条目 entry：
          info = _blob_index[entry.sha256]
          info.ref_count -= 1
          info.snapshots.remove(snapshot_id)
          if ref_count == 0 AND sha NOT IN other_hashes:
              标记为孤儿 Blob → 加入删除列表
步骤 3: 物理删除孤儿 Blob 文件 + 从 _blob_index 移除
步骤 4: 删除快照 JSON + 更新 snapshot_index/blob_index（原子写入）
```

**关键设计**：即使某 Blob 在待删快照中是"唯一引用"，但只要它仍被其他快照的文件表引用（通过 earlier 快照继承），就不会被删。交叉验证 `other_hashes` 防止引用计数因历史 bug 不准时误删。

---

### 2.7 元数据组织与快速定位

**索引层次**（两级查找）：

```
Level 0: index.json (内存常驻)
    snapshot_id → {timestamp, parent_id, num_files, message, source_path}
    → 用途：按时间排序、找最新快照、显示列表、按前缀/id/序号/时间查找快照

Level 1: <snapshot_id>.json (按需加载)
    Snapshot { files: {path: FileEntry}, changes: [...] }
    → files 字段为 Dict[str, FileEntry]：path(key) → O(1) 定位文件元数据
    → changes 字段：相对父快照的增量历史

Level 2: blob_index.json (内存常驻)
    sha256 → {size, ref_count, snapshots_set}
    → 用途：去重判断、引用计数管理、回收决策

Level 3: blobs/<前2hex>/<后62hex>  (磁盘按需IO)
    → 实际文件内容
```

**查找某快照某文件的完整流程**：

```
find_file_in_snapshot(snapshot_id, file_path):
    1. snapshot_id → index.json 验证存在
    2. 加载 snapshots/<id>.json → Snapshot 对象
    3. path 规范化（反斜杠转正斜杠）→ Snapshot.files[path]   O(1)
    4. 若存在 → 返回 FileEntry（含 sha256/size/mtime 等）

恢复内容：
    5. entry.sha256 → blobs/xx/yyyy... 读取 → 可选解压 → 写入目标
```

**跨快照追溯某文件**：`find_file_across_snapshots(file_path)` 遍历所有快照的 files Dict，返回 `[(snapshot, entry)]` 时间序列。

---

## 三、使用示例

```bash
# 1. 初始化仓库
python ibackup.py -R ./my_repo init /path/to/source_dir

# 2. 首次备份（全量）
python ibackup.py -R ./my_repo backup -m "initial backup"

# 3. 修改源目录后再次备份（增量）
python ibackup.py -R ./my_repo backup -m "after changes"

# 4. 列出所有快照
python ibackup.py -R ./my_repo list -v

# 5. 查看某个快照详情（ID前缀、序号、时间字符串均可）
python ibackup.py -R ./my_repo show a1b2c3d4 --changes
python ibackup.py -R ./my_repo show 2 --files

# 6. 恢复到某时间点
python ibackup.py -R ./my_repo restore a1b2c3d4 ./restored_dir --overwrite

# 7. 仅恢复单个文件
python ibackup.py -R ./my_repo restore-file 0 docs/readme.md ./extracted/

# 8. 对比两个快照差异
python ibackup.py -R ./my_repo diff 0 3

# 9. 应用保留策略：保留最近5个 + 最近7天每日1个 + 最近4周每周1个 + 最近12月每月1个
python ibackup.py -R ./my_repo prune \
    --keep-last 5 --keep-daily 7 --keep-weekly 4 --keep-monthly 12 --dry-run

# 10. 查看仓库统计与完整性校验
python ibackup.py -R ./my_repo stats -v
```

---

## 四、模块接口速查

| 类 | 关键方法 |
|----|---------|
| `FileScanner` | `scan()` 全量扫描, `scan_quick(known)` 快速扫描 |
| `IncrementalCalculator` | `compute_changes(current, prev_snap)`, `compute_new_blobs()` |
| `SnapshotStorage` | `init_repo()`, `open_repo()`, `create_snapshot()`, `load_snapshot()`, `find_snapshot()`, `list_snapshots()`, `latest_snapshot()`, `get_snapshot_chain()`, `delete_snapshot()`, `find_file_in_snapshot()`, `store_blob()`, `copy_blob_to()` |
| `RestoreEngine` | `restore()`, `restore_single_file()`, `preview_restore()`, `diff_snapshots()`, `assemble_filesystem()` |
| `RetentionManager` | `plan_retention()`, `apply_retention()`, `verify_chain_integrity()` |
