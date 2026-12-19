# Android Root 软链接隔离恢复验收

`symlink_restore_adb.py` 只操作 `/data/local/tmp/codex-symlinkfix` 和同名前缀的临时上传文件，不连接 WebDAV，不读取真实应用文件，不触发日常备份。需要已授权 Root 的 debug APK；release APK 不包含导出的验收 Activity。

先安装使用既有测试签名的 debug APK，再运行：

```powershell
python tools/acceptance/symlink_restore_adb.py --adb <adb.exe> --serial <serial> --package com.databackup.version.foss --output <报告目录>
```

脚本用 ADB 创建普通文件、空目录、绝对存在/悬空链接、相对 `../` 链接、含反斜杠的 POSIX target、负 mtime，以及真实 FIFO/socket/字符设备/块设备节点。Unix socket 由设备 `toybox nc -U -l -s <path> -p 1` 创建并用 `test -S` 核对；终止监听后保留节点。该命令能力不满足时准备阶段直接失败，不把普通文件伪装成 socket。

debug Activity 调用生产扫描、`PackageSnapshotReplay`、tar 解包、Root install 和 metadata API：

- v1 树恢复逐项比对 SHA-256、文件大小、类型、链接 target、mode、uid、gid 和秒级 mtime。
- 相同 v1 清单逻辑合并为 v2 后，再调用生产恢复并作相同比对。
- 软链接后代条目被 install 拒绝，Root stage 仍是空目录。
- metadata 写入穿过已恢复的绝对链接被拒，外部 sentinel 内容和元数据保持一致。
- 第二次扫描复用旧清单 SHA-256，`hashedBytes=0`。
- 四类特殊节点被跳过，报告含数量和实际类型/路径示例。

`symlink-diagnostics.json` 是完整逐项结果；`root-logcat.txt` 保留预期的拒绝操作完整堆栈。`fixture-setup.log` 和 `fixture-expected.json` 记录输入。`--prepare-only` 仅准备本机隔离输入，不启动 APK。

恢复沿用已有秒级 mtime 精度。`mtimeNanos` 仅用于扫描时旧清单哈希复用，不在恢复时叠加到毫秒时间；秒转毫秒按共享校验范围限制，零和负 Unix 时间原样恢复。
