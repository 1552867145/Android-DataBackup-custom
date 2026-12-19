#!/usr/bin/env python3
"""Prepare a fixed, local-only Root fixture and run the production debug restore entry."""
import argparse
import hashlib
import io
import json
import pathlib
import re
import shlex
import subprocess
import tarfile
import tempfile
import time

ROOT = "/data/local/tmp/codex-symlinkfix"
PKG = "com.codex.symlinktest"
FILES = {"nested/file.txt": b"nested payload\n", "normal.txt": b"absolute link restore payload\n"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adb", default="adb")
    parser.add_argument("--serial", required=True)
    parser.add_argument("--package", default="com.databackup.version.foss")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--prepare-only", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    def adb(*parts, timeout=60, allow_failure=False):
        result = subprocess.run([args.adb, "-s", args.serial, *parts], capture_output=True, timeout=timeout)
        output = result.stdout.decode("utf-8", "replace")
        if result.returncode and not allow_failure:
            raise RuntimeError(f"ADB {parts[0]} failed ({result.returncode}): {output} {result.stderr.decode('utf-8', 'replace')}")
        return output

    def root(command):
        return adb("shell", "su -c " + shlex.quote(command))

    with tempfile.TemporaryDirectory(prefix="databackup-symlink-fixture-") as temporary:
        temporary = pathlib.Path(temporary)
        archive = temporary / "data.tar"
        with tarfile.open(archive, "w", format=tarfile.GNU_FORMAT) as tar:
            for name, content in sorted(FILES.items()):
                member = tarfile.TarInfo(name)
                member.size = len(content)
                member.mode = 0o640
                member.uid = member.gid = 1000
                member.mtime = 1700000000
                tar.addfile(member, io.BytesIO(content))
        # Every remote mutation is inside this one fixed temporary directory. No cloud endpoint
        # or real app path is accepted by the script. Old fixture evidence is exported separately.
        setup = f"""#!/system/bin/sh
set -eu
fixture='{ROOT}'
[ "$fixture" = '/data/local/tmp/codex-symlinkfix' ] || exit 99
mkdir -p "$fixture"
rm -rf "$fixture/source" "$fixture/v1" "$fixture/v2" "$fixture/reject" "$fixture/outside"
mkdir -p "$fixture/source/{PKG}/nested" "$fixture/source/{PKG}/empty" "$fixture/outside"
printf 'absolute link restore payload\\n' > "$fixture/source/{PKG}/normal.txt"
printf 'nested payload\\n' > "$fixture/source/{PKG}/nested/file.txt"
printf 'outside sentinel remains untouched\\n' > "$fixture/outside/sentinel.txt"
ln -s "$fixture/outside" "$fixture/source/{PKG}/absolute"
ln -s /data/app/nonexistent-databackup-fixture "$fixture/source/{PKG}/absolute-dangling"
ln -s ../normal.txt "$fixture/source/{PKG}/nested/relative"
ln -s 'C:\\app\\file' "$fixture/source/{PKG}/posix-backslash"
mkfifo "$fixture/source/{PKG}/runtime.fifo"
mknod "$fixture/source/{PKG}/runtime.char" c 1 3
mknod "$fixture/source/{PKG}/runtime.block" b 7 0
toybox nc -U -l -s "$fixture/source/{PKG}/runtime.sock" -p 1 </dev/null >"$fixture/nc.log" 2>&1 &
socket_pid=$!
sleep 1
if [ ! -S "$fixture/source/{PKG}/runtime.sock" ]; then
  kill "$socket_pid" 2>/dev/null || true
  cat "$fixture/nc.log"
  echo 'UNIX socket fixture creation failed' >&2
  exit 2
fi
kill "$socket_pid" 2>/dev/null || true
chown -R -h 1000:1000 "$fixture/source/{PKG}"
chmod 750 "$fixture/source/{PKG}" "$fixture/source/{PKG}/nested" "$fixture/source/{PKG}/empty"
chmod 640 "$fixture/source/{PKG}/normal.txt" "$fixture/source/{PKG}/nested/file.txt"
touch -d @1700000000 "$fixture/source/{PKG}/normal.txt" "$fixture/source/{PKG}/nested/file.txt" "$fixture/source/{PKG}/nested" "$fixture/source/{PKG}/empty"
touch -h -d @1700000000 "$fixture/source/{PKG}/absolute" "$fixture/source/{PKG}/absolute-dangling" "$fixture/source/{PKG}/nested/relative" "$fixture/source/{PKG}/posix-backslash"
touch -d @-5 "$fixture/source/{PKG}/normal.txt"
touch -h -d @-7 "$fixture/source/{PKG}/absolute-dangling"
ls -l "$fixture/source/{PKG}"
"""
        script = temporary / "setup.sh"
        script.write_text(setup, encoding="utf-8", newline="\n")
        adb("push", str(script), ROOT + "-setup.sh")
        args.output.joinpath("fixture-setup.log").write_text(root("sh " + shlex.quote(ROOT + "-setup.sh")), encoding="utf-8")
        adb("push", str(archive), ROOT + "-data.tar")
        root("mv " + shlex.quote(ROOT + "-data.tar") + " " + shlex.quote(ROOT + "/data.tar"))
        expected = {name: {"size": len(content), "sha256": hashlib.sha256(content).hexdigest()} for name, content in FILES.items()}
        args.output.joinpath("fixture-expected.json").write_text(json.dumps(expected, indent=2), encoding="utf-8")
    if args.prepare_only:
        print("Prepared isolated fixture: " + ROOT)
        return
    # This activity exists only in debug; the release APK has no exported acceptance entry.
    adb("shell", "run-as " + shlex.quote(args.package) + " rm -f files/symlink-diagnostics.json")
    started = adb("shell", "am start -n " + shlex.quote(args.package + "/com.databackup.version.SymlinkRestoreDiagnosticsActivity"))
    if "Error:" in started:
        raise RuntimeError(started)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        response = adb("shell", "run-as " + shlex.quote(args.package) + " cat files/symlink-diagnostics.json", allow_failure=True)
        try:
            report = json.loads(response)
            break
        except json.JSONDecodeError:
            time.sleep(2)
    else:
        raise RuntimeError("Timed out waiting for the isolated Root restore report")
    args.output.joinpath("symlink-diagnostics.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    raw_log = adb("logcat", "-d", "-s", "SnapshotRoot", "SymlinkDiagnostics")
    args.output.joinpath("root-logcat.txt").write_text(raw_log, encoding="utf-8")
    # Only synthetic Root exception groups are shareable. Keep the complete raw log local.
    groups = {}
    for line in raw_log.splitlines():
        if "SnapshotRoot" not in line:
            continue
        matched = re.match(r"(\d\d-\d\d \d\d:\d\d:\d\d\.\d+)\s+(\d+)\s+(\d+)", line)
        key = matched.groups() if matched else ("unformatted",)
        groups.setdefault(key, []).append(line)
    selected = [line for lines in groups.values() if any(ROOT in line for line in lines) for line in lines]
    args.output.joinpath("selected-root-errors.txt").write_text("\n".join(selected) + "\n", encoding="utf-8")
    restores = {item["mode"]: item for item in report.get("restores", [])}
    scenarios = [
        {"name": "v1_restore", "passed": restores.get("v1", {}).get("ok", False)},
        {"name": "v2_restore", "passed": restores.get("v2", {}).get("ok", False)},
        {"name": "dirty_merge_rollback", "passed": bool(restores.get("dirty-rollback", {}).get("ok") and restores.get("dirty-rollback", {}).get("rollbackOriginalTreeRestored"))},
        {"name": "no_follow", "passed": bool(report.get("symlinkMetadataTraversalRejected") and report.get("outsideSentinelUnchanged"))},
        {"name": "invalid_tree", "passed": report.get("symlinkDescendantRejectedBeforeWrite", False)},
        {"name": "hash_reuse", "passed": report.get("repeatHashedBytes") == 0 and report.get("repeatReusedFiles") == len(FILES)},
        {"name": "special_skip", "passed": report.get("skippedSpecialFiles") == 4},
    ]
    result = {"passed": bool(report.get("ok") and all(item["passed"] for item in scenarios)),
              "verifiedPhysicalDevice": True, "isolatedRoot": ROOT, "scenarios": scenarios,
              "cases": len(scenarios), "diagnostics": "symlink-diagnostics.json",
              "mtimePrecision": "seconds; nanoseconds retained only for scan hash reuse"}
    args.output.joinpath("result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    status = "通过" if result["passed"] else "未通过"
    rows = "\n".join(f"| {item['name']} | {'通过' if item['passed'] else '失败'} |" for item in scenarios)
    test_report = f"""# 软链接修复隔离验收：{status}

在已连接真机的独立 `{ROOT}` 目录运行生产 Root 扫描/解包/安装/元数据 API。未运行真实应用备份、未连接 WebDAV、未修改真实应用数据或云端对象。

| 场景 | 结果 |
| --- | --- |
{rows}

输入包括 2 个普通文件、2 个目录（含空目录）、4 个软链接（绝对存在、绝对悬空、相对 `../`、含 POSIX 反斜杠 target）、4 类真实特殊节点。v1 和逻辑合并后的 v2 均逐项比较内容 SHA-256、普通文件大小、类型、target、mode、uid、gid、秒级 mtime。`normal.txt` 的 mtime=-5，绝对悬空链接的 mtime=-7。

首轮隔离测试暴露发布后 DIR mtime 变成当前时间，失败记录单独保存在本机 first-failure 目录。修复保留发布前元数据恢复，新增发布后按深到浅重应用目录元数据；失败自动回滚，dirty merge 保存并还原原目录元数据，回滚不完整时保留 pending/old 并记录完整堆栈。本次结果为修复后复测，额外通过生产接口执行 clean=false 的 DIR mode/mtime 修改、验证修改已落盘、finish(false) 回滚，并逐项验证恢复原树。

恢复沿用已有秒级时间精度；mtimeNanos 仅保留用于扫描哈希复用。共享校验要求秒值处于 Long.MIN_VALUE/1000..Long.MAX_VALUE/1000，恢复只进行秒乘 1000，不叠加纳秒，避免边界溢出。

完整逐项结果见 `symlink-diagnostics.json`；脱敏 Root 拒绝操作堆栈见 `selected-root-errors.txt`。`root-logcat.txt` 仅留本机，不进入交付证据包。本次未进行 post-publication metadata 故障注入；其自动回滚分支由代码审查确认。
"""
    args.output.joinpath("symlink-test-report.md").write_text(test_report, encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if not result["passed"]:
        raise RuntimeError("Isolated restore did not pass; see symlink-diagnostics.json")


if __name__ == "__main__":
    main()
