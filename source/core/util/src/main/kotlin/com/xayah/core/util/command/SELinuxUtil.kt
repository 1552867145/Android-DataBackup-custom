package com.xayah.core.util.command

import android.os.Process
import android.system.Os
import com.xayah.core.util.SymbolUtil
import com.xayah.core.util.SymbolUtil.shellQuote
import com.xayah.core.util.model.ShellResult
import java.io.File

object SELinux {
    internal const val ADOPT_FILE_BATCH_SIZE = 64

    private suspend fun execute(vararg args: String): ShellResult = BaseUtil.execute(*args)

    /**
     * 解析应用私有目录 [directory] 下文件应收敛的目标 `(uid, gid)`：
     * 属主始终收敛为当前应用进程 UID；仅当 [directory] 本身归当前应用所有时才保留其 GID
     *（例如 Android `cacheDir` 因 setgid 位继承的 `u0_aXXX_cache`，保持系统缓存配额统计准确），
     * 否则回退为 `uid:uid`，绝不保留 `root` 属组。
     */
    fun resolveAppPrivateOwner(directory: File): Pair<Int, Int> {
        val uid = Process.myUid()
        val gid = try {
            val stat = Os.stat(directory.path)
            if (stat.st_uid == uid) stat.st_gid else uid
        } catch (_: Throwable) {
            uid
        }
        return uid to gid
    }

    /**
     * 构造单行 POSIX sh 命令（兼容 `set -o pipefail`），将 root shell 在应用私有目录中
     * 创建的普通文件收敛为应用自身属主 (`uid:gid`)、严格仅属主可读写权限 (`0600`)，
     * 并在启用 SELinux 时同步复制 [referenceDir] 的 SELinux 上下文（含应用 MCS 类别）。
     *
     * 执行前逐项校验目标为普通文件且非符号链接，防止符号链接跟随提权。
     */
    fun buildAdoptAppPrivateFilesCommand(
        referenceDir: String,
        filePaths: List<String>,
        uid: Int,
        gid: Int,
    ): String {
        require(referenceDir.isNotEmpty() && referenceDir.startsWith('/')) {
            "referenceDir must be an absolute path: $referenceDir"
        }
        require(filePaths.isNotEmpty()) { "filePaths must not be empty" }
        require(filePaths.all { it.isNotEmpty() && it.startsWith('/') }) {
            "All filePaths must be absolute paths"
        }
        require(uid >= 0 && gid >= 0) { "Invalid uid:gid ($uid:$gid)" }
        val quotedDir = shellQuote(referenceDir)
        val quotedOwner = shellQuote("$uid:$gid")
        val quotedFiles = filePaths.joinToString(" ") { shellQuote(it) }
        return "(for f in $quotedFiles; do " +
            "if [ -L \"\$f\" ] || [ ! -f \"\$f\" ]; then " +
            "printf 'Refusing to adopt non-regular or symlink path: %s\\n' \"\$f\" >&2; exit 1; " +
            "fi; done && " +
            "chown -h $quotedOwner -- $quotedFiles && " +
            "chmod 600 -- $quotedFiles && " +
            "dir_ctx=\$(ls -Zd $quotedDir 2>/dev/null | { read -r c r && [ -n \"\$r\" ] && printf '%s' \"\$c\"; } || true) && " +
            "case \"\$dir_ctx\" in [A-Za-z0-9_]*:*:*:*) ;; *) dir_ctx=\$(stat -c '%C' $quotedDir 2>/dev/null || true) ;; esac && " +
            "case \"\$dir_ctx\" in [A-Za-z0-9_]*:*:*:*) " +
            "chcon -h \"\$dir_ctx\" -- $quotedFiles || { " +
            "if [ \"\$(getenforce 2>/dev/null)\" = \"Enforcing\" ]; then exit 1; fi; }; ;; " +
            "esac)"
    }

    /**
     * 将 root 进程在应用私有目录产出的文件收敛为应用可读（`uid:gid` + `0600` + SELinux context）。
     * 按 [ADOPT_FILE_BATCH_SIZE] 分批执行，避免多分卷场景（数百片）触碰命令行长度上限。
     */
    suspend fun adoptAppPrivateFiles(
        referenceDir: String,
        filePaths: List<String>,
        uid: Int,
        gid: Int,
        log: Boolean = false,
    ): ShellResult {
        if (filePaths.isEmpty()) {
            return ShellResult(code = 0, input = emptyList(), out = emptyList())
        }
        var lastResult = ShellResult(code = 0, input = emptyList(), out = emptyList())
        for (batch in filePaths.chunked(ADOPT_FILE_BATCH_SIZE)) {
            val command = buildAdoptAppPrivateFilesCommand(
                referenceDir = referenceDir,
                filePaths = batch,
                uid = uid,
                gid = gid,
            )
            lastResult = BaseUtil.executeWithTimeout(command, log = log)
            if (!lastResult.isSuccess) return lastResult
        }
        return lastResult
    }

    suspend fun adoptAppPrivateFiles(
        referenceDir: File,
        files: List<File>,
        log: Boolean = false,
    ): ShellResult {
        if (files.isEmpty()) {
            return ShellResult(code = 0, input = emptyList(), out = emptyList())
        }
        val (uid, gid) = resolveAppPrivateOwner(referenceDir)
        return adoptAppPrivateFiles(
            referenceDir = referenceDir.absolutePath,
            filePaths = files.map { it.absolutePath },
            uid = uid,
            gid = gid,
            log = log,
        )
    }

    suspend fun getContext(path: String): ShellResult = run {
        // ls -Zd "$path" | awk 'NF>1{print $1}'
        execute(
            "ls",
            "-Zd",
            shellQuote(path),
            "|",
            "awk 'NF>1{print ${SymbolUtil.USD}1}'"
        )
    }

    suspend fun chown(uid: UInt, gid: UInt, path: String): ShellResult = run {
        // chown -hR "$uid:$uid" "$path/"
        execute(
            "chown",
            "-hR",
            shellQuote("$uid:$gid"),
            shellQuote("$path/"),
        )
    }

    /**
     * 统计目录树下属主不是 [uid] 的文件数量（含目录本身）。
     * 用于恢复完成后的属主校验：发现不一致时提示上层二次 chown。
     */
    suspend fun countNotOwnedBy(path: String, uid: UInt): ShellResult = run {
        // find "$path/" ! -user "$uid" | wc -l
        execute(
            "find", shellQuote("$path/"),
            "!", "-user", uid.toString(),
            "|", "wc", "-l",
        )
    }

    suspend fun chcon(context: String, path: String): ShellResult = run {
        // chcon -hR "$context" "$path/"
        execute(
            "chcon",
            "-hR",
            shellQuote(context),
            shellQuote("$path/"),
        )
    }

    /**
     * 用系统自带的 restorecon 按 file_contexts 规则自动恢复 SELinux context（含多用户 category、
     * 外部存储映射）。比手动 chcon 更可靠，尤其对 /storage/emulated/0/Android/{data,obb,media}/ 这类
     * 恢复前目录不存在的场景（手动获取不到正确 context）。
     */
    suspend fun restorecon(path: String): ShellResult = run {
        // restorecon -R -F "$path/"
        execute(
            "restorecon",
            "-R",
            "-F",
            shellQuote("$path/"),
        )
    }

    /**
     * 干净恢复：清空目标目录的第一层内容，但保留 lib/cache/code_cache/no_backup/.ota 等
     * 系统/临时目录。替代原来的 tar `--recursive-unlink`（它会递归删除整个目录，包括安装时
     * 提取到 lib 的 native 库，导致依赖 .so 的应用恢复后崩溃）。
     */
    suspend fun cleanRestore(dst: String): ShellResult = run {
        // find "$dst" -mindepth 1 -maxdepth 1 -not -name lib -not -name cache ... -exec rm -rf {} +
        execute(
            "find", shellQuote(dst),
            "-mindepth", "1", "-maxdepth", "1",
            "-not", "-name", "lib",
            "-not", "-name", "cache",
            "-not", "-name", "code_cache",
            "-not", "-name", "no_backup",
            "-not", "-name", ".ota",
            "-exec", "rm", "-rf", "{}", "+",
        )
    }
}
