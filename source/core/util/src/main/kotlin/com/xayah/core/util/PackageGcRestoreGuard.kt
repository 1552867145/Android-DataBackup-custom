package com.xayah.core.util

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction

/** Restore-only retirement lookup. It never lists or reads backup objects and caches no data across tasks. */
class PackageGcRestoreGuard(
    private val store: PackageMaintenanceReadStore,
    remote: String,
    private val maxStateBytes: Int = PackageGcCoordinator.MAX_GC_STATE_BYTES.toInt(),
) {
    private val remoteRoot = remote.trim('/')
    private val states = mutableMapOf<Pair<String, Int>, CachedState>()

    private data class CachedState(val state: PackageGcCoordinator.State?)

    init {
        require(maxStateBytes > 0)
        require(remoteRoot.isEmpty() || safePath(remoteRoot)) { "GC恢复记录远端路径无效" }
    }

    fun invalidate(packageName: String, userId: Int) {
        synchronized(states) { states.remove(packageName to userId) }
    }

    fun clearCache() {
        synchronized(states) { states.clear() }
    }

    fun isRetiredVersion(packageName: String, userId: Int, versionDir: String): Boolean {
        val directory = versionDir.trim('/')
        requireVersionDirectory(packageName, userId, directory, historicalOnly = false)
        val key = packageName to userId
        val cached = synchronized(states) { states[key] }
        val state = if (cached != null) {
            cached.state
        } else {
            // Perform network I/O outside the lock and never cache transient failures (R-5/M23).
            val loaded = load(packageName, userId)
            synchronized(states) { states[key] = CachedState(loaded) }
            loaded
        } ?: return false
        return directory in state.retiredVersionDirs
    }

    fun requireActiveVersion(packageName: String, userId: Int, versionDir: String) {
        if (isRetiredVersion(packageName, userId, versionDir)) throw IOException(
            "备份版本已由GC计划退役，请刷新恢复列表；宽限期内可在GC预览中重新保护，永久删除后不能恢复该版本：$versionDir"
        )
    }

    private fun load(packageName: String, userId: Int): PackageGcCoordinator.State? {
        val root = FileSnapshotChainUtil.packagesRoot(remoteRoot, packageName, userId).trim('/')
        val path = "$root/maintenance/gc-state.json"
        try {
            val input = store.openMetadata(path) ?: return null // Confirmed 404: a pre-GC backup.
            val bytes = input.use {
                val out = ByteArrayOutputStream()
                val buffer = ByteArray(8192)
                while (true) {
                    val count = it.read(buffer)
                    if (count < 0) break
                    require(out.size().toLong() + count <= maxStateBytes) { "GC退役记录超过读取限制" }
                    out.write(buffer, 0, count)
                }
                out.toByteArray()
            }
            val text = Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString()
            val state = PackageGcCoordinator.parseState(text)
            require(state.scope == root) { "GC退役记录作用域不符" }
            state.retiredVersionDirs.forEach {
                requireVersionDirectory(packageName, userId, it, historicalOnly = true)
            }
            return state
        } catch (error: IOException) {
            throw error
        } catch (error: Exception) {
            throw IOException("GC退役记录无法完整读取/解析，已阻止恢复：$path：${error.message}", error)
        }
    }

    private fun requireVersionDirectory(packageName: String, userId: Int, directory: String, historicalOnly: Boolean) {
        FileSnapshotChainUtil.packagesRoot(remoteRoot, packageName, userId) // Validate package and source user.
        val apps = if (remoteRoot.isEmpty()) "apps" else "$remoteRoot/apps"
        require(safePath(directory) && directory.startsWith("$apps/")) { "GC恢复版本路径无效/越界" }
        val parts = directory.removePrefix("$apps/").split('/')
        require(parts.size == 2 && (parts[0] == packageName || parts[0].endsWith("_$packageName"))) {
            "GC恢复版本不属于当前应用"
        }
        val user = "user_$userId"
        require((!historicalOnly && parts[1] == user) || parts[1].matches(Regex("$user@[0-9]+"))) {
            "GC退役记录不能退役当前版本/其他用户版本"
        }
    }

    private fun safePath(path: String) = FileSnapshotChainUtil.isSafeRelativePath(path) &&
        path.none { it.code < 32 || it.code == 127 }
}
