package com.xayah.core.util

import com.google.gson.GsonBuilder
import com.google.gson.JsonArray
import com.google.gson.JsonObject
import java.io.IOException

/**
 * Backend-agnostic writer for `$root/maintenance/catalog.json` version directory registration (F4).
 * Ensures every published version directory is durably registered so GC can detect listing truncation.
 */
object PackageMaintenanceCatalog {
    private val gson = GsonBuilder().disableHtmlEscaping().create()
    private val allowedKeys = setOf(
        "schemaVersion",
        "generation",
        "registeredSnapshotIds",
        "protectedSnapshotIds",
        "pendingSnapshotIds",
        "retiredSnapshotIds",
        "registeredVersionDirs",
        "objects",
        "pendingObjectIds",
    )

    fun registerVersionDir(
        store: SnapshotRemoteStore,
        remote: String,
        packageName: String,
        userId: Int,
        versionDir: String,
        maxRetries: Int = 3,
    ) {
        val root = FileSnapshotChainUtil.packagesRoot(remote, packageName, userId)
        val maintenanceDir = "$root/maintenance"
        val catalogPath = "$maintenanceDir/catalog.json"
        val normalizedDir = versionDir.trim('/')
        require(normalizedDir.isNotEmpty() && FileSnapshotChainUtil.isSafeRelativePath(normalizedDir)) {
            "无效版本目录路径：$versionDir"
        }

        var lastError: IOException? = null
        repeat(maxRetries.coerceAtLeast(1)) {
            val existingText = store.readTextStrict(catalogPath)
            val json = if (existingText == null) {
                JsonObject().apply {
                    addProperty("schemaVersion", 1)
                    addProperty("generation", 0L)
                    add("registeredVersionDirs", JsonArray())
                }
            } else {
                PackageMaintenanceManifestReader.json(existingText.reader()).also { parsed ->
                    require(PackageMaintenanceManifestReader.integer(parsed, "schemaVersion") == 1L) {
                        "未知维护 catalog schemaVersion"
                    }
                    require(parsed.keySet().all { it in allowedKeys }) {
                        "未知维护 catalog 字段"
                    }
                }
            }

            val currentDirs = linkedSetOf<String>()
            json["registeredVersionDirs"]?.let { arr ->
                require(arr.isJsonArray) { "catalog registeredVersionDirs 非数组" }
                arr.asJsonArray.forEach { elem ->
                    require(elem.isJsonPrimitive && elem.asJsonPrimitive.isString)
                    currentDirs += elem.asString.trim('/')
                }
            }
            if (normalizedDir in currentDirs) return

            currentDirs += normalizedDir
            val nextGen = Math.addExact(
                PackageMaintenanceManifestReader.optionalInteger(json, "generation") ?: 0L,
                1L,
            )
            json.addProperty("schemaVersion", 1)
            json.addProperty("generation", nextGen)
            val updatedArray = JsonArray()
            currentDirs.sorted().forEach { updatedArray.add(it) }
            json.add("registeredVersionDirs", updatedArray)

            val serialized = gson.toJson(json) + "\n"
            store.mkdirsStrict(maintenanceDir)
            try {
                store.replaceTextIfMatchStrict(catalogPath, existingText, serialized)
                return
            } catch (e: IOException) {
                lastError = e
            }
        }
        throw lastError ?: IOException("登记版本目录到 catalog.json 失败：$normalizedDir")
    }
}
