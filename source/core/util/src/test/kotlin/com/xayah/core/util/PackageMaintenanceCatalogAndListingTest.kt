package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.File
import java.io.IOException
import java.io.InputStream

class PackageMaintenanceCatalogAndListingTest {
    private class InMemorySnapshotStore : SnapshotRemoteStore {
        val files = linkedMapOf<String, String>()
        val dirs = linkedSetOf<String>()

        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
            val prefix = dir.trim('/')
            val children = linkedMapOf<String, SnapshotRemoteStore.RemoteEntry>()
            for ((k, v) in files) {
                if (k.startsWith("$prefix/")) {
                    val rest = k.removePrefix("$prefix/")
                    if ('/' !in rest) children[rest] = SnapshotRemoteStore.RemoteEntry(rest, v.toByteArray().size.toLong(), false)
                    else {
                        val sub = rest.substringBefore('/')
                        children.putIfAbsent(sub, SnapshotRemoteStore.RemoteEntry(sub, -1, true))
                    }
                }
            }
            return if (children.isEmpty() && prefix !in dirs) null else children.values.toList()
        }

        override fun readTextStrict(path: String): String? = files[path.trim('/')]

        override fun writeNewTextStrict(path: String, text: String) {
            val key = path.trim('/')
            if (key in files) throw IOException("already exists")
            files[key] = text
        }

        override fun replaceTextStrict(path: String, text: String) {
            files[path.trim('/')] = text
        }

        override fun replaceTextIfMatchStrict(path: String, expectedText: String?, text: String) {
            val key = path.trim('/')
            if (files[key] != expectedText) throw IOException("CAS mismatch")
            files[key] = text
        }

        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) = throw UnsupportedOperationException()
        override fun existsStrict(path: String): Boolean = path.trim('/') in files
        override fun deleteDirRecursivelyStrict(path: String) = throw UnsupportedOperationException()
        override fun mkdirsStrict(path: String) { dirs += path.trim('/') }
        override fun deleteFileStrict(path: String) = throw UnsupportedOperationException()
        override fun openInputStreamStrict(path: String): InputStream? =
            files[path.trim('/')]?.let { ByteArrayInputStream(it.toByteArray()) }
    }

    @Test
    fun `registerVersionDir creates and updates catalog idempotently`() {
        val store = InMemorySnapshotStore()
        PackageMaintenanceCatalog.registerVersionDir(store, "remote", "com.example.app", 0, "remote/apps/com.example.app/user_0")
        PackageMaintenanceCatalog.registerVersionDir(store, "remote", "com.example.app", 0, "remote/apps/com.example.app/user_0")
        PackageMaintenanceCatalog.registerVersionDir(store, "remote", "com.example.app", 0, "remote/apps/com.example.app/user_0@1000")

        val catalogPath = "remote/.databackup/packages/com.example.app/0/maintenance/catalog.json"
        val json = PackageMaintenanceManifestReader.json(store.files.getValue(catalogPath).reader())
        assertEquals(1L, PackageMaintenanceManifestReader.integer(json, "schemaVersion"))
        assertEquals(2L, PackageMaintenanceManifestReader.integer(json, "generation"))
        val dirs = json.getAsJsonArray("registeredVersionDirs").map { it.asString }
        assertEquals(
            listOf("remote/apps/com.example.app/user_0", "remote/apps/com.example.app/user_0@1000"),
            dirs,
        )
    }

    @Test
    fun `gc and preview abort when root listing omits existing maintenance directory`() {
        val root = "remote/.databackup/packages/com.example.app/0"
        val store = object : PackageMaintenanceReadStore {
            override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? = when (path.trim('/')) {
                root -> listOf(
                    SnapshotRemoteStore.RemoteEntry(".incremental-head.json", 2, false),
                    SnapshotRemoteStore.RemoteEntry("snapshots", -1, true),
                )
                "$root/snapshots" -> emptyList()
                "$root/maintenance" -> listOf(SnapshotRemoteStore.RemoteEntry("catalog.json", 2, false))
                else -> null
            }

            override fun openMetadata(path: String): InputStream? = null
        }
        val req = PackageMaintenancePreview.Request("remote", "com.example.app", 0, triggerReason = "test")
        val previewPlan = PackageMaintenancePreview(store).preview(req)
        assertFalse(previewPlan.complete)
        assertTrue(previewPlan.blockedReasons.any { "maintenance" in it })

        val gcPlan = PackageGcCoordinator(store).prepare(PackageGcCoordinator.Request(req))
        assertFalse(gcPlan.complete)
        assertFalse(gcPlan.executionAllowed)
        assertTrue(gcPlan.blockedReasons.any { "maintenance" in it })
    }
}
