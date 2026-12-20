package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.File
import java.io.InputStream

class SnapshotRemoteStoreMaintenanceReaderTest {
    private class MinimalSnapshotStore(
        private val files: Map<String, String> = emptyMap(),
        private val dirs: Map<String, List<SnapshotRemoteStore.RemoteEntry>> = emptyMap(),
    ) : SnapshotRemoteStore {
        override fun existsStrict(path: String): Boolean = path in files || path in dirs
        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? = dirs[dir]
        override fun readTextStrict(path: String): String? = files[path]
        override fun openInputStreamStrict(path: String): InputStream? = files[path]?.let { ByteArrayInputStream(it.toByteArray()) }
        override fun writeNewTextStrict(path: String, text: String) = throw UnsupportedOperationException()
        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) = throw UnsupportedOperationException()
        override fun replaceTextStrict(path: String, text: String) = throw UnsupportedOperationException()
        override fun deleteFileStrict(path: String) = throw UnsupportedOperationException()
        override fun deleteDirRecursivelyStrict(dir: String) = throw UnsupportedOperationException()
        override fun mkdirsStrict(dir: String) = throw UnsupportedOperationException()
    }

    @Test
    fun unknownBackendDefaultsToPreviewOnlyNoDeletion() {
        val store = MinimalSnapshotStore(
            files = mapOf(
                "/remote/packages/com.example/user_0/head.json" to """{"schema":1}""",
                "/remote/packages/com.example/user_0/objects/obj1/part0" to "secret",
            ),
            dirs = mapOf(
                "/remote/packages" to listOf(SnapshotRemoteStore.RemoteEntry("com.example", -1L, true)),
            ),
        )
        assertFalse(store.supportsMaintenanceDeletion)
        assertEquals(null, store.measureTransfers())

        val reader = store.maintenanceReader("/remote")
        assertEquals(1, reader.listDirectory("/remote/packages", refresh = true)?.size)
        val meta = reader.openMetadata("/remote/packages/com.example/user_0/head.json")
        assertNotNull(meta)
        assertEquals("""{"schema":1}""", meta!!.bufferedReader().use { it.readText() })

        assertThrows(IllegalArgumentException::class.java) {
            reader.openMetadata("/remote/packages/com.example/user_0/objects/obj1/part0")
        }
        assertThrows(IllegalArgumentException::class.java) {
            reader.openMetadata("/other/head.json")
        }
    }
}
