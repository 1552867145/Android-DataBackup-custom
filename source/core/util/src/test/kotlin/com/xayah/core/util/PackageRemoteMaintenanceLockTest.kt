package com.xayah.core.util

import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.util.concurrent.atomic.AtomicLong

class PackageRemoteMaintenanceLockTest {
    private class InMemoryStore : SnapshotRemoteStore {
        val files = linkedMapOf<String, String>()
        override fun existsStrict(path: String): Boolean = path.trim('/') in files
        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? = null
        override fun readTextStrict(path: String): String? = files[path.trim('/')]
        override fun openInputStreamStrict(path: String): InputStream? = files[path.trim('/')]?.let { ByteArrayInputStream(it.toByteArray()) }
        override fun writeNewTextStrict(path: String, text: String) {
            val k = path.trim('/'); if (k in files) throw IOException("exists"); files[k] = text
        }
        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) = throw UnsupportedOperationException()
        override fun replaceTextStrict(path: String, text: String) { files[path.trim('/')] = text }
        override fun replaceTextIfMatchStrict(path: String, expectedText: String?, text: String) {
            val k = path.trim('/')
            if (files[k] != expectedText) throw IOException("CAS mismatch")
            files[k] = text
        }
        override fun deleteDirRecursivelyStrict(path: String) = throw UnsupportedOperationException()
        override fun deleteFileStrict(path: String) { files.remove(path.trim('/')) }
        override fun mkdirsStrict(path: String) {}
    }

    @Test
    fun `remote lock blocks concurrent holder until release or expiry`() {
        val store = InMemoryStore()
        val now = AtomicLong(1_000L)
        val scope = "remote/.databackup/packages/com.example.app/0"

        val lease1 = PackageRemoteMaintenanceLock.acquire(
            store = store,
            scope = scope,
            holder = "device-A",
            reason = "gc-sweep",
            ttlMillis = 10_000L,
            clock = { now.get() },
        )
        lease1.assertHeld()

        assertThrows(IOException::class.java) {
            PackageRemoteMaintenanceLock.acquire(
                store = store,
                scope = scope,
                holder = "device-B",
                reason = "rebase",
                ttlMillis = 10_000L,
                clock = { now.get() },
            )
        }

        // After expiry, device-B can take over via CAS
        now.set(12_000L)
        val lease2 = PackageRemoteMaintenanceLock.acquire(
            store = store,
            scope = scope,
            holder = "device-B",
            reason = "rebase",
            ttlMillis = 10_000L,
            clock = { now.get() },
        )
        lease2.assertHeld()
        assertThrows(IOException::class.java) { lease1.assertHeld() }

        lease2.close()
        assertTrue(store.files.isEmpty())
    }
}
