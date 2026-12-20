package com.xayah.core.util

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.File
import java.io.IOException
import java.io.InputStream

class SnapshotStoreCapabilityProbeTest {
    private class FakeStore(
        private val enforceCreateOnly: Boolean,
        private val enforceCas: Boolean,
    ) : SnapshotRemoteStore {
        val files = linkedMapOf<String, String>()
        override fun existsStrict(path: String): Boolean = path.trim('/') in files
        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? = null
        override fun readTextStrict(path: String): String? = files[path.trim('/')]
        override fun openInputStreamStrict(path: String): InputStream? = files[path.trim('/')]?.let { ByteArrayInputStream(it.toByteArray()) }
        override fun writeNewTextStrict(path: String, text: String) {
            val k = path.trim('/')
            if (enforceCreateOnly && k in files) throw IOException("412")
            files[k] = text
        }
        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) = throw UnsupportedOperationException()
        override fun replaceTextStrict(path: String, text: String) { files[path.trim('/')] = text }
        override fun replaceTextIfMatchStrict(path: String, expectedText: String?, text: String) {
            val k = path.trim('/')
            if (enforceCas && files[k] != expectedText) throw IOException("412")
            files[k] = text
        }
        override fun deleteDirRecursivelyStrict(path: String) = throw UnsupportedOperationException()
        override fun deleteFileStrict(path: String) { files.remove(path.trim('/')) }
        override fun mkdirsStrict(path: String) {}
    }

    @Test
    fun `probe passes on strict backend and cleans up probe file`() {
        val store = FakeStore(enforceCreateOnly = true, enforceCas = true)
        val report = SnapshotStoreCapabilityProbe.probe(store, "remote")
        assertTrue(report.allVerified)
        assertTrue(store.files.isEmpty())
    }

    @Test
    fun `probe detects missing create-only or CAS enforcement`() {
        val weakCreate = SnapshotStoreCapabilityProbe.probe(FakeStore(enforceCreateOnly = false, enforceCas = true), "remote")
        assertFalse(weakCreate.createOnlyVerified)
        assertFalse(weakCreate.allVerified)

        val weakCas = SnapshotStoreCapabilityProbe.probe(FakeStore(enforceCreateOnly = true, enforceCas = false), "remote")
        assertFalse(weakCas.conditionalReplaceVerified)
        assertFalse(weakCas.allVerified)
    }
}
