package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.StringReader

class PackageMaintenanceManifestReaderTest {
    private val validHash = "a".repeat(64)

    private fun manifestJson(entriesJson: String): String = """
        {
          "schemaVersion": 1,
          "snapshotId": "snap-1",
          "dataType": "user",
          "createdAt": 1700000000000,
          "parentSnapshotId": null,
          "archivePrefix": "user",
          "compressionType": "TAR",
          "exclusionList": [],
          "base": {
            "objectId": "obj-1",
            "archiveName": "user.tar",
            "md5": "${"0".repeat(32)}",
            "totalSize": 10,
            "parts": [{"name": "user.tar", "size": 10}]
          },
          "deltaSteps": [],
          "entries": [$entriesJson]
        }
    """.trimIndent()

    @Test
    fun acceptsNegativeMtimeAbsoluteSymlinkAndImplicitParentDirectory() {
        val json = manifestJson(
            """
            {"path":"implicit/dir/file.bin","type":"FILE","size":10,"mtime":-86400,"mode":420,"uid":1000,"gid":1000,"contentSha256":"$validHash"},
            {"path":"implicit/dir/abs_link","type":"SYMLINK","size":0,"mtime":-1,"mode":511,"uid":1000,"gid":1000,"symlinkTarget":"/system/bin/sh"}
            """.trimIndent()
        )
        val summary = PackageMaintenanceManifestReader.read(StringReader(json))
        assertEquals(2L, summary.entryCount)
        assertEquals(1L, summary.fileCount)
        assertEquals(10L, summary.fileBytes)
    }

    @Test
    fun rejectsEntryBelowFileOrSymlinkAncestor() {
        val belowFile = manifestJson(
            """
            {"path":"a","type":"FILE","size":1,"mtime":1,"mode":420,"uid":0,"gid":0,"contentSha256":"$validHash"},
            {"path":"a/b","type":"FILE","size":1,"mtime":1,"mode":420,"uid":0,"gid":0,"contentSha256":"$validHash"}
            """.trimIndent()
        )
        assertThrows(IllegalArgumentException::class.java) {
            PackageMaintenanceManifestReader.read(StringReader(belowFile))
        }

        val belowSymlink = manifestJson(
            """
            {"path":"link","type":"SYMLINK","size":0,"mtime":1,"mode":511,"uid":0,"gid":0,"symlinkTarget":"/etc"},
            {"path":"link/child","type":"FILE","size":1,"mtime":1,"mode":420,"uid":0,"gid":0,"contentSha256":"$validHash"}
            """.trimIndent()
        )
        assertThrows(IllegalArgumentException::class.java) {
            PackageMaintenanceManifestReader.read(StringReader(belowSymlink))
        }
    }

    @Test
    fun rejectsRelativeSymlinkEscapingSnapshotRoot() {
        val escaping = manifestJson(
            """
            {"path":"dir/link","type":"SYMLINK","size":0,"mtime":1,"mode":511,"uid":0,"gid":0,"symlinkTarget":"../../outside"}
            """.trimIndent()
        )
        assertThrows(IllegalArgumentException::class.java) {
            PackageMaintenanceManifestReader.read(StringReader(escaping))
        }
    }
}
