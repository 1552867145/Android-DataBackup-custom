package com.xayah.core.util

import java.util.UUID

/**
 * Runtime capability probe for create-only (`writeNewTextStrict`) and conditional replace
 * (`replaceTextIfMatchStrict`) semantics on any [SnapshotRemoteStore] backend (M5).
 */
object SnapshotStoreCapabilityProbe {
    data class Report(
        val createOnlyVerified: Boolean,
        val conditionalReplaceVerified: Boolean,
        val details: List<String>,
    ) {
        val allVerified: Boolean get() = createOnlyVerified && conditionalReplaceVerified
    }

    fun probe(store: SnapshotRemoteStore, remote: String): Report {
        val base = remote.trimEnd('/')
        val dir = "$base/.databackup"
        val path = "$dir/.capability-probe-${UUID.randomUUID()}.json"
        val details = mutableListOf<String>()
        var createOnlyOk = false
        var conditionalOk = false
        val v1 = """{"probe":"v1"}"""
        val v2 = """{"probe":"v2"}"""
        val v3 = """{"probe":"v3"}"""
        try {
            store.mkdirsStrict(dir)
            store.writeNewTextStrict(path, v1)
            val duplicateRejected = try {
                store.writeNewTextStrict(path, v2)
                false
            } catch (_: Exception) {
                true
            }
            if (duplicateRejected && store.readTextStrict(path) == v1) {
                createOnlyOk = true
            } else {
                details += "create-only 未拒绝覆盖或内容被改写"
            }

            val staleRejected = try {
                store.replaceTextIfMatchStrict(path, v2, v3)
                false
            } catch (_: Exception) {
                true
            }
            val matchAccepted = try {
                store.replaceTextIfMatchStrict(path, v1, v2)
                store.readTextStrict(path) == v2
            } catch (e: Exception) {
                details += "条件写匹配时失败：${e.message}"
                false
            }
            if (staleRejected && matchAccepted) {
                conditionalOk = true
            } else if (!staleRejected) {
                details += "条件写未拒绝陈旧 expectedText"
            }
        } catch (e: Exception) {
            details += "能力探针异常：${e.message ?: e.javaClass.simpleName}"
        } finally {
            runCatching { store.deleteFileStrict(path) }
        }
        return Report(createOnlyOk, conditionalOk, details)
    }
}
