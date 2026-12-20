package com.xayah.core.util

import org.junit.Assert.*
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream

class PackageGcRestoreGuardTest {
    private val remote = "codex-phase4-isolated"
    private val pkg = "com.codex.gctest"
    private val root = FileSnapshotChainUtil.packagesRoot(remote, pkg, 0)
    private val history = "$remote/apps/$pkg/user_0@100"
    private val current = "$remote/apps/$pkg/user_0"
    private class Store : PackageMaintenanceReadStore {
        val data = mutableMapOf<String, ByteArray>()
        val opens = mutableListOf<String>()
        var failure: IOException? = null
        override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? =
            throw AssertionError("Restore retirement lookup must not list remote directories")
        override fun openMetadata(path: String): InputStream? {
            assertTrue(path.endsWith("/maintenance/gc-state.json"))
            assertFalse(path.contains("/objects/"))
            opens += path
            failure?.let { throw it }
            return data[path]?.let(::ByteArrayInputStream)
        }
    }
    private fun state(retired: Set<String> = setOf(history)) = PackageGcCoordinator.State(
        scope = root, retiredSnapshotIds = setOf("old"), retiredVersionDirs = retired,
    )
    private fun put(store: Store, value: PackageGcCoordinator.State = state()) {
        store.data["$root/maintenance/gc-state.json"] = PackageGcCoordinator.serializeState(value).toByteArray()
    }
    private fun expectFailure(block: () -> Unit) {
        try { block(); fail("Invalid retirement metadata/version accepted") } catch (error: Exception) { assertNotNull(error.message) }
    }

    @Test fun retiredVersionIsRejectedBeforeArchiveAccess() {
        val store = Store(); put(store)
        val guard = PackageGcRestoreGuard(store, remote)
        assertTrue(guard.isRetiredVersion(pkg, 0, history))
        expectFailure { guard.requireActiveVersion(pkg, 0, history) }
        assertEquals(listOf("$root/maintenance/gc-state.json"), store.opens)
    }
    @Test fun activeCurrentVersionAndProtectedHistoryRemainAvailable() {
        val store = Store(); put(store)
        val guard = PackageGcRestoreGuard(store, remote)
        assertFalse(guard.isRetiredVersion(pkg, 0, current))
        guard.requireActiveVersion(pkg, 0, "$remote/apps/$pkg/user_0@200")
        assertEquals(1, store.opens.size)
    }
    @Test fun missingStateIsLegacyAndNegativeLookupIsCached() {
        val store = Store(); val guard = PackageGcRestoreGuard(store, remote)
        guard.requireActiveVersion(pkg, 0, history)
        guard.requireActiveVersion(pkg, 0, current)
        assertEquals(1, store.opens.size)
    }
    @Test fun malformedOrDuplicateStateNeverFallsBackToLegacy() {
        val store = Store()
        val text = PackageGcCoordinator.serializeState(state())
        for (bad in listOf(text.dropLast(5), text + "{}", text.replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"schemaVersion\":1"))) {
            store.data["$root/maintenance/gc-state.json"] = bad.toByteArray()
            expectFailure { PackageGcRestoreGuard(store, remote).requireActiveVersion(pkg, 0, current) }
        }
    }
    @Test fun stateScopeMustMatchExactPackageAndSourceUser() {
        val store = Store(); put(store, state().copy(scope = FileSnapshotChainUtil.packagesRoot(remote, "com.other.app", 0)))
        expectFailure { PackageGcRestoreGuard(store, remote).requireActiveVersion(pkg, 0, current) }
        assertEquals(listOf("$root/maintenance/gc-state.json"), store.opens)
    }
    @Test fun traversalCallerIsRejectedWithoutAnyMetadataRead() {
        val store = Store(); val guard = PackageGcRestoreGuard(store, remote)
        for (path in listOf("$remote/apps/../$pkg/user_0@100", "$remote/apps/$pkg/user_0@100/child", "$remote/apps/$pkg/user_0@100\\evil")) {
            expectFailure { guard.requireActiveVersion(pkg, 0, path) }
        }
        assertTrue(store.opens.isEmpty())
    }
    @Test fun foreignPackageOrSourceUserIsRejectedWithoutRead() {
        val store = Store(); val guard = PackageGcRestoreGuard(store, remote)
        for (path in listOf("$remote/apps/com.other.app/user_0@100", "$remote/apps/$pkg/user_1@100", "another/apps/$pkg/user_0@100")) {
            expectFailure { guard.requireActiveVersion(pkg, 0, path) }
        }
        assertTrue(store.opens.isEmpty())
    }
    @Test fun currentVersionCanNeverBeMarkedRetired() {
        val store = Store(); put(store, state(setOf(current)))
        expectFailure { PackageGcRestoreGuard(store, remote).requireActiveVersion(pkg, 0, current) }
    }
    @Test fun retirementTraversalAndForeignPathsAreInvalid() {
        val store = Store()
        for (path in listOf("$remote/apps/$pkg/../user_0@100", "$remote/apps/com.other.app/user_0@100", "$remote/apps/$pkg/user_1@100")) {
            // Create valid envelope directly: parseState must still apply its own path validation.
            val text = PackageGcCoordinator.serializeState(state()).replace(history, path)
            store.data["$root/maintenance/gc-state.json"] = text.toByteArray()
            expectFailure { PackageGcRestoreGuard(store, remote).requireActiveVersion(pkg, 0, current) }
        }
    }
    @Test fun invalidUtf8AndOversizedStateBlockRestore() {
        val store = Store(); store.data["$root/maintenance/gc-state.json"] = byteArrayOf(0xc3.toByte(), 0x28)
        expectFailure { PackageGcRestoreGuard(store, remote).requireActiveVersion(pkg, 0, current) }
        put(store)
        expectFailure { PackageGcRestoreGuard(store, remote, 8).requireActiveVersion(pkg, 0, current) }
    }
    @Test fun transportFailureIsNotCachedAndCanRecoverOnRetry() {
        val store = Store(); store.failure = IOException("interrupted response")
        val guard = PackageGcRestoreGuard(store, remote)
        expectFailure { guard.requireActiveVersion(pkg, 0, history) }
        expectFailure { guard.requireActiveVersion(pkg, 0, current) }
        assertEquals(2, store.opens.size)
        store.failure = null
        put(store, state(emptySet()))
        guard.requireActiveVersion(pkg, 0, current)
        assertEquals(3, store.opens.size)
    }
    @Test fun freshRestoreTaskSeesReactivationAndLabelPathsAreSupported() {
        val store = Store(); val labelled = "$remote/apps/微信_$pkg/user_0@100"
        put(store, state(setOf(labelled)))
        assertTrue(PackageGcRestoreGuard(store, remote).isRetiredVersion(pkg, 0, "/$labelled"))
        put(store, state(emptySet()))
        PackageGcRestoreGuard(store, remote).requireActiveVersion(pkg, 0, labelled)
        assertEquals(2, store.opens.size)
    }
}
