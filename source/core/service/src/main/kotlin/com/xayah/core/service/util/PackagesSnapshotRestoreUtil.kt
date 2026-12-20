package com.xayah.core.service.util

import android.os.ParcelFileDescriptor
import com.xayah.core.data.util.srcDir
import com.xayah.core.datastore.readCleanRestoring
import com.xayah.core.model.DataType
import com.xayah.core.model.OperationState
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.TaskDetailPackageEntity
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageLogicalSnapshotStore
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.command.SELinux
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import java.io.File
import java.io.Writer
import java.util.UUID
import javax.inject.Inject
import kotlin.coroutines.coroutineContext

/**
 * Work backwards through the manifests to resolve the final name of each surviving member.
 * Old versions are checked but never materialized. Memory does not grow by a full file tree per step.
 */
object PackageSnapshotReplay {
    /** Stream the filtered v1/v2 install manifest directly to [writer] without materializing a full String. */
    fun writeInstallManifest(
        logical: Logical.Manifest?,
        latest: Chain.SnapshotManifest?,
        writer: Writer,
        hasExclusions: Boolean = true,
        include: (String) -> Boolean = { true },
    ) {
        if (logical != null) {
            val target = if (!hasExclusions) logical else {
                val sources = logical.sources.filter { include(it.path) }
                val used = sources.map { it.objectId }.toSet()
                logical.copy(
                    entries = logical.entries.filter { include(it.path) },
                    sources = sources,
                    objects = logical.objects.filter { it.objectId in used },
                    catalogs = logical.catalogs.filter { it.objectId in used },
                )
            }
            Logical.writeManifest(target, writer)
        } else {
            val manifest = requireNotNull(latest)
            val target = if (!hasExclusions) manifest else manifest.copy(entries = manifest.entries.filter { include(it.path) })
            Chain.writeManifest(target, writer)
        }
    }

    suspend fun replay(
        latest: Logical.Manifest, type: DataType, pkg: String,
        load: (Logical.CatalogRef) -> Logical.MemberCatalog?,
        include: (String) -> Boolean = { true },
        consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit,
    ) {
        PackageSnapshotPlan.validate(latest, type, pkg)
        // Validate every catalog before reading any archive. Dead original members still have
        // to be consumed and checked, but never receive a filesystem destination.
        val objects = Logical.replayPlan(latest, load)
        for (obj in objects) consume(obj.`object`, obj.members.map { member ->
            member.copy(destination = member.destination?.takeIf(include))
        })
    }

    suspend fun replay(
        latest: Chain.SnapshotManifest, type: DataType, pkg: String,
        load: (String) -> Chain.SnapshotManifest?,
        include: (String) -> Boolean = { true },
        consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit,
    ) {
        PackageSnapshotPlan.validate(latest, type, pkg)
        val pending = latest.entries.filter { it.type == Chain.EntryType.FILE && include(it.path) }
            .associate { it.path to it.path }.toMutableMap()
        val seen = mutableSetOf<String>()
        var current = latest
        while (true) {
            require(seen.add(current.snapshotId)) { "Snapshot cycle" }
            val parent = current.parentSnapshotId?.let { id ->
                requireNotNull(load(id)) { "Missing parent: $id" }.also {
                    check(it.snapshotId == id && it.compressionType == current.compressionType)
                }
            }
            val plan = PackageSnapshotPlan.create(parent, current.entries, type, pkg, current.compressionType)
            val obj = if (parent == null) {
                require(current.deltaSteps.isEmpty()) { "Base contains deltas" }
                current.base
            } else {
                require(current.base == parent.base && current.deltaSteps.dropLast(1) == parent.deltaSteps)
                val step = current.deltaSteps.last()
                require(step.sequence == parent.deltaSteps.size + 1)
                require(step.moves == plan.moves && step.tombstones == plan.tombstones) { "Invalid snapshot path operations" }
                require((step.`object` != null) == plan.files.isNotEmpty()) { "Delta payload mismatch" }
                step.`object`
            }
            if (obj != null) {
                consume(obj, plan.files.map { file ->
                    SnapshotTar.Member(file.path, file.size, requireNotNull(file.contentSha256), pending.remove(file.path))
                })
            }
            if (parent == null) break
            // Changed-and-renamed files were already consumed. Tombstoned paths have no destination.
            for (move in plan.moves) {
                val destination = pending.remove(move.to) ?: continue
                check(pending.put(move.from, destination) == null)
            }
            current = parent
        }
        check(pending.isEmpty()) { "Unresolved snapshot files" }
    }
}

internal class PackagesSnapshotRestoreUtil @Inject constructor(
    private val root: RemoteRootService,
    private val restore: PackagesRestoreUtil,
) {
    suspend fun resolveRestoreHead(
        store: SnapshotRemoteStore, remote: String, versionDir: String, p: PackageEntity,
    ): Chain.SnapshotHead? = withContext(Dispatchers.IO) {
        val rootDir = Chain.packagesRoot(remote, p.packageName, p.userId)
        val coordinator = SnapshotCommitCoordinator(store, rootDir)
        val current = if (p.preserveId == 0L) coordinator.readHead() else null
        val version = SnapshotCommitCoordinator(store, versionDir).readHead()
        version ?: current
    }

    /** False only for a genuine legacy backup. Network errors and corrupt heads are terminal. */
    suspend fun tryRestore(
        store: SnapshotRemoteStore, remote: String, versionDir: String, userId: Int,
        p: PackageEntity, type: DataType, task: TaskDetailPackageEntity,
        pinnedHead: Chain.SnapshotHead? = null,
        hasPinnedHead: Boolean = false,
    ): Boolean = withContext(Dispatchers.IO) {
        with(restore) {
            try {
                if (!p.getDataSelected(type)) {
                    task.updateInfo(type, OperationState.SKIP)
                    return@withContext true
                }
                val pkg = p.packageName
                val rootDir = Chain.packagesRoot(remote, pkg, p.userId)
                val coordinator = SnapshotCommitCoordinator(store, rootDir)
                val logicalStore = PackageLogicalSnapshotStore(store, rootDir)
                // A preserved (or later unprotected) config is pinned to its published version.
                // A partially completed newer backup must not supersede that version on restore.
                val selected = if (hasPinnedHead) pinnedHead else {
                    val current = if (p.preserveId == 0L) coordinator.readHead() else null
                    val version = SnapshotCommitCoordinator(store, versionDir).readHead()
                    version ?: current
                }
                val id = selected?.snapshots?.get(type.type) ?: return@withContext false
                task.updateInfo(type, OperationState.DOWNLOADING)
                val representationId = selected.representations[type.type]
                val logical = representationId?.let {
                    requireNotNull(logicalStore.readRepresentation(it)) { "Missing representation: $it" }.also { manifest ->
                        require(manifest.snapshotId == id) { "Representation snapshot mismatch: $it" }
                        PackageSnapshotPlan.validate(manifest, type, pkg)
                    }
                }
                val latest = if (logical == null) requireNotNull(coordinator.readManifest(id)) { "Missing snapshot: $id" } else null
                val compression = logical?.compressionType ?: requireNotNull(latest).compressionType
                val chainBytes = logical?.objects?.sumOf { it.totalSize } ?: requireNotNull(latest).chainBytes()
                val rules = PackagesSnapshotRules.forType(type)
                val extras = restoreExclusions(type, pkg) - rules.exclusions(pkg).toSet()
                fun include(path: String) = extras.none {
                    if (it.startsWith("$pkg/")) {
                        val relative = it.removePrefix("$pkg/")
                        path == relative || path.startsWith("$relative/")
                    } else it in path.split('/')
                }
                val uid = targetUid(pkg, userId)
                val parent = type.srcDir(userId)
                val dst = "$parent/$pkg"
                val external = type != DataType.PACKAGE_USER && type != DataType.PACKAGE_USER_DE
                val gid = if (external) root.getUidGid(parent).second.toInt() else uid
                check(gid >= 0) { "Missing target group" }
                val originalContext = SELinux.getContext(dst).let { if (it.isSuccess) it.outString else "" }
                val stage = "$parent/.databackup-${UUID.randomUUID()}"
                check(root.createSnapshotStage(stage)) { "Cannot create private stage under $parent" }
                var keepStage = false
                try {
                    val consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit = { obj, members ->
                        withDescriptor({ out -> SnapshotTar.writePlan(out, members) }) { plan ->
                            extract(coordinator, obj, compression, stage, plan)
                        }
                    }
                    if (logical != null) PackageSnapshotReplay.replay(logical, type, pkg, logicalStore::readCatalog, ::include, consume)
                    else PackageSnapshotReplay.replay(requireNotNull(latest), type, pkg, coordinator::readManifest, ::include, consume)
                    coroutineContext.ensureActive()
                    task.updateInfo(type, OperationState.PROCESSING, bytes = chainBytes)
                    val clean = context.readCleanRestoring().first()
                    withContext(NonCancellable) {
                        withDescriptor({ out ->
                            out.bufferedWriter(Charsets.UTF_8).use { writer ->
                                PackageSnapshotReplay.writeInstallManifest(
                                    logical = logical,
                                    latest = latest,
                                    writer = writer,
                                    hasExclusions = extras.isNotEmpty(),
                                    include = ::include,
                                )
                            }
                        }) { fd ->
                            // Never delete the only rollback copy on Binder failure.
                            keepStage = true
                            check(root.installSnapshotTree(stage, dst, fd, clean, rules.roots, uid, gid))
                        }
                        var success = false
                        try {
                            val result = finishOwnership(type, userId, uid, dstDir = parent, dst = dst, pathContext = originalContext)
                            check(result.isSuccess) { "Ownership/SELinux: ${result.outString.take(300)}" }
                            success = true
                        } finally {
                            check(root.finishSnapshotInstall(stage, success)) { "Lost snapshot transaction" }
                            keepStage = false
                        }
                    }
                    task.updateInfo(type, OperationState.DONE,
                        log = "Verified and restored snapshot $id representation=${representationId ?: "v1"} downloadedObjectBytes=$chainBytes", content = "100%")
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    if (keepStage) error("${e.message}. Recovery directory: $stage")
                    throw e
                } finally {
                    if (!keepStage) withContext(NonCancellable) { root.deletePathStrict(stage) }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                task.updateInfo(type, OperationState.ERROR, log = "Snapshot restore: ${e.message ?: e.javaClass.simpleName}")
            }
            true
        }
    }

    private suspend fun targetUid(pkg: String, userId: Int): Int {
        require(userId >= 0)
        repeat(21) { attempt ->
            if (attempt > 0) delay(500)
            val uid = root.getPackageUid(pkg, userId)
            if (uid > 0) return uid
        }
        error("Package not installed: $pkg")
    }

    private suspend fun withDescriptor(
        write: (java.io.OutputStream) -> Unit, use: suspend (ParcelFileDescriptor) -> Unit,
    ) {
        val file = File.createTempFile("snapshot-plan", ".tmp", restore.context.cacheDir)
        try {
            file.outputStream().use(write)
            ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY).use { use(it) }
        } finally {
            file.delete()
        }
    }

    private suspend fun extract(
        coordinator: SnapshotCommitCoordinator, obj: Chain.SnapshotObject, compression: String,
        stage: String, plan: ParcelFileDescriptor,
    ) = coroutineScope {
        val (input, output) = ParcelFileDescriptor.createPipe()
        val reader = async(Dispatchers.IO) {
            // Closing this end in the parent after Binder returns also unblocks a failed producer.
            input.use { check(root.extractSnapshotStream(it, plan, stage, compression)) { "Invalid snapshot archive" } }
        }
        try {
            val job = coroutineContext
            ParcelFileDescriptor.AutoCloseOutputStream(output).use { sink ->
                coordinator.verifyObjectRemote(obj, compression, sink) { _, _ -> job.ensureActive() }
            }
            reader.await()
        } catch (e: Throwable) {
            runCatching { output.close() }
            runCatching { input.close() }
            reader.cancel()
            throw e
        } finally {
            runCatching { input.close() }
            runCatching { output.close() }
        }
    }
}
