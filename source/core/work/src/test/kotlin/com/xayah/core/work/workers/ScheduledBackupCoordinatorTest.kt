package com.xayah.core.work.workers

import com.xayah.core.model.CompressionType
import com.xayah.core.model.OpType
import com.xayah.core.model.database.MediaEntity
import com.xayah.core.model.database.MediaExtraInfo
import com.xayah.core.model.database.MediaIndexInfo
import com.xayah.core.model.database.MediaInfo
import com.xayah.core.model.database.PackageDataStates
import com.xayah.core.model.database.PackageDataStats
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.PackageExtraInfo
import com.xayah.core.model.database.PackageIndexInfo
import com.xayah.core.model.database.PackageInfo
import com.xayah.core.model.database.PackageStorageStats
import com.xayah.core.service.BackupSelectionScope
import com.xayah.core.service.ProcessingServiceBusyException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class ScheduledBackupCoordinatorTest {
    private fun pkg(id: Long, name: String) = PackageEntity(
        id = id,
        indexInfo = PackageIndexInfo(
            opType = OpType.BACKUP,
            packageName = name,
            userId = 0,
            compressionType = CompressionType.ZSTD,
            preserveId = 0L,
            cloud = "",
            backupDir = "",
        ),
        packageInfo = PackageInfo(
            label = name,
            versionName = "1.0",
            versionCode = 1L,
            flags = 0,
            firstInstallTime = 0L,
            lastUpdateTime = 0L,
        ),
        extraInfo = PackageExtraInfo(
            uid = 10000 + id.toInt(),
            hasKeystore = false,
            permissions = emptyList(),
            ssaid = "",
            lastBackupTime = 0L,
            blocked = false,
            activated = false,
            firstUpdated = true,
            enabled = true,
        ),
        dataStates = PackageDataStates(),
        storageStats = PackageStorageStats(),
        dataStats = PackageDataStats(),
        displayStats = PackageDataStats(),
    )

    private fun media(id: Long, name: String) = MediaEntity(
        id = id,
        indexInfo = MediaIndexInfo(
            opType = OpType.BACKUP,
            name = name,
            compressionType = CompressionType.TAR,
            preserveId = 0L,
            cloud = "",
            backupDir = "",
        ),
        mediaInfo = MediaInfo(
            path = "/storage/emulated/0/$name",
            dataBytes = 0L,
            displayBytes = 0L,
        ),
        extraInfo = MediaExtraInfo(
            lastBackupTime = 0L,
            blocked = false,
            activated = false,
            existed = true,
        ),
    )

    @Test
    fun `concurrent schedules serialize admission and reject second as Busy without scope cross-contamination`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val processing = AtomicBoolean(false)
        val firstInInit = CompletableDeferred<Unit>()
        val allowFirstInitFinish = CompletableDeferred<Unit>()
        val allowFirstRunFinish = CompletableDeferred<Unit>()

        val planAPackage = pkg(1L, "com.plan.a")
        val planBPackage = pkg(2L, "com.plan.b")
        val executedScopes = mutableListOf<String>()
        var planBAdmitted = false
        var planBResolved = false
        var planBInitialized = false

        val planA = async(Dispatchers.Default) {
            coordinator.executeSerialized(
                hasProcessingTask = { processing.get() },
                phases = listOf(
                    ScheduledBackupCoordinator.PhaseSpec(
                        label = "应用A",
                        resolveScope = { BackupSelectionScope.ExplicitPackages(listOf(planAPackage)) },
                        initialize = { scope ->
                            firstInInit.complete(Unit)
                            allowFirstInitFinish.await()
                            processing.set(true)
                            val names = (scope as BackupSelectionScope.ExplicitPackages).packages.map { it.packageName }
                            executedScopes.addAll(names)
                            101L
                        },
                        runInitialized = { taskId ->
                            assertEquals(101L, taskId)
                            allowFirstRunFinish.await()
                            processing.set(false)
                        },
                        cleanup = { _, _ -> },
                    )
                ),
            )
        }

        firstInInit.await()

        val planB = async(Dispatchers.Default) {
            coordinator.executeSerialized(
                hasProcessingTask = { processing.get() },
                onAdmitted = { planBAdmitted = true },
                phases = listOf(
                    ScheduledBackupCoordinator.PhaseSpec(
                        label = "应用B",
                        resolveScope = {
                            planBResolved = true
                            BackupSelectionScope.ExplicitPackages(listOf(planBPackage))
                        },
                        initialize = {
                            planBInitialized = true
                            202L
                        },
                        runInitialized = {},
                        cleanup = { _, _ -> },
                    )
                ),
            )
        }

        allowFirstInitFinish.complete(Unit)
        // Wait for Plan B to observe Busy while Plan A is guaranteed still active in runInitialized.
        val outcomeB = planB.await()
        allowFirstRunFinish.complete(Unit)
        val outcomeA = planA.await()

        assertTrue(outcomeA is ScheduledBackupCoordinator.Outcome.Executed && outcomeA.result.isSuccess)
        assertEquals(ScheduledBackupCoordinator.Outcome.Busy, outcomeB)
        assertFalse(planBAdmitted)
        assertFalse(planBResolved)
        assertFalse(planBInitialized)
        assertEquals(listOf("com.plan.a"), executedScopes)

        // Once Plan A finishes, Plan B can execute with its own isolated scope.
        val retryB = coordinator.executeSerialized(
            hasProcessingTask = { processing.get() },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用B",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(listOf(planBPackage)) },
                    initialize = { scope ->
                        processing.set(true)
                        val names = (scope as BackupSelectionScope.ExplicitPackages).packages.map { it.packageName }
                        executedScopes.addAll(names)
                        202L
                    },
                    runInitialized = { processing.set(false) },
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertTrue(retryB is ScheduledBackupCoordinator.Outcome.Executed && retryB.result.isSuccess)
        assertEquals(listOf("com.plan.a", "com.plan.b"), executedScopes)
    }

    @Test
    fun `pre-existing processing task returns Busy without invoking onAdmitted resolveScope or initialize`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        var onAdmittedCalled = false
        var resolveCalled = false
        var initCalled = false
        var cleanupCalled = false

        val outcome = coordinator.executeSerialized(
            hasProcessingTask = { true },
            onAdmitted = { onAdmittedCalled = true },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = {
                        resolveCalled = true
                        BackupSelectionScope.ExplicitPackages(emptyList())
                    },
                    initialize = {
                        initCalled = true
                        1L
                    },
                    runInitialized = {},
                    cleanup = { _, _ -> cleanupCalled = true },
                )
            ),
        )

        assertEquals(ScheduledBackupCoordinator.Outcome.Busy, outcome)
        assertFalse(onAdmittedCalled)
        assertFalse(resolveCalled)
        assertFalse(initCalled)
        assertFalse(cleanupCalled)

        // Empty phases list also honors hasProcessingTask().
        assertEquals(
            ScheduledBackupCoordinator.Outcome.Busy,
            coordinator.executeSerialized(hasProcessingTask = { true }, phases = emptyList()),
        )
        val emptySuccess = coordinator.executeSerialized(hasProcessingTask = { false }, phases = emptyList())
        assertTrue(emptySuccess is ScheduledBackupCoordinator.Outcome.Executed && emptySuccess.result.isSuccess)
    }

    @Test
    fun `multi-phase run blocks competing schedule between phase 0 and phase 1`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val processing = AtomicBoolean(false)
        val inGapBetweenPhases = CompletableDeferred<Unit>()
        val resumePhase1 = CompletableDeferred<Unit>()
        val events = mutableListOf<String>()

        val planA = async(Dispatchers.Default) {
            coordinator.executeSerialized(
                hasProcessingTask = { processing.get() },
                phases = listOf(
                    ScheduledBackupCoordinator.PhaseSpec(
                        label = "应用",
                        resolveScope = { BackupSelectionScope.ExplicitPackages(listOf(pkg(1L, "com.a"))) },
                        initialize = {
                            processing.set(true)
                            events.add("phase0:init")
                            11L
                        },
                        runInitialized = {
                            events.add("phase0:run")
                            processing.set(false)
                        },
                        cleanup = { taskId, failed ->
                            events.add("phase0:cleanup:$taskId:$failed")
                            // Now processing == false, simulating the exact gap before phase 1 starts.
                            inGapBetweenPhases.complete(Unit)
                            resumePhase1.await()
                        },
                    ),
                    ScheduledBackupCoordinator.PhaseSpec(
                        label = "文件",
                        resolveScope = { BackupSelectionScope.ExplicitMedia(listOf(media(2L, "Pictures"))) },
                        initialize = {
                            processing.set(true)
                            events.add("phase1:init")
                            12L
                        },
                        runInitialized = {
                            events.add("phase1:run")
                            processing.set(false)
                        },
                        cleanup = { taskId, failed ->
                            events.add("phase1:cleanup:$taskId:$failed")
                        },
                    ),
                ),
            )
        }

        inGapBetweenPhases.await()

        // Even though hasProcessingTask() is false in the gap, activeRun blocks Plan B.
        val competingOutcome = coordinator.executeSerialized(
            hasProcessingTask = { processing.get() },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "竞争计划",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 99L },
                    runInitialized = {},
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertEquals(ScheduledBackupCoordinator.Outcome.Busy, competingOutcome)

        resumePhase1.complete(Unit)
        val outcomeA = planA.await()
        assertTrue(outcomeA is ScheduledBackupCoordinator.Outcome.Executed && outcomeA.result.isSuccess)
        assertEquals(
            listOf(
                "phase0:init",
                "phase0:run",
                "phase0:cleanup:11:false",
                "phase1:init",
                "phase1:run",
                "phase1:cleanup:12:false",
            ),
            events,
        )
    }

    @Test
    fun `external processing task appearing before phase 1 aborts phase 1 and runs cleanup once`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val externalTaskActive = AtomicBoolean(false)
        var phase1Resolved = false
        var phase1Initialized = false
        var phase1Ran = false
        val phase1Cleanups = mutableListOf<Pair<Long?, Boolean>>()

        val outcome = coordinator.executeSerialized(
            hasProcessingTask = { externalTaskActive.get() },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(listOf(pkg(1L, "com.a"))) },
                    initialize = { 10L },
                    runInitialized = { externalTaskActive.set(true) },
                    cleanup = { _, _ -> },
                ),
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "文件",
                    resolveScope = {
                        phase1Resolved = true
                        BackupSelectionScope.ExplicitMedia(emptyList())
                    },
                    initialize = {
                        phase1Initialized = true
                        20L
                    },
                    runInitialized = { phase1Ran = true },
                    cleanup = { taskId, failed -> phase1Cleanups.add(taskId to failed) },
                ),
            ),
        )

        assertTrue(outcome is ScheduledBackupCoordinator.Outcome.Executed && outcome.result.isFailure)
        assertTrue((outcome as ScheduledBackupCoordinator.Outcome.Executed).result.exceptionOrNull() is IOException)
        assertFalse(phase1Resolved)
        assertFalse(phase1Initialized)
        assertFalse(phase1Ran)
        assertEquals(listOf(null to true), phase1Cleanups)

        // activeRun is released; once the external task ends, a subsequent schedule succeeds.
        externalTaskActive.set(false)
        val followUp = coordinator.executeSerialized(
            hasProcessingTask = { externalTaskActive.get() },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "后续计划",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 30L },
                    runInitialized = {},
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertTrue(followUp is ScheduledBackupCoordinator.Outcome.Executed && followUp.result.isSuccess)
    }

    @Test
    fun `failure during initialize runs cleanup once and releases activeRun`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val cleanups = mutableListOf<Pair<Long?, Boolean>>()
        var runCalled = false

        val outcome = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { throw IOException("init failure") },
                    runInitialized = { runCalled = true },
                    cleanup = { taskId, failed -> cleanups.add(taskId to failed) },
                )
            ),
        )

        assertTrue(outcome is ScheduledBackupCoordinator.Outcome.Executed && outcome.result.isFailure)
        assertFalse(runCalled)
        assertEquals(listOf(null to true), cleanups)

        // Subsequent run is not blocked.
        val next = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 1L },
                    runInitialized = {},
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertTrue(next is ScheduledBackupCoordinator.Outcome.Executed && next.result.isSuccess)
    }

    @Test
    fun `ProcessingServiceBusyException during phase 0 initialize returns Busy cleans up once and releases activeRun`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val cleanups = mutableListOf<Pair<Long?, Boolean>>()
        var runCalled = false

        val outcome = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { throw ProcessingServiceBusyException("service already initialized") },
                    runInitialized = { runCalled = true },
                    cleanup = { taskId, failed -> cleanups.add(taskId to failed) },
                )
            ),
        )

        assertEquals(ScheduledBackupCoordinator.Outcome.Busy, outcome)
        assertFalse(runCalled)
        assertEquals(listOf(null to true), cleanups)

        // Subsequent run acquires admissionMutex without deadlock and succeeds.
        val next = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 2L },
                    runInitialized = {},
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertTrue(next is ScheduledBackupCoordinator.Outcome.Executed && next.result.isSuccess)
    }

    @Test
    fun `failure during runInitialized runs cleanup once with taskId and failedBeforeCompletion true`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val cleanups = mutableListOf<Pair<Long?, Boolean>>()

        val outcome = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 42L },
                    runInitialized = { throw IOException("backup exploded") },
                    cleanup = { taskId, failed -> cleanups.add(taskId to failed) },
                )
            ),
        )

        assertTrue(outcome is ScheduledBackupCoordinator.Outcome.Executed && outcome.result.isFailure)
        assertEquals(listOf(42L to true), cleanups)

        val next = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 43L },
                    runInitialized = {},
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertTrue(next is ScheduledBackupCoordinator.Outcome.Executed && next.result.isSuccess)
    }

    @Test
    fun `cancellation during initialize or runInitialized runs cleanup once and releases activeRun`() = runBlocking {
        val coordinator = ScheduledBackupCoordinator()
        val initCleanups = mutableListOf<Pair<Long?, Boolean>>()
        val initEntered = CompletableDeferred<Unit>()

        val cancelledInitJob = async(Dispatchers.Default) {
            coordinator.executeSerialized(
                hasProcessingTask = { false },
                phases = listOf(
                    ScheduledBackupCoordinator.PhaseSpec(
                        label = "应用",
                        resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                        initialize = {
                            initEntered.complete(Unit)
                            CompletableDeferred<Long>().await()
                        },
                        runInitialized = {},
                        cleanup = { taskId, failed -> initCleanups.add(taskId to failed) },
                    )
                ),
            )
        }
        initEntered.await()
        cancelledInitJob.cancel()
        try {
            cancelledInitJob.await()
            fail("Expected CancellationException")
        } catch (_: CancellationException) {
            // Expected
        }
        assertEquals(listOf(null to true), initCleanups)

        // Now test cancellation during runInitialized.
        val runCleanups = mutableListOf<Pair<Long?, Boolean>>()
        val runEntered = CompletableDeferred<Unit>()
        val cleanupCount = AtomicInteger(0)

        val cancelledRunJob = async(Dispatchers.Default) {
            coordinator.executeSerialized(
                hasProcessingTask = { false },
                phases = listOf(
                    ScheduledBackupCoordinator.PhaseSpec(
                        label = "应用",
                        resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                        initialize = { 77L },
                        runInitialized = {
                            runEntered.complete(Unit)
                            CompletableDeferred<Unit>().await()
                        },
                        cleanup = { taskId, failed ->
                            cleanupCount.incrementAndGet()
                            runCleanups.add(taskId to failed)
                        },
                    )
                ),
            )
        }
        runEntered.await()
        cancelledRunJob.cancel()
        try {
            cancelledRunJob.await()
            fail("Expected CancellationException")
        } catch (_: CancellationException) {
            // Expected
        }
        assertEquals(1, cleanupCount.get())
        assertEquals(listOf(77L to true), runCleanups)

        // Subsequent run succeeds because activeRun was released in NonCancellable finally.
        val next = coordinator.executeSerialized(
            hasProcessingTask = { false },
            phases = listOf(
                ScheduledBackupCoordinator.PhaseSpec(
                    label = "应用",
                    resolveScope = { BackupSelectionScope.ExplicitPackages(emptyList()) },
                    initialize = { 88L },
                    runInitialized = {},
                    cleanup = { _, _ -> },
                )
            ),
        )
        assertTrue(next is ScheduledBackupCoordinator.Outcome.Executed && next.result.isSuccess)
    }
}
