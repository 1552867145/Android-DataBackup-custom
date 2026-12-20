package com.xayah.core.util

/**
 * Cross-DataType atomicity helpers for package snapshot backup and restore (F2).
 *
 * - Backup: stages per-DataType uploads/manifests and publishes all updated DataTypes in a single
 *   atomic `head` update per package, preventing silent mixed-generation heads.
 * - Restore: pins a single `SnapshotHead` per package, aborts remaining DataTypes on first failure,
 *   and produces an explicit committed/uncommitted/failed summary.
 */
data class PendingHeadUpdate(
    val dataType: String,
    val snapshotId: String,
    val representationId: String? = null,
)

enum class TypeCommitState {
    COMMITTED,
    STAGED,
    SKIPPED,
    FAILED,
    UNCOMMITTED,
}

class PackageCrossTypeTracker(
    val operation: String,
    val packageName: String,
    val userId: Int,
) {
    private val states = LinkedHashMap<String, TypeCommitState>()
    private var firstFailureType: String? = null
    private var firstFailureReason: String? = null

    val hasFailure: Boolean
        get() = firstFailureType != null

    val failedType: String?
        get() = firstFailureType

    fun record(dataType: String, state: TypeCommitState, error: String? = null) {
        states[dataType] = state
        if (state == TypeCommitState.FAILED && firstFailureType == null) {
            firstFailureType = dataType
            firstFailureReason = error?.take(200)
        }
    }

    fun markStagedAsCommitted() {
        for ((k, v) in states.entries) {
            if (v == TypeCommitState.STAGED) {
                states[k] = TypeCommitState.COMMITTED
            }
        }
    }

    fun markStagedAsUncommitted() {
        for ((k, v) in states.entries) {
            if (v == TypeCommitState.STAGED) {
                states[k] = TypeCommitState.UNCOMMITTED
            }
        }
    }

    fun typesIn(state: TypeCommitState): List<String> =
        states.entries.filter { it.value == state }.map { it.key }

    fun formatSummary(): String {
        val failed = typesIn(TypeCommitState.FAILED)
        val committed = typesIn(TypeCommitState.COMMITTED)
        val uncommitted = typesIn(TypeCommitState.UNCOMMITTED) + typesIn(TypeCommitState.STAGED)
        val skipped = typesIn(TypeCommitState.SKIPPED)
        val reasonSuffix = firstFailureReason?.takeIf { it.isNotBlank() }?.let { " reason=$it" }.orEmpty()
        return "Cross-DataType $operation incomplete (package=$packageName user=$userId, no silent mixed-generation commit): " +
            "failed=$failed committed=$committed uncommitted=$uncommitted skipped=$skipped$reasonSuffix"
    }
}
