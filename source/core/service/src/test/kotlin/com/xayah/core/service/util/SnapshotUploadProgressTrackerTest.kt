package com.xayah.core.service.util

import org.junit.Assert.assertEquals
import org.junit.Test

class SnapshotUploadProgressTrackerTest {

    @Test
    fun resumeProgressUpdatesOnPartUploadUnconfirmResplitAndMd5() {
        val updates = mutableListOf<String>()
        val tracker = SnapshotUploadProgressTracker(
            prefix = "Resume",
            initialUploadedParts = listOf("part-0000", "part-0001"),
            initialTotalParts = 5,
            onContentChanged = { updates.add(it) },
        )

        tracker.emitInitial()
        tracker.onPartUploaded("part-0002")
        // Duplicate part upload should be deduplicated
        tracker.onPartUploaded("part-0002")
        // Unconfirmed part decrements count
        tracker.onPartUnconfirmed("part-0001")
        // Adaptive resplit replaces 1 part with 3 sub-parts (total 5 -> 7)
        tracker.onAdaptiveResplit("part-0003", newTotalParts = 7)
        tracker.onPartUploaded("part-0001")
        tracker.onPartUploaded("part-0003.sub0")
        tracker.onPartUploaded("part-0003.sub1")
        tracker.onPartUploaded("part-0003.sub2")
        tracker.onPartUploaded("part-0004")
        tracker.onMd5Uploaded()

        assertEquals(
            listOf(
                "Resume 2/5",
                "Resume 3/5",
                "Resume 2/5",
                "Resume 2/7",
                "Resume 3/7",
                "Resume 4/7",
                "Resume 5/7",
                "Resume 6/7",
                "Resume 7/7",
                "Resume 7/7 (md5)",
            ),
            updates,
        )
    }

    @Test
    fun freshUploadStartsAtZeroAndTracksParts() {
        val updates = mutableListOf<String>()
        val tracker = SnapshotUploadProgressTracker(
            prefix = "Upload",
            initialUploadedParts = emptyList(),
            initialTotalParts = 3,
            onContentChanged = { updates.add(it) },
        )

        tracker.emitInitial()
        tracker.onPartUploaded("p0")
        tracker.onPartUploaded("p1")
        tracker.onPartUploaded("p2")
        tracker.onMd5Uploaded()

        assertEquals(
            listOf(
                "Upload 0/3",
                "Upload 1/3",
                "Upload 2/3",
                "Upload 3/3",
                "Upload 3/3 (md5)",
            ),
            updates,
        )
    }

    @Test
    fun zeroTotalPartsFallsBackToPrefix() {
        val updates = mutableListOf<String>()
        val tracker = SnapshotUploadProgressTracker(
            prefix = "Upload",
            initialUploadedParts = emptyList(),
            initialTotalParts = 0,
            onContentChanged = { updates.add(it) },
        )

        tracker.emitInitial()
        assertEquals(listOf("Upload"), updates)
    }
}
