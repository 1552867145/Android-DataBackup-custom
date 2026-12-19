package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.BufferedReader
import java.io.File
import java.io.IOException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class PackageMaintenanceGateTest {
    @JvmField
    @Rule
    val temporary = TemporaryFolder()

    private fun assertBusy(directory: File, owner: String) {
        try {
            PackageMaintenanceGate.acquire(directory, "unexpected second owner").close()
            fail("A second maintenance operation acquired an occupied gate")
        } catch (failure: IOException) {
            val reason = failure.message.orEmpty()
            assertTrue("Failure should explain mutual exclusion: $reason", reason.contains("互斥"))
            // Windows may prevent reading bytes protected by another handle's file lock.
            assertTrue("Failure should identify an owner or the documented fallback: $reason",
                reason.contains(owner) || reason.contains("备份或维护"))
        }
    }

    @Test
    fun `second acquire in the same JVM is refused with a mutual exclusion reason`() {
        val directory = temporary.newFolder("same-process")
        val held = PackageMaintenanceGate.acquire(directory, "daily packages backup")
        try {
            assertBusy(directory, "daily packages backup")
        } finally {
            held.close()
        }
    }

    @Test
    fun `close releases the gate for the next operation`() {
        val directory = temporary.newFolder("release")
        PackageMaintenanceGate.acquire(directory, "first operation").close()

        val second = PackageMaintenanceGate.acquire(directory, "second operation")
        try {
            assertBusy(directory, "second operation")
        } finally {
            second.close()
        }
    }

    @Test
    fun `closing an old handle twice cannot release a newer owner`() {
        val directory = temporary.newFolder("idempotent")
        val first = PackageMaintenanceGate.acquire(directory, "first operation")
        first.close()
        val second = PackageMaintenanceGate.acquire(directory, "second operation")
        try {
            first.close()
            first.close()
            assertBusy(directory, "second operation")
        } finally {
            second.close()
        }
        PackageMaintenanceGate.acquire(directory, "third operation").close()
    }

    @Test
    fun `different lock directories can have independent active owners`() {
        val firstDirectory = temporary.newFolder("independent-a")
        val secondDirectory = temporary.newFolder("independent-b")
        val first = PackageMaintenanceGate.acquire(firstDirectory, "owner a")
        try {
            val second = PackageMaintenanceGate.acquire(secondDirectory, "owner b")
            try {
                assertBusy(firstDirectory, "owner a")
                assertBusy(secondDirectory, "owner b")
            } finally {
                second.close()
            }
        } finally {
            first.close()
        }
    }

    private fun process(directory: File, mode: String): Process {
        val javaDirectory = File(System.getProperty("java.home"), "bin")
        val java = File(javaDirectory, "java.exe").takeIf { it.isFile } ?: File(javaDirectory, "java")
        // Gradle's worker classpath may exceed Windows CreateProcess limits. The child needs only
        // these code locations, not Android/dependency jars from the entire test worker.
        val childClasspath = listOf(PackageMaintenanceGate::class.java, PackageMaintenanceGateTest::class.java,
            kotlin.Unit::class.java, org.junit.Test::class.java, org.hamcrest.Matcher::class.java)
            .map { type ->
                val source = requireNotNull(requireNotNull(type.protectionDomain).codeSource)
                File(source.location.toURI()).absolutePath
            }
            .distinct().joinToString(File.pathSeparator)
        return ProcessBuilder(java.absolutePath, "-Xmx64m", "-Dfile.encoding=UTF-8", "-cp", childClasspath,
            PackageMaintenanceGateTest::class.java.name, mode, directory.absolutePath)
            .redirectErrorStream(true).start()
    }

    private fun finish(process: Process): String {
        try {
            assertTrue("Independent JVM did not finish", process.waitFor(10, TimeUnit.SECONDS))
            val output = process.inputStream.bufferedReader().use { it.readText().trim() }
            assertEquals("Independent JVM failed: $output", 0, process.exitValue())
            return output
        } finally {
            if (process.isAlive) {
                process.destroyForcibly()
                process.waitFor(10, TimeUnit.SECONDS)
            }
        }
    }

    @Test
    fun `parent gate prevents another JVM acquiring until it is closed`() {
        val directory = temporary.newFolder("parent-holder")
        val held = PackageMaintenanceGate.acquire(directory, "parent JVM holder")
        try {
            assertEquals("BLOCKED", finish(process(directory, "probe")))
        } finally {
            held.close()
        }
        assertEquals("ACQUIRED", finish(process(directory, "probe")))
    }

    @Test
    fun `another JVM holding the gate prevents parent acquire and clean exit releases it`() {
        val directory = temporary.newFolder("child-holder")
        val child = process(directory, "hold")
        val executor = Executors.newSingleThreadExecutor { task -> Thread(task, "gate-child-output").apply { isDaemon = true } }
        val reader: BufferedReader = child.inputStream.bufferedReader()
        fun line(): String? = executor.submit<String?> { reader.readLine() }.get(10, TimeUnit.SECONDS)
        try {
            assertEquals("Independent JVM did not acquire its gate", "LOCKED", line())
            assertBusy(directory, "child JVM holder")
            child.outputStream.bufferedWriter().apply { write("release\n"); flush() }
            assertEquals("RELEASED", line())
            assertTrue("Independent JVM did not exit after release", child.waitFor(10, TimeUnit.SECONDS))
            assertEquals(0, child.exitValue())
            PackageMaintenanceGate.acquire(directory, "parent after child exit").close()
        } finally {
            if (child.isAlive) {
                child.destroyForcibly()
                child.waitFor(10, TimeUnit.SECONDS)
            }
            reader.close()
            child.outputStream.close()
            executor.shutdownNow()
        }
    }

    companion object {
        /** Small protocol used only by cross-JVM tests; it never touches backup or cloud data. */
        @JvmStatic
        fun main(args: Array<String>) {
            require(args.size == 2)
            val directory = File(args[1])
            when (args[0]) {
                "probe" -> {
                    try {
                        PackageMaintenanceGate.acquire(directory, "child JVM probe").close()
                        println("ACQUIRED")
                    } catch (_: IOException) {
                        println("BLOCKED")
                    }
                }
                "hold" -> {
                    val held = PackageMaintenanceGate.acquire(directory, "child JVM holder")
                    try {
                        println("LOCKED")
                        System.out.flush()
                        require(System.`in`.bufferedReader().readLine() == "release")
                    } finally {
                        held.close()
                    }
                    println("RELEASED")
                    System.out.flush()
                }
                else -> error("Unknown gate test protocol")
            }
        }
    }
}
