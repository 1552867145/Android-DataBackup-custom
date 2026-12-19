package com.xayah.core.util

import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.OverlappingFileLockException
import java.util.concurrent.atomic.AtomicBoolean

/** A phone-local, cross-process gate. It provides no lease on a remote server. */
object PackageMaintenanceGate {
    fun acquire(directory: File, reason: String): AutoCloseable {
        if (!directory.isDirectory && !directory.mkdirs()) throw IOException("无法创建本机操作锁目录")
        val path = File(directory, "packages-maintenance.lock")
        val file = RandomAccessFile(path, "rw")
        try {
            val lock = try { file.channel.tryLock() } catch (_: OverlappingFileLockException) { null }
            if (lock == null) {
                val owner = runCatching {
                    val bytes = ByteArray(minOf(file.length(), 1024L).toInt())
                    file.seek(0); file.readFully(bytes); bytes.toString(Charsets.UTF_8)
                }.getOrDefault("备份或维护")
                throw IOException("应用备份与维护互斥：$owner 正在运行，请完成后重试")
            }
            try {
                val bytes = reason.take(256).toByteArray(Charsets.UTF_8)
                file.setLength(0)
                file.channel.write(ByteBuffer.wrap(bytes))
                file.channel.force(false)
            } catch (e: Exception) {
                lock.release()
                throw e
            }
            val closed = AtomicBoolean()
            return AutoCloseable {
                if (closed.compareAndSet(false, true)) {
                    try { file.setLength(0) } finally {
                        try { lock.release() } finally { file.close() }
                    }
                }
            }
        } catch (e: Exception) {
            file.close()
            throw e
        }
    }
}
