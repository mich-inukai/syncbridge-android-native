package com.syncbridge.nativeapp.pipeline

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

class PooledDirectBuffer internal constructor(
    val buffer: ByteBuffer,
    val bucketCapacity: Int,
    private val ownerPool: DirectBufferPool?
) {
    private val released = AtomicBoolean(false)

    fun release() {
        if (released.compareAndSet(false, true)) {
            ownerPool?.recycle(this)
        }
    }
}

/**
 * Reusable off-heap Direct ByteBuffer pool (ByteBuffer.allocateDirect) to minimize GC churn
 * and avoid extra JVM-heap copies when reading/writing FileChannel descriptors.
 */
class DirectBufferPool(
    private val maxPooledBytes: Long = 96L * 1024L * 1024L
) {
    private val buckets = ConcurrentHashMap<Int, ConcurrentLinkedQueue<ByteBuffer>>()
    private val pooledBytes = AtomicLong(0L)

    private fun bucketSizeFor(minBytes: Int): Int {
        val target = minBytes.coerceAtLeast(64 * 1024)
        var cap = 256 * 1024
        while (cap < target && cap < 32 * 1024 * 1024) {
            cap = cap shl 1
        }
        return cap.coerceAtLeast(target)
    }

    fun acquire(minCapacity: Int): PooledDirectBuffer {
        val bucket = bucketSizeFor(minCapacity)
        val queue = buckets.computeIfAbsent(bucket) { ConcurrentLinkedQueue() }
        val reused = queue.poll()
        if (reused != null) {
            pooledBytes.addAndGet(-bucket.toLong())
            reused.clear()
            return PooledDirectBuffer(reused, bucket, this)
        }
        val direct = ByteBuffer.allocateDirect(bucket)
        return PooledDirectBuffer(direct, bucket, this)
    }

    internal fun recycle(handle: PooledDirectBuffer) {
        val cap = handle.bucketCapacity
        val current = pooledBytes.get()
        if (current + cap > maxPooledBytes) {
            return
        }
        val queue = buckets.computeIfAbsent(cap) { ConcurrentLinkedQueue() }
        handle.buffer.clear()
        if (pooledBytes.addAndGet(cap.toLong()) <= maxPooledBytes) {
            queue.offer(handle.buffer)
        } else {
            pooledBytes.addAndGet(-cap.toLong())
        }
    }

    fun clear() {
        buckets.clear()
        pooledBytes.set(0L)
    }

    fun currentPooledBytes(): Long = pooledBytes.get()
}
