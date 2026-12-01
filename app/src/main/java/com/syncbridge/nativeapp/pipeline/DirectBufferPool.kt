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
 * Reusable off-heap Direct ByteBuffer pool (ByteBuffer.allocateDirect) with pre-warming and
 * hit-rate tracking to minimize GC churn and avoid JVM-heap copies on FileChannel I/O.
 */
class DirectBufferPool(
    private val maxPooledBytes: Long = 128L * 1024L * 1024L
) {
    private val buckets = ConcurrentHashMap<Int, ConcurrentLinkedQueue<ByteBuffer>>()
    private val pooledBytes = AtomicLong(0L)
    private val poolHits = AtomicLong(0L)
    private val totalRequests = AtomicLong(0L)

    private fun bucketSizeFor(minBytes: Int): Int {
        val target = minBytes.coerceAtLeast(64 * 1024)
        var cap = 256 * 1024
        while (cap < target && cap < 32 * 1024 * 1024) {
            cap = cap shl 1
        }
        return cap.coerceAtLeast(target)
    }

    fun prewarm(chunkBytes: Int = 1024 * 1024, count: Int = 8) {
        val bucket = bucketSizeFor(chunkBytes)
        val queue = buckets.computeIfAbsent(bucket) { ConcurrentLinkedQueue() }
        val existing = queue.size
        val toAlloc = (count - existing).coerceAtLeast(0)
        for (i in 0 until toAlloc) {
            if (pooledBytes.get() + bucket > maxPooledBytes) break
            val direct = ByteBuffer.allocateDirect(bucket)
            if (pooledBytes.addAndGet(bucket.toLong()) <= maxPooledBytes) {
                queue.offer(direct)
            } else {
                pooledBytes.addAndGet(-bucket.toLong())
                break
            }
        }
    }

    fun acquire(minCapacity: Int): PooledDirectBuffer {
        totalRequests.incrementAndGet()
        val bucket = bucketSizeFor(minCapacity)
        val queue = buckets.computeIfAbsent(bucket) { ConcurrentLinkedQueue() }
        val reused = queue.poll()
        if (reused != null) {
            poolHits.incrementAndGet()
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

    fun hitRatePercent(): Int {
        val reqs = totalRequests.get()
        if (reqs <= 0L) return 0
        return ((poolHits.get() * 100L) / reqs).toInt().coerceIn(0, 100)
    }

    fun clear() {
        buckets.clear()
        pooledBytes.set(0L)
        poolHits.set(0L)
        totalRequests.set(0L)
    }

    fun currentPooledBytes(): Long = pooledBytes.get()
}
