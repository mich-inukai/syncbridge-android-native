package com.syncbridge.nativeapp.pipeline

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

class PooledDirectBuffer internal constructor(
    val buffer: ByteBuffer,
    val bucketCapacity: Int,
    private val ownerPool: DirectBufferPool?
) {
    private val refCount = AtomicInteger(1)

    fun retain(): Boolean {
        while (true) {
            val cur = refCount.get()
            if (cur <= 0) return false
            if (refCount.compareAndSet(cur, cur + 1)) return true
        }
    }

    fun release() {
        while (true) {
            val cur = refCount.get()
            if (cur <= 0) return
            if (refCount.compareAndSet(cur, cur - 1)) {
                if (cur == 1) {
                    ownerPool?.recycle(this)
                }
                return
            }
        }
    }
}

/**
 * Reusable off-heap Direct ByteBuffer pool (ByteBuffer.allocateDirect) with pre-warming and
 * hit-rate tracking to minimize GC churn and avoid JVM-heap copies on FileChannel I/O.
 */
class DirectBufferPool(
    private val maxPooledBytes: Long = 64L * 1024L * 1024L
) {
    private val buckets = ConcurrentHashMap<Int, ConcurrentLinkedQueue<ByteBuffer>>()
    private val pooledBytes = AtomicLong(0L)
    private val poolHits = AtomicLong(0L)
    private val totalRequests = AtomicLong(0L)

    private fun bucketSizeFor(minBytes: Int): Int {
        val target = minBytes.coerceAtLeast(1)
        if (target <= 4 * 1024) return 4 * 1024
        if (target <= 16 * 1024) return 16 * 1024
        if (target <= 64 * 1024) return 64 * 1024
        var cap = 256 * 1024
        while (cap < target && cap < 32 * 1024 * 1024) {
            cap = cap shl 1
        }
        return cap.coerceAtLeast(target)
    }

    private fun allocateDirectSafe(capacity: Int): ByteBuffer {
        return try {
            ByteBuffer.allocateDirect(capacity)
        } catch (oom: OutOfMemoryError) {
            buckets.clear()
            pooledBytes.set(0L)
            System.gc()
            try {
                Thread.sleep(30)
            } catch (_: InterruptedException) {
            }
            ByteBuffer.allocateDirect(capacity)
        }
    }

    fun prewarm(chunkBytes: Int = 1024 * 1024, count: Int = 8) {
        val bucket = bucketSizeFor(chunkBytes)
        val queue = buckets.computeIfAbsent(bucket) { ConcurrentLinkedQueue() }
        val existing = queue.size
        val toAlloc = (count - existing).coerceAtLeast(0)
        for (i in 0 until toAlloc) {
            if (pooledBytes.get() + bucket > maxPooledBytes) break
            val direct = try {
                allocateDirectSafe(bucket)
            } catch (_: OutOfMemoryError) {
                break
            }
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
        val direct = allocateDirectSafe(bucket)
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

    fun trimIdle(targetMaxBytes: Long = 8L * 1024L * 1024L) {
        val target = targetMaxBytes.coerceAtLeast(0L)
        if (target == 0L) {
            buckets.clear()
            pooledBytes.set(0L)
            return
        }
        if (pooledBytes.get() <= target) return
        val entries = buckets.entries.sortedByDescending { it.key }
        for ((bucketSize, queue) in entries) {
            while (pooledBytes.get() > target) {
                if (queue.poll() == null) break
                pooledBytes.addAndGet(-bucketSize.toLong())
            }
            if (pooledBytes.get() <= target) break
        }
        if (pooledBytes.get() < 0L) pooledBytes.set(0L)
    }

    fun clear() {
        buckets.clear()
        pooledBytes.set(0L)
        poolHits.set(0L)
        totalRequests.set(0L)
    }

    fun currentPooledBytes(): Long = pooledBytes.get()
}
