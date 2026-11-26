/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.cache;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Map;
import java.util.concurrent.CompletableFuture; // checkstyle: permit this import
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import javax.annotation.Nullable;

import com.dynatrace.hash4j.hashing.Hasher64;
import com.dynatrace.hash4j.hashing.Hashing;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.github.benmanes.caffeine.cache.Policy;
import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.concurrent.ParkedExecutor;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.ShutdownableExecutor;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.ChunkReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.WaitQueue;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPoolExhaustedException;
import org.apache.cassandra.utils.memory.BufferPools;
import org.github.jamm.Unmetered;

import static org.apache.cassandra.config.CassandraRelevantProperties.CHUNKCACHE_ASYNC_CLEANUP;
import static org.apache.cassandra.config.CassandraRelevantProperties.CHUNKCACHE_CLEANER_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CHUNKCACHE_INITIAL_CAPACITY;

public class ChunkCache
        implements RemovalListener<ChunkCache.Key, ChunkCache.Chunk>, CacheSize
{
    private final static Logger logger = LoggerFactory.getLogger(ChunkCache.class);
    private final static NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 30, TimeUnit.SECONDS);

    /**
     * MiB withheld from Caffeine {@code maximumWeight} but still part of the chunk-cache {@link BufferPool}.
     * <p>
     * Steady-state cache residents are capped at {@code file_cache_size - reserved}. The reserved slice is not a
     * separate allocator; it is headroom in the <em>same</em> pool for in-flight cache loads while eviction frees
     * pages (callers may briefly WaitQueue-park after reclaim if the pool is still empty).
     * <p>
     * Starts at {@link #FIXED_RESERVED_POOL_SPACE_IN_MB} and grows/shrinks dynamically afterwards; see
     * {@link #tryGrowReserve()} and {@link #shrinkReserveTick()}.
     */
    public static final int FIXED_RESERVED_POOL_SPACE_IN_MB = 32;
    private static final int INITIAL_CAPACITY = CHUNKCACHE_INITIAL_CAPACITY.getInt();;
    private static final boolean ASYNC_CLEANUP =CHUNKCACHE_ASYNC_CLEANUP.getBoolean();
    private static final int CLEANER_THREADS = CHUNKCACHE_CLEANER_THREADS.getInt();

    private static final Class PERFORM_CLEANUP_TASK_CLASS;
    private static final int CHUNK_CACHE_REBUFFER_WAIT_TIMEOUT_MS = CassandraRelevantProperties.CHUNK_CACHE_REBUFFER_WAIT_TIMEOUT_MS.getInt();
    private static final int CHUNK_CACHE_POOL_WAIT_TIMEOUT_MS = CassandraRelevantProperties.CHUNK_CACHE_POOL_WAIT_TIMEOUT_MS.getInt();
    private static final int CHUNK_CACHE_COMPACTION_POOL_WAIT_TIMEOUT_MS = CassandraRelevantProperties.CHUNK_CACHE_COMPACTION_POOL_WAIT_TIMEOUT_MS.getInt();
    private static final int CHUNK_CACHE_RECLAIM_WAIT_TIMEOUT_MS = CassandraRelevantProperties.CHUNK_CACHE_RECLAIM_WAIT_TIMEOUT_MS.getInt();

    /** MiB, byte form of {@link #FIXED_RESERVED_POOL_SPACE_IN_MB}: the floor the reserved pool space can shrink to. */
    private static final long FIXED_RESERVED_POOL_SPACE_IN_BYTES = 1024L * 1024L * FIXED_RESERVED_POOL_SPACE_IN_MB;

    /** Scheduler cadence for the decaying-max sampler/shrink evaluation; see {@link #shrinkReserveTick()}. */
    private static final long SHRINK_TICK_INTERVAL_MS = CassandraRelevantProperties.CHUNK_CACHE_RESERVE_SHRINK_INTERVAL_MS.getInt();

    /** Decay factor applied to the shrink watermark every tick; see {@link DecayingMax}. */
    private static final double SHRINK_DECAY_FACTOR = CassandraRelevantProperties.CHUNK_CACHE_RESERVE_SHRINK_FACTOR.getDouble();

    /** When true on the current thread, Caffeine PerformCleanupTask runs inline instead of on cleanupExecutor. */
    private static final FastThreadLocal<Boolean> FORCE_INLINE_CLEANUP = new FastThreadLocal<>()
    {
        @Override
        protected Boolean initialValue()
        {
            return null; // absent == false
        }
    };

    static
    {
        try
        {
            logger.info("-Dcassandra.chunkcache.async_cleanup={} dse.chunk.cache.cleaner.threads={} " +
                        "fixed_reserved_pool_space_in_mb={} pool_wait_timeout_ms={} reclaim_wait_timeout_ms={}",
                        ASYNC_CLEANUP, CLEANER_THREADS, FIXED_RESERVED_POOL_SPACE_IN_MB,
                        CHUNK_CACHE_POOL_WAIT_TIMEOUT_MS, CHUNK_CACHE_RECLAIM_WAIT_TIMEOUT_MS);
            PERFORM_CLEANUP_TASK_CLASS = Class.forName("com.github.benmanes.caffeine.cache.BoundedLocalCache$PerformCleanupTask");
        }
        catch (ClassNotFoundException e)
        {
            throw new RuntimeException(e);
        }
    }

    public static final boolean roundUp = DatabaseDescriptor.getFileCacheRoundUp();

    public static final ChunkCache instance = DatabaseDescriptor.getFileCacheEnabled()
                                              ? new ChunkCache(BufferPools.forChunkCache(), DatabaseDescriptor.getFileCacheSizeInMiB(), ChunkCacheMetrics::create)
                                              : null;

    @Unmetered
    private final BufferPool bufferPool;

    private final AsyncCache<Key, Chunk> cache;
    private final Cache<Key, Chunk> synchronousCache;
    private final ConcurrentMap<Key, CompletableFuture<Chunk>> cacheAsMap;

    /** Fixed total size of the chunk-cache {@link BufferPool}, in bytes. Never changes after construction. */
    private final long totalPoolBytes;

    /**
     * Dynamic MiB withheld from Caffeine {@code maximumWeight}, in bytes. Starts at
     * {@link #FIXED_RESERVED_POOL_SPACE_IN_MB} (trimmed down to {@link #maxReservedBytes} in the constructor if
     * that fixed value exceeds it), grows (doubles)
     * reactively on pool exhaustion (see {@link #tryGrowReserve()}) up to {@link #maxReservedBytes}, and shrinks
     * (halves, via {@link DecayingMax}) on a slow scheduler tick (see {@link #shrinkReserveTick()}), never below
     * {@link #FIXED_RESERVED_POOL_SPACE_IN_MB}.
     */
    private final AtomicLong reservedBytes;

    private final ReentrantLock reclaimLock = new ReentrantLock();
    private final AtomicLong reclaimEpoch = new AtomicLong();

    /**
     * Hard ceiling on {@link #reservedBytes}: at most 3/4 of {@link #totalPoolBytes}, guaranteeing at least 1/4 of
     * the pool is always left as cache capacity ({@code maximumWeight}). Without this, {@link #tryGrowReserve()}
     * could withhold the entire pool, driving {@code maximumWeight} to 0 and permanently breaking admission (every
     * newly inserted entry would immediately exceed the cap and be evicted before callers can reference it).
     */
    private final long maxReservedBytes;

    /** Single-flight guard so concurrent misses don't each trigger their own reserve doubling. */
    private final AtomicBoolean growInProgress = new AtomicBoolean(false);

    /**
     * Serializes the "update {@link #reservedBytes}, then push the corresponding {@code maximumWeight} to
     * Caffeine" critical section between {@link #tryGrowReserve()} and {@link #shrinkReserveTick()}. Without
     * this, a grow and a shrink can interleave so that the two threads' {@code setMaximum} calls land in the
     * opposite order to their {@link #reservedBytes} updates, leaving Caffeine's enforced {@code maximumWeight}
     * permanently inconsistent with {@link #reservedBytes} (effectively reverting a grow or a shrink). Grows and
     * shrinks are both cold-path, infrequent events (pool exhaustion / a 30s scheduler tick), so a plain lock
     * here has no measurable effect on the hot allocate/release path, which never touches it.
     */
    private final Object reserveAdjustLock = new Object();

    /** Scheduled, slow-decaying watermark of observed "pool used beyond cache weight" samples; drives shrink. */
    private final DecayingMax shrinkDecayingMax = new DecayingMax(SHRINK_DECAY_FACTOR);

    @Unmetered
    private final ScheduledFuture<?> shrinkReserveTask;

    /**
     * Miss loaders park here when the pool has no pages after reclaim. {@link #releaseBufferAndSignal} publishes
     * free local slabs (if any waiters) then {@code signalAll} so tryGet can see pages returned on another thread.
     */
    private final WaitQueue hasRoom = WaitQueue.newWaitQueue();

    /* Only used for testing to avoid flakiness */
    @VisibleForTesting
    volatile int poolWaitTimeoutMsOverride = -1;

    @Unmetered
    public final ChunkCacheMetrics metrics;
    @Unmetered
    private final ShutdownableExecutor cleanupExecutor;

    private boolean enabled;
    private Function<ChunkReader, RebuffererFactory> wrapper = this::wrap;

    // File id management
    private final ConcurrentHashMap<File, Long> fileIdMap = new ConcurrentHashMap<>();
    private final AtomicLong nextFileId = new AtomicLong(0);

    // number of bits required to store the log2 of the chunk size
    private final static int CHUNK_SIZE_LOG2_BITS = Integer.numberOfTrailingZeros(Integer.SIZE);

    // number of bits required to store the ready type
    private final static int READER_TYPE_BITS = Integer.SIZE - Integer.numberOfLeadingZeros(ChunkReader.ReaderType.COUNT - 1);

    public ChunkCache(BufferPool pool, int cacheSizeInMB, Function<ChunkCache, ChunkCacheMetrics> createMetrics)
    {
        totalPoolBytes = 1024L * 1024L * Math.max(0, cacheSizeInMB);
        maxReservedBytes = totalPoolBytes - totalPoolBytes / 4;
        long initialReservedBytes = FIXED_RESERVED_POOL_SPACE_IN_BYTES;
        if (initialReservedBytes > maxReservedBytes)
        {
            logger.warn("Fixed chunk cache reserved pool space ({} MiB) exceeds 3/4 of the total pool size " +
                        "({} MiB); trimming reserved pool space to {} so at least 1/4 of the pool remains available " +
                        "for caching.",
                        FIXED_RESERVED_POOL_SPACE_IN_MB, cacheSizeInMB, FBUtilities.prettyPrintMemory(maxReservedBytes));
            initialReservedBytes = maxReservedBytes;
        }
        reservedBytes = new AtomicLong(initialReservedBytes);
        long initialMaxWeight = Math.max(0, totalPoolBytes - reservedBytes.get());
        if (cacheSizeInMB < FIXED_RESERVED_POOL_SPACE_IN_MB)
            logger.warn("File cache size {} MiB is less than the reserved pool space {} MiB. " +
                        "No chunks will be cached.", cacheSizeInMB, FIXED_RESERVED_POOL_SPACE_IN_MB);
        cleanupExecutor = ParkedExecutor.createParkedExecutor("ChunkCacheCleanup", CLEANER_THREADS);
        enabled = initialMaxWeight > 0;
        bufferPool = pool;
        metrics = createMetrics.apply(this);
        shrinkDecayingMax.update(reservedBytes.get());
        cache = Caffeine.newBuilder()
                        .maximumWeight(initialMaxWeight)
                        .initialCapacity(INITIAL_CAPACITY)
                        .executor(this::executeCleanup)
                        .weigher((key, buffer) -> ((Chunk) buffer).capacity())
                        .removalListener(this)
                        .recordStats(() -> metrics)
                        .buildAsync();
        synchronousCache = cache.synchronous();
        cacheAsMap = cache.asMap();
        shrinkReserveTask = ScheduledExecutors.scheduledTasks.scheduleAtFixedRate(
            this::shrinkReserveTick, SHRINK_TICK_INTERVAL_MS, SHRINK_TICK_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Caffeine executor: async cleanup by default; inline under {@link #FORCE_INLINE_CLEANUP} (reclaim path)
     * so eviction/onRemoval can free pool pages before tryGet is retried.
     */
    private void executeCleanup(Runnable r)
    {
        if (ASYNC_CLEANUP && r.getClass() == PERFORM_CLEANUP_TASK_CLASS && FORCE_INLINE_CLEANUP.get() == null)
            cleanupExecutor.execute(r);
        else
            r.run();
    }

    /**
     * Load a chunk for the Caffeine path: allocate from the pool. If no pages availble in the buffer pool
     * this call can wait/block until timeout is reached.
     *
     * @throws BufferPoolExhaustedException if the pool cannot supply pages after reclaim and wait timeout
     */
    private Chunk load(ChunkReader file, long position)
    {
        Chunk chunk = null;
        try
        {
            chunk = allocateForCache(file.chunkSize(), position);
            chunk.read(file);
            return chunk;
        }
        catch (RuntimeException | Error t)
        {
            if (chunk != null)
                chunk.release();
            throw t;
        }
    }

    /**
     * Allocate for cache admission: tryGet → {@link #reclaimSync} (only the winner thread) → tryGet
     * → {@link #tryGrowReserve} (only the winner thread) →
     * {@link #reclaimSync} → tryGet → optional WaitQueue park until success or hard timeout.
     * <p>
     * Reclaim-lock wait ({@link #CHUNK_CACHE_RECLAIM_WAIT_TIMEOUT_MS}) and pool wait
     * ({@link #poolWaitTimeoutMs()}) are independent budgets. Time spent waiting for the reclaim
     * lock is not deducted from the subsequent {@link #awaitAllocateChunk} wait for pages.
     *
     * @throws BufferPoolExhaustedException on timeout / still exhausted
     */
    private Chunk allocateForCache(int chunkSize, long position)
    {
        Chunk chunk = allocateChunk(chunkSize, position);
        if (chunk != null)
            return chunk;

        long epoch = reclaimEpoch.get();
        // Prevent reclaim stampede. Calling reclaim from all the threads
        // can cause contention on Caffeine's internal locks without providing
        // any additional benefit.
        if (reclaimLock.tryLock())
        {
            try
            {
                reclaimSync();
                reclaimEpoch.incrementAndGet();
            }
            finally
            {
                reclaimLock.unlock();
            }
        }
        else
        {
            try
            {
                if (reclaimLock.tryLock(CHUNK_CACHE_RECLAIM_WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS))
                {
                    try
                    {
                        if (epoch == reclaimEpoch.get())
                        {
                            reclaimSync();
                            reclaimEpoch.incrementAndGet();
                        }
                    }
                    finally
                    {
                        reclaimLock.unlock();
                    }
                }
            }
            catch (InterruptedException e)
            {
                // ignore
            }
            finally
            {
                bufferPool.recycleFreeLocalChunks();
            }
        }

        chunk = allocateChunk(chunkSize, position);
        if (chunk != null)
        {
            metrics.recordReclaimRetrySuccess();
            return chunk;
        }

        // Pool still exhausted after reclaim: grow the reserve so future allocations have more headroom.
        // tryGrowReserve() itself forces a synchronous reclaim (while still holding growInProgress) so Caffeine
        // evicts down to the new, lower maximumWeight before we retry — and before any concurrent grow attempt
        // can see (and compound on) the not-yet-converged reservedBytes value.
        if (tryGrowReserve())
        {
            chunk = allocateChunk(chunkSize, position);
            if (chunk != null)
            {
                metrics.recordReclaimRetrySuccess();
                return chunk;
            }
        }

        int timeoutMs = poolWaitTimeoutMs();
        return awaitAllocateChunk(chunkSize, position, timeoutMs);
    }

    /**
     * Reactively doubles {@link #reservedBytes} (withheld from the cache's {@code maximumWeight}) when the pool
     * is exhausted, so future allocations have more headroom. Single-flight ({@link #growInProgress}) so a burst
     * of concurrent misses triggers at most one doubling at a time. Never grows past {@link #maxReservedBytes}
     * (3/4 of {@link #totalPoolBytes}), so at least 1/4 of the pool always remains available as cache capacity.
     * <p>
     * {@link #growInProgress} is held through the post-grow {@link #reclaimSync()} (not just the doubling itself)
     * so a concurrent caller's own grow attempt can't CAS in and compound on a {@link #reservedBytes} value that
     * hasn't converged (i.e. Caffeine hasn't yet evicted down to the new, lower {@code maximumWeight}) yet.
     *
     * @return true if the reserve was grown, false if not
     */
    private boolean tryGrowReserve()
    {
        if (!growInProgress.compareAndSet(false, true))
            return false;
        try
        {
            /**
             * We need to synchronize here to avoid racing when growing and shrinking the reserve.
             * The lock approach is on the cold path since shrinkReserveTick() is rare.
             */
            synchronized (reserveAdjustLock)
            {
                long current = reservedBytes.get();
                long grown = Math.min(maxReservedBytes, current * 2);
                if (grown <= current)
                {
                    noSpamLogger.warn("Chunk cache reserved pool space is already at the maximum allowed reserve " +
                                           "({}, 3/4 of the pool); cannot grow further without leaving less than 1/4 " +
                                           "of the pool for caching. Increase file_cache_size_in_mb or reduce concurrent_reads.", FBUtilities.prettyPrintMemory(maxReservedBytes));
                    return false;
                }
                else
                {
                    reservedBytes.set(grown);
                    shrinkDecayingMax.update(grown);

                    long newMaxWeight = Math.max(0, totalPoolBytes - grown);
                    synchronousCache.policy().eviction().ifPresent(e -> e.setMaximum(newMaxWeight));
                    logger.info("Chunk cache pool exhausted: grew reserved pool space to {} (cache capacity now {}).",
                                 FBUtilities.prettyPrintMemory(grown), FBUtilities.prettyPrintMemory(newMaxWeight));
                    metrics.recordReserveGrow();
                }
            }
            // Force synchronous eviction down to the new maximumWeight before releasing growInProgress, so the
            // grow's effect is converged and visible before any concurrent grow attempt can proceed. Done outside
            // reserveAdjustLock since it doesn't touch reservedBytes/maximumWeight and can be comparatively slow.
            reclaimSync();
        }
        finally
        {
            growInProgress.set(false);
        }
        return true;
    }

    /**
     * Scheduled slow shrink: samples current non-cache pool pressure (pool memory that is neither held by the chunk
     * cache nor available to other threads, i.e.
     * {@code bufferPool.usedSizeInBytes() + bufferPool.strandedSizeInBytes() - weightedSize()}) into the
     * {@link DecayingMax} watermark, decaying it by {@link #SHRINK_DECAY_FACTOR} each tick. If the resulting
     * watermark is below the current {@link #reservedBytes}, lowers the reserve (and raises the cache's
     * {@code maximumWeight} back up) accordingly. Never shrinks below {@link #FIXED_RESERVED_POOL_SPACE_IN_BYTES}.
     */
    @VisibleForTesting
    void shrinkReserveTick()
    {
        // Free pages inside slabs owned by other threads' local pools are allocated but unreachable, so they
        // exhaust the pool just like used bytes do; usedSizeInBytes() alone misses them.
        long nonCachePressure = Math.max(0, bufferPool.usedSizeInBytes() + bufferPool.strandedSizeInBytes() - weightedSize());
        shrinkDecayingMax.update(nonCachePressure);
        synchronized (reserveAdjustLock)
        {
            long target = Math.max(FIXED_RESERVED_POOL_SPACE_IN_BYTES, shrinkDecayingMax.get());
            long current = reservedBytes.get();
            if (target >= current)
                return;
            // No concurrent grow can be racing here (reserveAdjustLock is held), so a plain set is safe; a CAS
            // would be redundant since `current` can't have changed since the get() above.
            reservedBytes.set(target);

            long newMaxWeight = Math.max(0, totalPoolBytes - target);
            synchronousCache.policy().eviction().ifPresent(e -> e.setMaximum(newMaxWeight));
            logger.debug("Chunk cache reserved pool space shrunk to {} (cache capacity now {}).",
                         FBUtilities.prettyPrintMemory(target), FBUtilities.prettyPrintMemory(newMaxWeight));
            metrics.recordReserveShrink();
        }
    }

    /**
     * Park until pool pages are returned ({@link #releaseBufferAndSignal}
     * or the pool wait timeout ({@link CassandraRelevantProperties#CHUNK_CACHE_POOL_WAIT_TIMEOUT_MS})
     * elapses. Independent of reclaim-lock wait: this budget starts when parking for pages begins.
     *
     * @param timeoutMs how long to wait for pages; also used in the exhaustion exception message
     */
    private Chunk awaitAllocateChunk(int chunkSize, long position, int timeoutMs)
    {
        noSpamLogger.warn("Pool exhausted after reclaim, waiting up to {}ms for pages to be returned", timeoutMs);
        long deadline = Clock.Global.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        metrics.recordBlockedOnPoolAllocation();

        while (true)
        {
            WaitQueue.Signal signal = hasRoom.register();
            Chunk chunk = allocateChunk(chunkSize, position);
            if (chunk != null)
            {
                signal.cancel();
                metrics.recordPoolWaitSuccess();
                return chunk;
            }
            long subDeadline = Math.min(deadline, Clock.Global.nanoTime() +
                                                  Math.min(TimeUnit.MILLISECONDS.toNanos(10), TimeUnit.MILLISECONDS.toNanos(timeoutMs) / 4));
            signal.awaitUntilUninterruptibly(subDeadline);
            bufferPool.recycleFreeLocalChunks();
            chunk = allocateChunk(chunkSize, position);
            if (chunk != null)
            {
                metrics.recordPoolWaitSuccess();
                return chunk;
            }
            if (Clock.Global.nanoTime() >= deadline)
            {
                metrics.recordPoolExhausted();
                throw poolExhaustedException(timeoutMs);
            }
        }
    }

    private int poolWaitTimeoutMs()
    {
        if (CompactionManager.isCompactor(Thread.currentThread()))
        {
            return CHUNK_CACHE_COMPACTION_POOL_WAIT_TIMEOUT_MS;
        }
        int override = poolWaitTimeoutMsOverride;
        return override >= 0 ? override : CHUNK_CACHE_POOL_WAIT_TIMEOUT_MS;
    }

    private BufferPoolExhaustedException poolExhaustedException(int waitMs)
    {
        return new BufferPoolExhaustedException(
        String.format("Chunk cache buffer pool exhausted after reclaim and %d ms wait " +
                      "(pool used=%s, stranded=%s, cache capacity=%s). " +
                      "Reduce concurrent reads or increase the `file_cache_size_in_mb`. " +
                      "Chunk cache does not allocate outside the pool.",
                      waitMs, prettyUsed(), prettyStranded(), prettyCapacity()));
    }

    private String prettyUsed()
    {
        return org.apache.cassandra.utils.FBUtilities.prettyPrintMemory(bufferPool.usedSizeInBytes());
    }

    private String prettyCapacity()
    {
        return org.apache.cassandra.utils.FBUtilities.prettyPrintMemory(capacity());
    }

    private String prettyStranded()
    {
        return org.apache.cassandra.utils.FBUtilities.prettyPrintMemory(bufferPool.strandedSizeInBytes());
    }

    /**
     * When the pool cannot satisfy tryGet: run Caffeine maintenance inline so eviction/onRemoval can
     * {@code put} pages on this thread, recycle free local slabs, then caller retries tryGet once.
     * <p>
     * Does <b>not</b> wait for already-queued async cleanups: under load that backlog can stay non-empty
     * and a bounded wait mostly adds read latency. Inline {@link Cache#cleanUp()} already blocks for
     * work started here; remaining recovery is a short {@link #awaitAllocateChunk} wait if tryGet still misses.
     * Eviction-driven puts signal {@link #hasRoom}.
     */
    @VisibleForTesting
    void reclaimSync()
    {
        metrics.recordSyncReclaim();
        long t0 = Clock.Global.nanoTime();
        FORCE_INLINE_CLEANUP.set(Boolean.TRUE);
        try
        {
            synchronousCache.cleanUp();
        }
        finally
        {
            FORCE_INLINE_CLEANUP.set(null); // reset back to "false"
        }

        bufferPool.recycleFreeLocalChunks();
        metrics.recordReclaimLatency(Clock.Global.nanoTime() - t0);
    }

    /**
     * Return a buffer to the chunk-cache pool and wake up miss loaders waiting on {@link #hasRoom}.
     * <p>
     * {@link BufferPool#put} may leave a fully free slab on <em>this</em> thread's {@code LocalPool}, where
     * other threads' {@code tryGet} cannot see it. When waiters exist, push fully free local slabs to the
     * parent/global pool before signalling so a woken loader can allocate. Recycle is skipped when the
     * queue is empty.
     */
    void releaseBufferAndSignal(ByteBuffer buffer)
    {
        bufferPool.put(buffer);
        // Only this thread's LocalPool — matches BufferPool.recycleFreeLocalChunks contract.
        if (hasRoom.hasWaiters())
        {
            // Below call is only effective on the thread that owns the LocalPool (the thread that allocated the buffer).
            // If this is called from async Caffeine cleanup executor that runs on its own thread, the recycling has no effect
            bufferPool.recycleFreeLocalChunks();
        }
        hasRoom.signalAll();
    }

    @VisibleForTesting
    boolean hasPoolWaiters()
    {
        return hasRoom.hasWaiters();
    }

    /**
     * Try to allocate a chunk from the pool only (no overflow). Returns null if the pool is exhausted.
     */
    @Nullable
    Chunk allocateChunk(int chunkSize, long position)
    {
        if (chunkSize <= PageAware.PAGE_SIZE)
        {
            ByteBuffer buffer = bufferPool.tryGet(PageAware.PAGE_SIZE);
            if (buffer == null)
                return null;

            if (chunkSize == PageAware.PAGE_SIZE)
                return new SingleRegionChunk(position, buffer);

            // chunk smaller than PAGE_SIZE
            // Always reserve a full page from the pool, even when the reader requests a smaller chunk.
            // Encode the logical chunk size in the owned buffer's limit (capacity stays PAGE_SIZE so
            // BufferPool.put sees the size it handed out). buffer() builds a transient capacity-narrowed
            // view from that limit; releasing a slice/duplicate confuses slot/size accounting and can
            // leak direct memory on the overflow path (see Chunk.free()).
            return new SingleRegionSubChunk(position, buffer, chunkSize);
        }

        ByteBuffer[] buffers = bufferPool.tryGetMultiple(chunkSize, PageAware.PAGE_SIZE);
        if (buffers == null)
            return null;
        if (buffers.length > 1)
            return new MultiRegionChunk(position, buffers);
        else
            return new SingleRegionChunk(position, buffers[0]);
    }

    @VisibleForTesting
    BufferPool bufferPool()
    {
        return bufferPool;
    }

    @Override
    public void onRemoval(Key key, Chunk chunk, RemovalCause cause)
    {
        chunk.release();
    }

    /**
     * Clears the cache, used in the CNDB Writer for testing purposes.
     */
    public void clear() {
        // Clear keysByFile first to prevent unnecessary computation in onRemoval method.
        synchronousCache.invalidateAll();
    }

    public void close()
    {
        clear();
        metrics.close();
        shrinkReserveTask.cancel(false);
        try
        {
            cleanupExecutor.shutdown();
        }
        catch (InterruptedException e)
        {
            logger.debug("Interrupted during shutdown: ", e);
        }
    }

    public RebuffererFactory wrap(ChunkReader file)
    {
        return new CachingRebufferer(file);
    }

    public RebuffererFactory maybeWrap(ChunkReader file)
    {
        if (!enabled)
            return file;

        return wrapper.apply(file);
    }

    @VisibleForTesting
    public void enable(boolean enabled)
    {
        this.enabled = enabled;
        wrapper = this::wrap;
        synchronousCache.invalidateAll();
        metrics.reset();
    }

    public boolean isEnabled()
    {
        return enabled;
    }

    @VisibleForTesting
    public void intercept(Function<RebuffererFactory, RebuffererFactory> interceptor)
    {
        final Function<ChunkReader, RebuffererFactory> prevWrapper = wrapper;
        wrapper = rdr -> interceptor.apply(prevWrapper.apply(rdr));
    }

    /**
     * Maps a reader to a reader id, used by the cache to find content.
     *
     * Uses the file name (through the fileIdMap), reader type and chunk size to define the id.
     * The lowest {@link #READER_TYPE_BITS} are occupied by reader type, then the next {@link #CHUNK_SIZE_LOG2_BITS}
     * are occupied by log 2 of chunk size (we assume the chunk size is the power of 2), and the rest of the bits
     * are occupied by fileId counter which is incremented for each unseen file name.
     */
    private long readerIdFor(File file, ChunkReader.ReaderType type, int chunkSize)
    {
        return (((fileIdMap.computeIfAbsent(file, this::assignFileId)
                  << CHUNK_SIZE_LOG2_BITS) | Integer.numberOfTrailingZeros(chunkSize))
                << READER_TYPE_BITS) | type.ordinal();
    }

    /**
     * Maps a reader to a file id, used by the cache to find content.
     */
    protected long readerIdFor(ChunkReader source)
    {
        return readerIdFor(source.channel().getFile(), source.type(), source.chunkSize());
    }

    private long assignFileId(File file)
    {
        return nextFileId.getAndIncrement();
    }

    /**
     * Invalidate all buffers from the given file, i.e. make sure they can not be accessed by any reader using a
     * FileHandle opened after this call. The buffers themselves will remain in the cache until they get normally
     * evicted, because it is too costly to remove them.
     *
     * Note that this call has no effect of handles that are already opened. The correct usage is to call this when
     * a file is deleted, or when a file is created for writing. It cannot be used to update and resynchronize the
     * cached view of an existing file.
     */
    public void invalidateFile(File file)
    {
        // Removing the name from the id map suffices -- the next time someone wants to read this file, it will get
        // assigned a fresh id.
        fileIdMap.remove(file);
    }

    /**
     * Invalidate all buffers for the given file, including handles that are already opened. This is a very costly
     * operation and is only intended to be used by tests.
     */
    @VisibleForTesting
    public void invalidateFileNow(File file)
    {
        Long fileIdMaybeNull = fileIdMap.get(file);
        if (fileIdMaybeNull == null)
            return;
        long fileId = fileIdMaybeNull << (CHUNK_SIZE_LOG2_BITS + READER_TYPE_BITS);
        long mask = - (1 << (CHUNK_SIZE_LOG2_BITS + READER_TYPE_BITS));
        synchronousCache.invalidateAll(Iterables.filter(cache.asMap().keySet(), x -> (x.readerId & mask) == fileId));
    }

    @VisibleForTesting
    public static class Key
    {
        private static final Hasher64 hasher = Hashing.metroHash64();

        final long readerId;
        final long position;

        @VisibleForTesting
        public Key(long readerId, long position)
        {
            super();
            this.position = position;
            this.readerId = readerId;
        }

        @Override
        public int hashCode()
        {
            return hasher.hashLongLongToInt(readerId, position);
        }

        @Override
        public boolean equals(Object obj)
        {
            if (this == obj)
                return true;
            if (obj == null || getClass() != obj.getClass())
                return false;

            Key other = (Key) obj;
            return (position == other.position)
                   && readerId == other.readerId;
        }
    }

    /**
     * An abstract chunk contains the common implementation for the single and multi-regions chunks, normally
     * this is related to ref counting and calling the read methods in the chunk reader. The chunk implementations
     * will then take care of implementing the read target so that they can accommodate the data that was read into
     * either a single memory region or into multiple memory regions.
     */
    abstract static class Chunk
    {
        /** The offset in the file where the chunk is read */
        final long offset;

        private volatile int references;
        private static final AtomicIntegerFieldUpdater<Chunk> referencesUpdater = AtomicIntegerFieldUpdater.newUpdater(Chunk.class, "references");

        Chunk(long offset)
        {
            this.offset = offset;
            this.references = 1; // Start referenced
        }

        /**
         * Return the correct buffer depending on the position requested by the client, also taking a reference to this
         * chunk.
         *
         * @param position the position requested by the client, this has not been aligned to neither the chunk nor the page
         * @return the buffer covering this position, or null if no reference can be taken
         */
        @Nullable
        Rebufferer.BufferHolder getReferencedBuffer(long position)
        {
            int refCount;
            do
            {
                refCount = references;

                if (refCount == 0)
                    return null; // Buffer was released before we managed to reference it.

            } while (!referencesUpdater.compareAndSet(this, refCount, refCount + 1));

            return getBuffer(position);
        }

        /**
         * Release the chunk when the cache or a reader no longer needs it.
         */
        public void release()
        {
            if (referencesUpdater.decrementAndGet(this) == 0)
                releaseBuffers();
        }

        public long offset()
        {
            return offset;
        }

        /**
         * Used in assertions, returns false if the chunk is not still referenced.
         */
        boolean isReferenced()
        {
            return references > 0;
        }

        /**
         * Load the data for this chunk. This must be called only once, immediately after chunk construction
         * (see {@link #load}).
         *
         * After this read, the chunk will return buffers whose limit is set to the amount of available data.
         * The chunk must not be published or used before a read operation completes, including if the read throws an
         * exception, because its buffers may contain stale data and/or invalid limits.
         */
        abstract void read(ChunkReader file);

        /**
         * Return the correct buffer depending on the position requested by the client. The returned buffer cannot be
         * null, but may be empty and must contain the given position
         * (i.e. buf.offset <= position <= buf.offset + buf.buffer.limit where the latter can only be == if at the end
         * of the file and buffer is empty).
         *
         * @param position the position requested by the client, this has not been aligned to neither the chunk nor the page
         * @return the buffer covering this position, or null if no reference can be taken
         */
        abstract Rebufferer.BufferHolder getBuffer(long position);

        /**
         * @return the space taken by this chunk
         */
        abstract int capacity();

        /**
         * Release the addresses when this chunk is no longer used. Called when all references are released.
         */
        abstract void releaseBuffers();
    }

    /**
     * A chunk is a group of buffers of size {@link PageAware#PAGE_SIZE} that will be allocated and released
     * at the same time. The {@link ChunkReader} will read into the buffers of a chunk.
     */
    public class MultiRegionChunk extends Chunk
    {
        private final ByteBuffer[] buffers;

        public MultiRegionChunk(long offset, ByteBuffer[] buffers)
        {
            super(offset);
            this.buffers = buffers;
            for (ByteBuffer buf : buffers)
                buf.order(ByteOrder.BIG_ENDIAN);
        }

        void releaseBuffers()
        {
            for (int i = 0; i < buffers.length; ++i)
                releaseBufferAndSignal(buffers[i]);
        }

        void read(ChunkReader file)
        {
            // Note: We cannot use ThreadLocalByteBufferHolder because readChunk uses it for its temporary buffer.
            // Note: This uses the "Networking" buffer pool, which is meant to serve short-term buffers. Using
            // the cache's buffer pool can cause problems due to the difference in buffer sizes and lifetime.
            // Note: As this buffer is not retained in the cache, it can use the chunk reader's preferred buffer type.
            ByteBuffer scratchBuffer = BufferPools.forNetworking().get(capacity(), file.preferredBufferType());
            try
            {
                file.readChunk(offset, scratchBuffer);
                int limit = scratchBuffer.limit();
                int idx = 0;
                int pageStart;
                for (pageStart = 0; pageStart + PageAware.PAGE_SIZE <= limit; pageStart += PageAware.PAGE_SIZE)
                    FastByteOperations.copy(scratchBuffer, pageStart, buffers[idx++], 0, PageAware.PAGE_SIZE);

                if (pageStart < limit)   // if the limit is not a multiple of the page size
                {
                    int length = limit - pageStart;
                    ByteBuffer buf = buffers[idx++];
                    FastByteOperations.copy(scratchBuffer, pageStart, buf, 0, length);
                    buf.limit(length);
                }
                while (idx < buffers.length)
                    buffers[idx++].limit(0);
            }
            finally
            {
                BufferPools.forNetworking().put(scratchBuffer);
            }
        }

        @Nullable
        Buffer getBuffer(long position)
        {
            int index = PageAware.pageNum(position - offset);
            Preconditions.checkArgument(index >= 0 && index < buffers.length, "Invalid position: %s, index: %s", position, index);

            long pageAlignedPosition = PageAware.pageStart(position);

            return new Buffer(buffers[index], pageAlignedPosition);
        }

        public int capacity()
        {
            return buffers.length * PageAware.PAGE_SIZE;
        }

        class Buffer implements Rebufferer.BufferHolder
        {
            private final ByteBuffer buffer;
            private final long offset;


            public Buffer(ByteBuffer buffer, long offset)
            {
                this.buffer = buffer;
                this.offset = offset;
            }

            @Override
            public ByteBuffer buffer()
            {
                assert isReferenced() : "Already unreferenced";
                return buffer.duplicate();
            }

            @Override
            public long offset()
            {
                return offset;
            }

            @Override
            public void release()
            {
                MultiRegionChunk.this.release();
            }
        }
    }

    /**
     * A chunk with a single memory region. This is always used for reading chunks of size PageAware.PAGE_SIZE, and may
     * also be used for larger chunks if the buffer pool can produce a contiguous memory buffer.
     * See {@link this#allocateForCache}.
     * <p/>
     * This class is a chunk but also behaves as a {@link Rebufferer.BufferHolder} to save an allocation when
     * {@link this#getBuffer(long)} is invoked.
     * <p/>
     * Only one {@link ByteBuffer} is owned: the object returned by the buffer pool (typically a full page).
     */
    private class SingleRegionChunk extends Chunk implements Rebufferer.BufferHolder
    {
        final ByteBuffer buffer;

        public SingleRegionChunk(long offset, ByteBuffer buffer)
        {
            super(offset);
            this.buffer = buffer;
            buffer.order(ByteOrder.BIG_ENDIAN);
        }

        public ByteBuffer buffer()
        {
            assert isReferenced() : "Already unreferenced";
            return buffer.duplicate();
        }

        public long offset()
        {
            return offset;
        }

        void releaseBuffers()
        {
            releaseBufferAndSignal(buffer);
        }

        void read(ChunkReader file)
        {
            file.readChunk(offset, buffer);
        }

        @Nullable
        Rebufferer.BufferHolder getBuffer(long position)
        {
            return this;
        }

        int capacity()
        {
            // Weight / pool accounting use allocated size, not the logical read size in buffer.limit().
            return buffer.capacity();
        }
    }

    /**
     * A chunk with a single memory region. This is used for reading chunks smaller than PageAware.PAGE_SIZE, but it
     * is always allocated with a size of PageAware.PAGE_SIZE to avoid fragmenting cache memory.
     * See {@link this#allocateForCache(int, long)}.
     * <p/>
     * This class is a chunk but also behaves as a {@link Rebufferer.BufferHolder} to save an allocation when
     * {@link this#getBuffer(long)} is invoked.
     * <p/>
     * Only one {@link ByteBuffer} is owned: the object returned by the buffer pool, a full page.
     * Logical chunk size is encoded in {@code buffer.limit()} (with {@code position == 0}); capacity stays at the
     * allocated size so the pool sees what it handed out on release. {@link #buffer()} and {@link #read} build a
     * transient {@code slice()} view whose capacity equals that logical size, so that {@code readChunk} cannot read
     * more than that and the view's {@code clear()} semantics stay correct; {@link #read} then applies the actual
     * read size to the limit. The slice is never returned to the pool.
     */
    private class SingleRegionSubChunk extends SingleRegionChunk
    {
        public SingleRegionSubChunk(long offset, ByteBuffer buffer, int capacity)
        {
            super(offset, buffer.limit(capacity));
        }

        @Override
        public ByteBuffer buffer()
        {
            assert isReferenced() : "Already unreferenced";
            return buffer.slice();
        }

        @Override
        void read(ChunkReader file)
        {
            ByteBuffer slicedBuf = buffer.slice(); // We were given a limit when the buffer was passed. Make sure we don't read more.
            file.readChunk(offset, slicedBuf);
            buffer.limit(slicedBuf.limit()); // apply the number of bytes read to all buffers we return
        }
    }

    /**
     * Rebufferer providing cached chunks where data is obtained from the specified ChunkReader.
     * Thread-safe. One instance per SegmentedFile, created by ChunkCache.maybeWrap if the cache is enabled.
     */
    class CachingRebufferer implements Rebufferer, RebuffererFactory
    {
        private final ChunkReader source;
        private final long readerId;
        final long alignmentMask;

        public CachingRebufferer(ChunkReader file)
        {
            source = file;
            readerId = readerIdFor(file);
            int chunkSize = file.chunkSize();
            assert Integer.bitCount(chunkSize) == 1 : String.format("%d must be a power of two", chunkSize);
            alignmentMask = -chunkSize;
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            try
            {
                long pageAlignedPos = position & alignmentMask;
                BufferHolder buf = null;
                Key chunkKey = new Key(readerId, pageAlignedPos);

                int spin = 0;
                //There is a small window when a released buffer/invalidated chunk
                //is still in the cache. In this case it will return null
                //so we spin loop while waiting for the cache to re-populate
                while (buf == null)
                {
                    Chunk chunk;
                    // Using cache.get(k, compute) results in lots of allocation, rather risk the unlikely race...
                    CompletableFuture<Chunk> cachedValue = cache.getIfPresent(chunkKey);
                    if (cachedValue == null)
                    {
                        CompletableFuture<Chunk> entry = new CompletableFuture<>();
                        CompletableFuture<Chunk> existing = cacheAsMap.putIfAbsent(chunkKey, entry);
                        if (existing == null)
                        {
                            try
                            {
                                // load throws BufferPoolExhaustedException after reclaim + wait timeout
                                chunk = load(source, pageAlignedPos);
                            }
                            catch (Throwable t)
                            {
                                // please note that we don't need to remove the entry from the cache here
                                // because Caffeine automatically removes entries that complete exceptionally

                                // also signal other waiting readers
                                entry.completeExceptionally(t);
                                throw t;
                            }
                            entry.complete(chunk);
                        }
                        else
                        {
                            chunk = awaitCacheChunk(existing);
                        }
                    }
                    else
                    {
                        chunk = awaitCacheChunk(cachedValue);
                    }

                    buf = chunk.getReferencedBuffer(position);

                    if (buf == null && ++spin == 1000)
                    {
                        String msg = String.format("Could not acquire a reference to for %s after 1000 attempts. " +
                                                   "This is likely due to the chunk cache being too small for the " +
                                                   "number of concurrently running requests.", chunkKey);
                        throw new RuntimeException(msg);
                        // Note: this might also be caused by reference counting errors, especially double release of
                        // chunks.
                    }
                }
                return buf;
            }
            catch (Throwable t)
            {
                Throwables.propagateIfInstanceOf(t, BufferPoolExhaustedException.class);
                Throwables.propagateIfInstanceOf(t.getCause(), BufferPoolExhaustedException.class);
                Throwables.propagateIfInstanceOf(t.getCause(), CorruptSSTableException.class);
                throw Throwables.propagate(t);
            }
        }

        /**
         * Await a cache load future (IO / loader). Time bound by
         * {@code CHUNK_CACHE_REBUFFER_WAIT_TIMEOUT_MS}. Pool pressure waits happen inside the loader via
         * {@link #awaitAllocateChunk}, not here. Failures (including {@link BufferPoolExhaustedException})
         * propagate from the future.
         */
        private Chunk awaitCacheChunk(CompletableFuture<Chunk> pending) throws Exception
        {
            Chunk chunk = pending.get(CHUNK_CACHE_REBUFFER_WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            // Successful loads always complete a non-null resident chunk; exceptional completion throws above.
            assert chunk != null;
            return chunk;
        }

        @Override
        public void invalidateIfCached(long position)
        {
            long pageAlignedPos = position & alignmentMask;
            synchronousCache.invalidate(new Key(readerId, pageAlignedPos));
        }

        @Override
        public int chunkSize()
        {
            return source.chunkSize();
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return this;
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return source.positionForSkip(currentPosition, bytesToSkip);
        }

        @Override
        public long remainingBytes(long position)
        {
            return source.remainingBytes(position);
        }

        @Override
        public void close()
        {
            source.close();
        }

        @Override
        public void closeReader()
        {
            // Instance is shared among readers. Nothing to release.
        }

        @Override
        public ChannelProxy channel()
        {
            return source.channel();
        }

        @Override
        public long fileLength()
        {
            return source.fileLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return source.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return source.adjustPosition(position);
        }

        @Override
        public String toString()
        {
            return "CachingRebufferer:" + source;
        }
    }

    @Override
    public long capacity()
    {
        return synchronousCache.policy().eviction()
                      .map(Policy.Eviction::getMaximum)
                      .orElseGet(() -> Math.max(0, totalPoolBytes - reservedBytes.get()));
    }

    @Override
    public void setCapacity(long capacity)
    {
        throw new UnsupportedOperationException("Chunk cache size cannot be changed.");
    }

    @Override
    public int size()
    {
        return cache.asMap().size();
    }

    @Override
    public long weightedSize()
    {
        return synchronousCache.policy().eviction()
                .map(policy -> policy.weightedSize().orElseGet(synchronousCache::estimatedSize))
                .orElseGet(synchronousCache::estimatedSize);
    }

    /**
     * Returns the number of cached chunks of given file.
     */
    @VisibleForTesting
    public int sizeOfFile(File file) {
        Long fileIdMaybeNull = fileIdMap.get(file);
        if (fileIdMaybeNull == null)
            return 0;
        long fileId = fileIdMaybeNull << (CHUNK_SIZE_LOG2_BITS + READER_TYPE_BITS);
        long mask = - (1 << (CHUNK_SIZE_LOG2_BITS + READER_TYPE_BITS));
        return (int) cacheAsMap.keySet().stream().filter(x -> (x.readerId & mask) == fileId).count();
    }

    /**
     * Returns the number of chunks of the given file, as seen by the handles opened since the last
     * {@link #invalidateFile}, that are currently cached and referenced by a reader, i.e. whose buffers a reader has
     * not released. Only intended for tests checking that readers release what they hold.
     */
    @VisibleForTesting
    public int chunksInUse(File file)
    {
        Long fileIdMaybeNull = fileIdMap.get(file);
        if (fileIdMaybeNull == null)
            return 0;
        long fileId = fileIdMaybeNull << (CHUNK_SIZE_LOG2_BITS + READER_TYPE_BITS);
        long mask = - (1 << (CHUNK_SIZE_LOG2_BITS + READER_TYPE_BITS));
        int inUse = 0;
        for (Map.Entry<Key, CompletableFuture<Chunk>> entry : cacheAsMap.entrySet())
        {
            if ((entry.getKey().readerId & mask) != fileId)
                continue;
            CompletableFuture<Chunk> future = entry.getValue();
            if (!future.isDone() || future.isCompletedExceptionally())
                continue;
            // the cache holds one reference of its own
            if (future.join().references > 1)
                inUse++;
        }
        return inUse;
    }
}
