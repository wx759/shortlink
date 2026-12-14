/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.nageoffer.shortlink.project.cache;

import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.nageoffer.shortlink.project.dao.entity.ShortLinkDO;
import com.nageoffer.shortlink.project.dao.entity.ShortLinkGotoDO;
import com.nageoffer.shortlink.project.dao.mapper.ShortLinkGotoMapper;
import com.nageoffer.shortlink.project.dao.mapper.ShortLinkMapper;
import com.nageoffer.shortlink.project.toolkit.LinkUtil;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.Date;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.nageoffer.shortlink.project.common.constant.RedisKeyConstant.GOTO_IS_NULL_SHORT_LINK_KEY;
import static com.nageoffer.shortlink.project.common.constant.RedisKeyConstant.GOTO_SHORT_LINK_KEY;
import static com.nageoffer.shortlink.project.common.constant.RedisKeyConstant.LOCK_SHORT_LINK_RW_KEY;

@Slf4j
@Component
public class ShortLinkRedirectCache {

    // Read the value and its TTL together so a concurrent update cannot mix two versions.
    private static final DefaultRedisScript<List> READ_WITH_TTL = new DefaultRedisScript<>("""
            local url = redis.call('GET', KEYS[1])
            if not url then return {} end
            return {url, redis.call('PTTL', KEYS[1])}
            """, List.class);

    private final StringRedisTemplate stringRedisTemplate;
    private final RBloomFilter<String> shortUriCreateCachePenetrationBloomFilter;
    private final RedissonClient redissonClient;
    private final ShortLinkGotoMapper shortLinkGotoMapper;
    private final ShortLinkMapper shortLinkMapper;
    private final Cache<String, LocalEntry> localCache;
    private final long maxTtlNanos;
    private final MeterRegistry registry;
    private final Counter bloomRejected;
    private final Counter nullCacheHits;
    private final int deleteAttempts;
    private final long retryDelayMillis;
    private final Semaphore pendingInvalidations = new Semaphore(1024);
    private final ScheduledExecutorService invalidationRetries =
            Executors.newSingleThreadScheduledExecutor(task -> new Thread(task, "redirect-cache-invalidation"));
    // Coordinate local refill and invalidation without retaining a lock for every URL.
    private final Object[] locks = IntStream.range(0, 256).mapToObj(i -> new Object()).toArray();

    public ShortLinkRedirectCache(StringRedisTemplate stringRedisTemplate,
                                  RBloomFilter<String> shortUriCreateCachePenetrationBloomFilter,
                                  RedissonClient redissonClient, ShortLinkGotoMapper shortLinkGotoMapper,
                                  ShortLinkMapper shortLinkMapper, ObjectProvider<MeterRegistry> registries,
                                  @Value("${short-link.redirect-cache.local.enabled:true}") boolean enabled,
                                  @Value("${short-link.redirect-cache.local.maximum-size:10000}") long maximumSize,
                                  @Value("${short-link.redirect-cache.local.ttl-seconds:5}") long ttlSeconds,
                                  @Value("${short-link.redirect-cache.redis.delete-attempts:2}") int deleteAttempts,
                                  @Value("${short-link.redirect-cache.redis.retry-delay-ms:5000}") long retryDelayMillis) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.shortUriCreateCachePenetrationBloomFilter = shortUriCreateCachePenetrationBloomFilter;
        this.redissonClient = redissonClient;
        this.shortLinkGotoMapper = shortLinkGotoMapper;
        this.shortLinkMapper = shortLinkMapper;
        if (maximumSize <= 0 || ttlSeconds <= 0 || deleteAttempts <= 0 || retryDelayMillis <= 0) {
            throw new IllegalArgumentException("短链缓存容量、有效期和失效重试参数必须为正数");
        }
        maxTtlNanos = TimeUnit.SECONDS.toNanos(ttlSeconds);
        localCache = enabled ? Caffeine.newBuilder()
                .maximumSize(maximumSize)
                .recordStats()
                .expireAfter(new Expiry<String, LocalEntry>() {
                    @Override
                    public long expireAfterCreate(String key, LocalEntry value, long now) {
                        return Math.max(0, value.expiresAtNanos() - now);
                    }

                    @Override
                    public long expireAfterUpdate(String key, LocalEntry value, long now, long currentDuration) {
                        return expireAfterCreate(key, value, now);
                    }

                    @Override
                    public long expireAfterRead(String key, LocalEntry value, long now, long currentDuration) {
                        return currentDuration;
                    }
                }).build() : null;
        this.deleteAttempts = deleteAttempts;
        this.retryDelayMillis = retryDelayMillis;
        registry = registries.getIfAvailable();
        bloomRejected = registry == null ? null : registry.counter("shortlink.redirect.bloom.rejected");
        nullCacheHits = registry == null ? null : registry.counter("shortlink.redirect.null-cache.hits");
        if (localCache != null && registry != null) {
            CaffeineCacheMetrics.monitor(registry, localCache, "shortlink.redirect.local");
        }
    }

    public String resolve(String fullShortUrl) {
        if (localCache == null) {
            return resolveFromSharedStorage(fullShortUrl);
        }
        LocalEntry local = localCache.getIfPresent(fullShortUrl);
        if (local != null) {
            return local.url();
        }
        return resolveFromSharedStorage(fullShortUrl);
    }

    public long warmRedis(String fullShortUrl, String url, Date validDate) {
        long ttlMillis = validDate == null ? LinkUtil.getLinkCacheValidTime(null)
                : validDate.getTime() - System.currentTimeMillis();
        if (ttlMillis > 0) {
            stringRedisTemplate.opsForValue().set(GOTO_SHORT_LINK_KEY.formatted(fullShortUrl),
                    url, ttlMillis, TimeUnit.MILLISECONDS);
        }
        return ttlMillis;
    }

    public <T> T withWriteLock(String fullShortUrl, String operation, Supplier<T> action) {
        RLock lock = redissonClient.getReadWriteLock(LOCK_SHORT_LINK_RW_KEY.formatted(fullShortUrl)).writeLock();
        long started = System.nanoTime();
        lock.lock();
        long acquired = System.nanoTime();
        try {
            recordLockTime("wait", operation, acquired - started);
            return action.get();
        } finally {
            lock.unlock();
            recordLockTime("hold", operation, System.nanoTime() - acquired);
        }
    }

    private void recordLockTime(String phase, String operation, long nanos) {
        if (registry != null) {
            registry.timer("shortlink.redirect.lock", "phase", phase, "operation", operation)
                    .record(nanos, TimeUnit.NANOSECONDS);
        }
    }

    /** Called after commit while the caller holds the short link write lock. */
    public void invalidateAfterCommit(String fullShortUrl, String operation) {
        try {
            for (int attempt = 1; ; attempt++) {
                try {
                    deleteCachedEntries(fullShortUrl);
                    return;
                } catch (DataAccessException failure) {
                    if (attempt == deleteAttempts) {
                        if (registry != null) {
                            registry.counter("shortlink.redirect.invalidation.failures", "operation", operation).increment();
                        }
                        log.error("数据库已提交，短链缓存失效失败，短链={}，操作={}，将尝试后台补偿",
                                fullShortUrl, operation, failure);
                        scheduleInvalidation(fullShortUrl, operation);
                        return;
                    }
                }
            }
        } finally {
            invalidateLocal(fullShortUrl);
        }
    }

    private void deleteCachedEntries(String fullShortUrl) {
        stringRedisTemplate.delete(GOTO_SHORT_LINK_KEY.formatted(fullShortUrl));
        stringRedisTemplate.delete(GOTO_IS_NULL_SHORT_LINK_KEY.formatted(fullShortUrl));
    }

    private void invalidateLocal(String fullShortUrl) {
        if (localCache != null) {
            synchronized (lockFor(fullShortUrl)) {
                localCache.invalidate(fullShortUrl);
            }
        }
    }

    private void scheduleInvalidation(String fullShortUrl, String operation) {
        if (!pendingInvalidations.tryAcquire()) {
            log.error("短链缓存失效补偿队列已满，需要人工处理，短链={}，操作={}", fullShortUrl, operation);
            return;
        }
        try {
            invalidationRetries.schedule(() -> {
                try {
                    withWriteLock(fullShortUrl, "invalidation-retry", () -> {
                        try {
                            deleteCachedEntries(fullShortUrl);
                        } finally {
                            invalidateLocal(fullShortUrl);
                        }
                        return null;
                    });
                } catch (RuntimeException failure) {
                    log.error("短链缓存失效补偿失败，需要人工处理，短链={}，操作={}", fullShortUrl, operation, failure);
                } finally {
                    pendingInvalidations.release();
                }
            }, retryDelayMillis, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.RejectedExecutionException stopped) {
            pendingInvalidations.release();
            log.error("无法安排短链缓存失效补偿，需要人工处理，短链={}，操作={}", fullShortUrl, operation, stopped);
        }
    }

    @PreDestroy
    void stopInvalidationRetries() {
        invalidationRetries.shutdownNow();
    }

    private Object lockFor(String fullShortUrl) {
        return locks[Math.floorMod(fullShortUrl.hashCode(), locks.length)];
    }

    private String readRedis(String fullShortUrl) {
        String key = GOTO_SHORT_LINK_KEY.formatted(fullShortUrl);
        if (localCache == null) {
            String url = stringRedisTemplate.opsForValue().get(key);
            recordRedisLookup(url);
            return url;
        }
        // This monitor only coordinates Redis reads and local fills, never distributed lock acquisition.
        synchronized (lockFor(fullShortUrl)) {
            LocalEntry local = localCache.asMap().get(fullShortUrl);
            return local != null ? local.url() : readRedisAndFillLocal(fullShortUrl, key);
        }
    }

    private String readRedisAndFillLocal(String fullShortUrl, String key) {
        long started = System.nanoTime();
        List<?> result = stringRedisTemplate.execute(READ_WITH_TTL, List.of(key));
        if (result == null || result.isEmpty()) {
            recordRedisLookup(null);
            return null;
        }
        String url = (String) result.get(0);
        long ttlMillis = (Long) result.get(1);
        if (StrUtil.isNotBlank(url)) {
            cacheLocally(fullShortUrl, url, ttlMillis, started);
        }
        recordRedisLookup(url);
        return url;
    }

    private void recordRedisLookup(String url) {
        if (registry != null) {
            registry.counter("shortlink.redirect.redis.lookups",
                    "result", StrUtil.isNotBlank(url) ? "hit" : "miss").increment();
        }
    }

    private void cacheLocally(String fullShortUrl, String url, long ttlMillis, long started) {
        // Entries without a Redis expiry are served from Redis but never copied locally.
        if (localCache != null && ttlMillis > 0) {
            long deadline = started + Math.min(maxTtlNanos, TimeUnit.MILLISECONDS.toNanos(ttlMillis));
            if (deadline - System.nanoTime() > 0) {
                localCache.put(fullShortUrl, new LocalEntry(url, deadline));
            }
        }
    }

    private String resolveFromSharedStorage(String fullShortUrl) {
        String originalLink = readRedis(fullShortUrl);
        if (StrUtil.isNotBlank(originalLink)) {
            return originalLink;
        }
        boolean contains = shortUriCreateCachePenetrationBloomFilter.contains(fullShortUrl);
        if (!contains) {
            if (bloomRejected != null) {
                bloomRejected.increment();
            }
            return null;
        }
        String gotoIsNullShortLink = stringRedisTemplate.opsForValue().get(String.format(GOTO_IS_NULL_SHORT_LINK_KEY, fullShortUrl));
        if (StrUtil.isNotBlank(gotoIsNullShortLink)) {
            recordNullCacheHit();
            return null;
        }
        return withWriteLock(fullShortUrl, "refill", () -> {
            String refreshedLink = readRedis(fullShortUrl);
            if (StrUtil.isNotBlank(refreshedLink)) {
                return refreshedLink;
            }
            String cachedAbsent = stringRedisTemplate.opsForValue().get(String.format(GOTO_IS_NULL_SHORT_LINK_KEY, fullShortUrl));
            if (StrUtil.isNotBlank(cachedAbsent)) {
                recordNullCacheHit();
                return null;
            }
            if (registry != null) {
                registry.counter("shortlink.redirect.mysql.lookups").increment();
            }
            LambdaQueryWrapper<ShortLinkGotoDO> linkGotoQueryWrapper = Wrappers.lambdaQuery(ShortLinkGotoDO.class)
                    .eq(ShortLinkGotoDO::getFullShortUrl, fullShortUrl);
            ShortLinkGotoDO shortLinkGotoDO = shortLinkGotoMapper.selectOne(linkGotoQueryWrapper);
            if (shortLinkGotoDO == null) {
                stringRedisTemplate.opsForValue().set(String.format(GOTO_IS_NULL_SHORT_LINK_KEY, fullShortUrl), "-", 30, TimeUnit.MINUTES);
                return null;
            }
            LambdaQueryWrapper<ShortLinkDO> queryWrapper = Wrappers.lambdaQuery(ShortLinkDO.class)
                    .eq(ShortLinkDO::getGid, shortLinkGotoDO.getGid())
                    .eq(ShortLinkDO::getFullShortUrl, fullShortUrl)
                    .eq(ShortLinkDO::getDelFlag, 0)
                    .eq(ShortLinkDO::getEnableStatus, 0);
            ShortLinkDO shortLinkDO = shortLinkMapper.selectOne(queryWrapper);
            if (shortLinkDO == null || (shortLinkDO.getValidDate() != null && shortLinkDO.getValidDate().before(new Date()))) {
                stringRedisTemplate.opsForValue().set(String.format(GOTO_IS_NULL_SHORT_LINK_KEY, fullShortUrl), "-", 30, TimeUnit.MINUTES);
                return null;
            }
            long started = System.nanoTime();
            long ttlMillis = warmRedis(fullShortUrl, shortLinkDO.getOriginUrl(), shortLinkDO.getValidDate());
            cacheLocally(fullShortUrl, shortLinkDO.getOriginUrl(), ttlMillis, started);
            return shortLinkDO.getOriginUrl();
        });
    }

    private void recordNullCacheHit() {
        if (nullCacheHits != null) {
            nullCacheHits.increment();
        }
    }

    private record LocalEntry(String url, long expiresAtNanos) {
    }
}
