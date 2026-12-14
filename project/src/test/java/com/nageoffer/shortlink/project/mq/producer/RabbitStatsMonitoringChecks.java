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

package com.nageoffer.shortlink.project.mq.producer;

import com.nageoffer.shortlink.project.config.RabbitStatsConfiguration;
import com.nageoffer.shortlink.project.dto.biz.ShortLinkStatsRecordDTO;
import com.nageoffer.shortlink.project.service.impl.ShortLinkStatsProcessService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Dependency-free checks for the publisher and the fixed location branch. */
public class RabbitStatsMonitoringChecks {

    private static final String NORMAL = RabbitStatsConfiguration.ROUTING_KEY;
    private static final String RETRY = RabbitStatsConfiguration.RETRY_ROUTING_KEY;
    private static final String DEAD = RabbitStatsConfiguration.DEAD_ROUTING_KEY;
    private static final String PREFIX = "shortlink.stats.publish.";
    private static final Message MESSAGE = new Message(new byte[0]);

    public static void main(String[] args) throws Exception {
        retryCountsEachAttempt();
        brokerNackAndFrameworkFailureAreDistinct();
        saturatedPoolRejectsWithoutStartingTask();
        callerTimeoutCancelsWorkerWithoutCreatingNack();
        fixedLocationBypassesLookup();
        System.out.println("PASS: publish timers, retries, ACK/NACK, rejection, caller timeout, executor metrics, fixed locale");
    }

    private static void retryCountsEachAttempt() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                AtomicInteger attempts = new AtomicInteger();
                RabbitStatsPublisher publisher = publisher(executor, registry, correlation -> {
                    if (attempts.incrementAndGet() == 2) {
                        correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
                    }
                });
                publisher.publish("exchange", RETRY, MESSAGE, 2, 600);
                expectCounter(registry, RETRY, "attempts", 2);
                expectCounter(registry, RETRY, "submitted", 1);
                expectCounter(registry, RETRY, "confirm.ack", 1);
                expectCounter(registry, RETRY, "confirm.timeout", 1);
                expectCounter(registry, RETRY, "caller.timeout", 0);
                expectCounter(registry, RETRY, "success", 1);
                expectCounter(registry, NORMAL, "attempts", 0);
                expectTimer(registry, RETRY, "send", 2);
                expectTimer(registry, RETRY, "confirm.wait", 2);
                expectTimer(registry, RETRY, "executor.wait", 1);
                expectTimer(registry, RETRY, "submit", 1);
                expectTimer(registry, RETRY, "total", 1);
            } finally {
                executor.shutdownNow();
            }
        } finally {
            registry.close();
        }
    }

    private static void brokerNackAndFrameworkFailureAreDistinct() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                AtomicInteger attempts = new AtomicInteger();
                RabbitStatsPublisher publisher = publisher(executor, registry, correlation -> correlation.getFuture()
                        .complete(new CorrelationData.Confirm(false,
                                attempts.incrementAndGet() == 1 ? null : "channel closed")));
                expectFailure(() -> publisher.publish("exchange", DEAD, MESSAGE, 2, 500), "未能确认统计消息已入队");
                expectCounter(registry, DEAD, "confirm.nack", 1);
                expectCounter(registry, DEAD, "confirm.error", 1);
                expectCounter(registry, DEAD, "failure", 1);
                expectTimer(registry, DEAD, "total", 1);
            } finally {
                executor.shutdownNow();
            }
        } finally {
            registry.close();
        }
    }

    private static void saturatedPoolRejectsWithoutStartingTask() throws InterruptedException {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            ExecutorService executor = new RabbitStatsConfiguration().statsPublishExecutor(4, provider(registry));
            CountDownLatch started = new CountDownLatch(4);
            CountDownLatch release = new CountDownLatch(1);
            try {
                expectGauge(registry, "executor.pool.size", 0);
                for (int i = 0; i < 4; i++) {
                    executor.execute(() -> {
                        started.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    });
                }
                require(started.await(3, TimeUnit.SECONDS), "four workers should start");
                expectGauge(registry, "executor.pool.size", 4);
                expectGauge(registry, "executor.active", 4);
                expectGauge(registry, "executor.queued", 0);
                expectGauge(registry, "executor.queue.remaining", 0);
                require(registry.get("executor.completed").tag("name", "stats-publisher")
                        .functionCounter().count() == 0, "completed metric before release");
                RabbitStatsPublisher publisher = publisher(executor, registry, ignored -> {
                    throw new AssertionError("Rejected task was executed");
                });
                expectFailure(() -> publisher.publish("exchange", NORMAL, MESSAGE, 2, 250), "统计发布线程已满");
                expectCounter(registry, NORMAL, "rejected", 1);
                expectCounter(registry, NORMAL, "submitted", 0);
                expectCounter(registry, NORMAL, "attempts", 0);
                expectCounter(registry, NORMAL, "failure", 1);
                expectTimer(registry, NORMAL, "executor.wait", 0);
                expectTimer(registry, NORMAL, "submit", 1);
                expectTimer(registry, NORMAL, "total", 1);
            } finally {
                release.countDown();
                executor.shutdownNow();
            }
        } finally {
            registry.close();
        }
    }

    private static void callerTimeoutCancelsWorkerWithoutCreatingNack() throws InterruptedException {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            ExecutorService executor = Executors.newSingleThreadExecutor();
            CountDownLatch interrupted = new CountDownLatch(1);
            try {
                RabbitStatsPublisher publisher = publisher(executor, registry, ignored -> {
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException cancelled) {
                        interrupted.countDown();
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Test send interrupted", cancelled);
                    }
                });
                expectFailure(() -> publisher.publish("exchange", NORMAL, MESSAGE, 1, 250), "统计发布超时，发布结果未知");
                require(interrupted.await(3, TimeUnit.SECONDS), "caller timeout must interrupt the worker");
                expectCounter(registry, NORMAL, "caller.timeout", 1);
                expectCounter(registry, NORMAL, "confirm.timeout", 0);
                expectCounter(registry, NORMAL, "confirm.nack", 0);
                expectCounter(registry, NORMAL, "failure", 1);
                expectTimer(registry, NORMAL, "confirm.wait", 0);
                expectTimer(registry, NORMAL, "total", 1);
            } finally {
                executor.shutdownNow();
                require(executor.awaitTermination(3, TimeUnit.SECONDS), "worker must finish after cancellation");
                expectTimer(registry, NORMAL, "send", 1);
            }
        } finally {
            registry.close();
        }
    }

    private static void fixedLocationBypassesLookup() throws ReflectiveOperationException {
        ShortLinkStatsProcessService service = new ShortLinkStatsProcessService(null, null);
        var mode = ShortLinkStatsProcessService.class.getDeclaredField("localeMode");
        require(mode.getAnnotation(Value.class).value().endsWith(":amap}"), "amap must be the default");
        mode.setAccessible(true);
        mode.set(service, "fixed");
        var resolve = ShortLinkStatsProcessService.class.getDeclaredMethod("resolveLocation", ShortLinkStatsRecordDTO.class);
        resolve.setAccessible(true);
        // A null event has no IP. Fixed mode must return before reading the event.
        var location = resolve.invoke(service, (Object) null);
        require(new ShortLinkStatsProcessService.Location("测试省份", "测试城市", "TEST").equals(location),
                "fixed location should work without an IP");
    }

    private static RabbitStatsPublisher publisher(ExecutorService executor, MeterRegistry registry,
                                                  Consumer<CorrelationData> sendResult) {
        RabbitTemplate template = new RabbitTemplate() {
            @Override
            public void send(String exchange, String routingKey, Message message, CorrelationData correlation) {
                sendResult.accept(correlation);
            }
        };
        return new RabbitStatsPublisher(template, executor, provider(registry));
    }

    private static ObjectProvider<MeterRegistry> provider(MeterRegistry registry) {
        StaticListableBeanFactory beans = new StaticListableBeanFactory();
        beans.addBean("registry", registry);
        return beans.getBeanProvider(MeterRegistry.class);
    }

    private static void expectFailure(Runnable action, String message) {
        try {
            action.run();
            throw new AssertionError("Expected publish failure: " + message);
        } catch (RabbitStatsPublisher.PublishException failure) {
            require(message.equals(failure.getMessage()), "unexpected failure: " + failure.getMessage());
        }
    }

    private static void expectCounter(MeterRegistry registry, String routingKey, String name, long expected) {
        require(registry.get(PREFIX + name).tag("routingKey", routingKey).counter().count() == expected, name);
    }

    private static void expectTimer(MeterRegistry registry, String routingKey, String name, long expected) {
        require(registry.get(PREFIX + name).tag("routingKey", routingKey).timer().count() == expected, name);
    }

    private static void expectGauge(MeterRegistry registry, String name, long expected) {
        require(registry.get(name).tag("name", "stats-publisher").gauge().value() == expected, name);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
