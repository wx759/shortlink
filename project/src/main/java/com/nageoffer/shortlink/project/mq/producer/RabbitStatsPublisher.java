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

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.DEAD_ROUTING_KEY;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.RETRY_ROUTING_KEY;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.ROUTING_KEY;

@Component
@ConditionalOnProperty(name = "short-link.stats.transport", havingValue = "rabbitmq", matchIfMissing = true)
public class RabbitStatsPublisher {

    private final RabbitTemplate rabbitTemplate;
    private final ExecutorService executor;
    private final Map<String, PublishMetrics> metricsByRoutingKey;
    private final PublishMetrics untrackedMetrics;

    public RabbitStatsPublisher(RabbitTemplate rabbitTemplate,
                                @Qualifier("statsPublishExecutor") ExecutorService executor,
                                ObjectProvider<MeterRegistry> registries) {
        this.rabbitTemplate = rabbitTemplate;
        this.executor = executor;
        CompositeMeterRegistry untrackedRegistry = new CompositeMeterRegistry();
        MeterRegistry registry = registries.getIfAvailable(() -> untrackedRegistry);
        metricsByRoutingKey = Map.of(
                ROUTING_KEY, new PublishMetrics(registry, ROUTING_KEY),
                RETRY_ROUTING_KEY, new PublishMetrics(registry, RETRY_ROUTING_KEY),
                DEAD_ROUTING_KEY, new PublishMetrics(registry, DEAD_ROUTING_KEY));
        untrackedMetrics = new PublishMetrics(untrackedRegistry, "untracked");
    }

    public void publish(String exchange, String routingKey, Message message, int attempts, long timeoutMs) {
        long started = System.nanoTime();
        PublishMetrics metrics = routingKey == null ? untrackedMetrics
                : metricsByRoutingKey.getOrDefault(routingKey, untrackedMetrics);
        long deadline = started + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        boolean success = false;
        try {
            Future<?> publication = submit(exchange, routingKey, message, attempts, deadline, metrics);
            awaitPublication(publication, deadline, metrics);
            success = true;
        } finally {
            recordElapsed(metrics.total, started);
            (success ? metrics.success : metrics.failure).increment();
        }
    }

    private Future<?> submit(String exchange, String routingKey, Message message, int attempts,
                             long deadline, PublishMetrics metrics) {
        Future<?> publication;
        long submittedAt = System.nanoTime();
        try {
            try {
                publication = executor.submit(() -> {
                    long startedAt = System.nanoTime();
                    metrics.executorWait.record(startedAt - submittedAt, TimeUnit.NANOSECONDS);
                    publishWithinDeadline(exchange, routingKey, message, attempts, deadline, metrics);
                    return null;
                });
            } finally {
                recordElapsed(metrics.submit, submittedAt);
            }
        } catch (RejectedExecutionException busy) {
            metrics.rejected.increment();
            throw new PublishException("统计发布线程已满", busy);
        }
        metrics.submitted.increment();
        return publication;
    }

    private void awaitPublication(Future<?> publication, long deadline, PublishMetrics metrics) {
        try {
            publication.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            publication.cancel(true);
            metrics.callerTimeout.increment();
            throw new PublishException("统计发布超时，发布结果未知", timeout);
        } catch (InterruptedException interrupted) {
            publication.cancel(true);
            Thread.currentThread().interrupt();
            throw new PublishException("统计发布等待被中断，发布结果未知", interrupted);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof PublishException publishFailure) {
                throw publishFailure;
            }
            throw new PublishException("统计发布失败", failed.getCause());
        }
    }

    private void publishWithinDeadline(String exchange, String routingKey, Message message,
                                       int attempts, long deadline, PublishMetrics metrics) throws InterruptedException {
        Exception lastFailure = null;
        for (int attempt = 0; attempt < attempts; attempt++) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
                break;
            }
            long attemptDeadline = System.nanoTime() + remaining / (attempts - attempt);
            metrics.attempts.increment();
            CorrelationData correlation = new CorrelationData(UUID.randomUUID().toString());
            try {
                Message outbound = MessageBuilder.fromMessage(message).build();
                long sendStarted = System.nanoTime();
                try {
                    rabbitTemplate.send(exchange, routingKey, outbound, correlation);
                } finally {
                    recordElapsed(metrics.send, sendStarted);
                }
                CorrelationData.Confirm confirm = awaitConfirm(correlation, attemptDeadline, metrics);
                if (correlation.getReturned() != null) {
                    throw new UnroutableMessageException();
                }
                if (confirm.isAck()) {
                    return;
                }
                lastFailure = new PublishException("RabbitMQ 拒绝确认统计消息", null);
            } catch (UnroutableMessageException unroutable) {
                throw new PublishException("RabbitMQ 统计消息未匹配队列", unroutable);
            } catch (RuntimeException | ExecutionException | TimeoutException failure) {
                lastFailure = failure;
            }
        }
        throw new PublishException("未能确认统计消息已入队", lastFailure);
    }

    private CorrelationData.Confirm awaitConfirm(CorrelationData correlation, long deadline, PublishMetrics metrics)
            throws InterruptedException, ExecutionException, TimeoutException {
        CorrelationData.Confirm confirm;
        long started = System.nanoTime();
        try {
            try {
                confirm = correlation.getFuture().get(Math.max(0, deadline - started), TimeUnit.NANOSECONDS);
            } finally {
                recordElapsed(metrics.confirmWait, started);
            }
        } catch (TimeoutException timeout) {
            metrics.confirmTimeout.increment();
            throw timeout;
        } catch (ExecutionException failed) {
            metrics.confirmError.increment();
            throw failed;
        }
        if (confirm.isAck()) {
            metrics.confirmAck.increment();
        } else if (confirm.getReason() == null) {
            metrics.confirmNack.increment();
        } else {
            // Spring AMQP supplies a reason for framework-generated negative confirms.
            metrics.confirmError.increment();
        }
        return confirm;
    }

    private static void recordElapsed(Timer timer, long started) {
        timer.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    }

    private static final class PublishMetrics {

        private static final String PREFIX = "shortlink.stats.publish.";
        private final Timer total;
        private final Timer submit;
        private final Timer executorWait;
        private final Timer send;
        private final Timer confirmWait;
        private final Counter submitted;
        private final Counter rejected;
        private final Counter attempts;
        private final Counter confirmAck;
        private final Counter confirmNack;
        private final Counter confirmTimeout;
        private final Counter confirmError;
        private final Counter callerTimeout;
        private final Counter success;
        private final Counter failure;

        private PublishMetrics(MeterRegistry registry, String routingKey) {
            total = registry.timer(PREFIX + "total", "routingKey", routingKey);
            submit = registry.timer(PREFIX + "submit", "routingKey", routingKey);
            executorWait = registry.timer(PREFIX + "executor.wait", "routingKey", routingKey);
            send = registry.timer(PREFIX + "send", "routingKey", routingKey);
            confirmWait = registry.timer(PREFIX + "confirm.wait", "routingKey", routingKey);
            submitted = registry.counter(PREFIX + "submitted", "routingKey", routingKey);
            rejected = registry.counter(PREFIX + "rejected", "routingKey", routingKey);
            attempts = registry.counter(PREFIX + "attempts", "routingKey", routingKey);
            confirmAck = registry.counter(PREFIX + "confirm.ack", "routingKey", routingKey);
            confirmNack = registry.counter(PREFIX + "confirm.nack", "routingKey", routingKey);
            confirmTimeout = registry.counter(PREFIX + "confirm.timeout", "routingKey", routingKey);
            confirmError = registry.counter(PREFIX + "confirm.error", "routingKey", routingKey);
            callerTimeout = registry.counter(PREFIX + "caller.timeout", "routingKey", routingKey);
            success = registry.counter(PREFIX + "success", "routingKey", routingKey);
            failure = registry.counter(PREFIX + "failure", "routingKey", routingKey);
        }
    }

    private static class UnroutableMessageException extends RuntimeException {
    }

    public static class PublishException extends RuntimeException {
        public PublishException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
