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
import jakarta.annotation.PreDestroy;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Path;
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
    private RabbitPublishTrace trace;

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

    @Value("${short-link.stats.rabbitmq.publish-trace-file:}")
    void configureTrace(String file) throws IOException {
        if (!file.isBlank()) {
            trace = new RabbitPublishTrace(Path.of(file));
        }
    }

    @PreDestroy
    void closeTrace() {
        if (trace != null) {
            trace.close();
        }
    }

    public void publish(String exchange, String routingKey, Message message, int attempts, long timeoutMs) {
        long started = System.nanoTime();
        PublishMetrics metrics = routingKey == null ? untrackedMetrics
                : metricsByRoutingKey.getOrDefault(routingKey, untrackedMetrics);
        long deadline = started + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        var event = trace == null ? null : trace.begin(message.getMessageProperties().getMessageId(), routingKey);
        boolean success = false;
        try {
            Future<?> publication = submit(exchange, routingKey, message, attempts, deadline, metrics, event);
            awaitPublication(publication, deadline, started, metrics, event);
            success = true;
        } finally {
            recordElapsed(metrics.total, started);
            (success ? metrics.success : metrics.failure).increment();
            stage(event, success ? "CALLER_FINAL_SUCCESS" : "CALLER_FINAL_FAILURE", 0, started, null);
        }
    }

    private Future<?> submit(String exchange, String routingKey, Message message, int attempts,
                             long deadline, PublishMetrics metrics, RabbitPublishTrace.Invocation event) {
        Future<?> publication;
        stage(event, "TASK_SUBMIT_STARTED", 0, System.nanoTime(), null);
        long submittedAt = System.nanoTime();
        try {
            try {
                publication = executor.submit(() -> {
                    long startedAt = System.nanoTime();
                    metrics.executorWait.record(startedAt - submittedAt, TimeUnit.NANOSECONDS);
                    stage(event, "TASK_STARTED", 0, submittedAt, startedAt, null);
                    try {
                        publishWithinDeadline(exchange, routingKey, message, attempts, deadline, metrics, event);
                        stage(event, "TASK_FINAL_SUCCESS", 0, startedAt, null);
                    } catch (InterruptedException | RuntimeException | Error failure) {
                        if (failure instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
                            stage(event, "TASK_INTERRUPTED", 0, startedAt, failure.getClass().getSimpleName());
                        }
                        stage(event, "TASK_FINAL_FAILURE", 0, startedAt, failure.getClass().getSimpleName());
                        throw failure;
                    }
                    return null;
                });
            } finally {
                recordElapsed(metrics.submit, submittedAt);
            }
        } catch (RejectedExecutionException busy) {
            metrics.rejected.increment();
            stage(event, "TASK_REJECTED", 0, submittedAt, null);
            throw new PublishException("统计发布线程已满", busy);
        }
        metrics.submitted.increment();
        stage(event, "TASK_SUBMITTED", 0, submittedAt, null);
        return publication;
    }

    private void awaitPublication(Future<?> publication, long deadline, long started, PublishMetrics metrics,
                                  RabbitPublishTrace.Invocation event) {
        try {
            publication.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            long timedOut = System.nanoTime();
            boolean cancelled = publication.cancel(true);
            metrics.callerTimeout.increment();
            stage(event, "CALLER_TIMEOUT", 0, started, timedOut, null);
            stage(event, "CANCEL_REQUESTED", 0, timedOut, Boolean.toString(cancelled));
            throw new PublishException("统计发布超时，发布结果未知", timeout);
        } catch (InterruptedException interrupted) {
            boolean cancelled = publication.cancel(true);
            Thread.currentThread().interrupt();
            stage(event, "CALLER_INTERRUPTED", 0, started, null);
            stage(event, "CANCEL_REQUESTED", 0, started, Boolean.toString(cancelled));
            throw new PublishException("统计发布等待被中断，发布结果未知", interrupted);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof PublishException publishFailure) {
                throw publishFailure;
            }
            throw new PublishException("统计发布失败", failed.getCause());
        }
    }

    private void publishWithinDeadline(String exchange, String routingKey, Message message,
                                       int attempts, long deadline, PublishMetrics metrics,
                                       RabbitPublishTrace.Invocation event) throws InterruptedException {
        Exception lastFailure = null;
        for (int attempt = 0; attempt < attempts; attempt++) {
            long attemptStarted = System.nanoTime();
            long remaining = deadline - attemptStarted;
            int attemptNo = attempt + 1;
            if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
                stage(event, "TASK_STOPPED_BEFORE_ATTEMPT", attemptNo, attemptStarted,
                        remaining <= 0 ? "BUDGET_EXHAUSTED" : "INTERRUPTED");
                break;
            }
            long attemptDeadline = System.nanoTime() + remaining / (attempts - attempt);
            metrics.attempts.increment();
            stage(event, "ATTEMPT_STARTED", attemptNo, attemptStarted, null);
            CorrelationData correlation = new CorrelationData(UUID.randomUUID().toString());
            try {
                Message outbound = MessageBuilder.fromMessage(message).build();
                long sendStarted = System.nanoTime();
                stage(event, "SEND_STARTED", attemptNo, sendStarted, sendStarted, null);
                try {
                    try {
                        rabbitTemplate.send(exchange, routingKey, outbound, correlation);
                    } finally {
                        recordElapsed(metrics.send, sendStarted);
                    }
                    stage(event, "SEND_COMPLETED", attemptNo, sendStarted, null);
                } catch (RuntimeException failed) {
                    stage(event, "SEND_FAILED", attemptNo, sendStarted, failed.getClass().getSimpleName());
                    throw failed;
                }
                CorrelationData.Confirm confirm = awaitConfirm(correlation, attemptDeadline, metrics, event, attemptNo);
                if (correlation.getReturned() != null) {
                    stage(event, "MESSAGE_RETURNED", attemptNo, attemptStarted, "UNROUTABLE");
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
            } finally {
                stage(event, "ATTEMPT_FINISHED", attemptNo, attemptStarted, null);
            }
            if (attemptNo < attempts) {
                stage(event, "RETRY_SCHEDULED", attemptNo + 1, attemptStarted, null);
            }
        }
        throw new PublishException("未能确认统计消息已入队", lastFailure);
    }

    private CorrelationData.Confirm awaitConfirm(CorrelationData correlation, long deadline, PublishMetrics metrics,
                                                 RabbitPublishTrace.Invocation event, int attemptNo)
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
            stage(event, "CONFIRM_TIMEOUT", attemptNo, started, null);
            throw timeout;
        } catch (ExecutionException failed) {
            metrics.confirmError.increment();
            stage(event, "CONFIRM_ERROR", attemptNo, started, failed.getClass().getSimpleName());
            throw failed;
        } catch (InterruptedException interrupted) {
            stage(event, "CONFIRM_INTERRUPTED", attemptNo, started, null);
            throw interrupted;
        }
        if (confirm.isAck()) {
            metrics.confirmAck.increment();
            stage(event, "CONFIRM_ACK", attemptNo, started, null);
        } else if (confirm.getReason() == null) {
            metrics.confirmNack.increment();
            stage(event, "CONFIRM_NACK", attemptNo, started, "BROKER_NACK");
        } else {
            // Spring AMQP supplies a reason for framework-generated negative confirms.
            metrics.confirmError.increment();
            stage(event, "CONFIRM_ERROR", attemptNo, started, "FRAMEWORK_NEGATIVE_CONFIRM");
        }
        return confirm;
    }

    private static void stage(RabbitPublishTrace.Invocation event, String name, int attempt, long started, String detail) {
        if (event != null) {
            stage(event, name, attempt, started, System.nanoTime(), detail);
        }
    }

    private static void stage(RabbitPublishTrace.Invocation event, String name, int attempt, long started, long ended,
                              String detail) {
        if (event != null) {
            event.record(name, attempt, started, ended, detail);
        }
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
