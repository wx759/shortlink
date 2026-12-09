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

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@ConditionalOnProperty(name = "short-link.stats.transport", havingValue = "rabbitmq", matchIfMissing = true)
public class RabbitStatsPublisher {

    private final RabbitTemplate rabbitTemplate;
    private final ExecutorService executor;

    public RabbitStatsPublisher(RabbitTemplate rabbitTemplate,
                                @Qualifier("statsPublishExecutor") ExecutorService executor) {
        this.rabbitTemplate = rabbitTemplate;
        this.executor = executor;
    }

    public void publish(String exchange, String routingKey, Message message, int attempts, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        Future<?> publication;
        try {
            publication = executor.submit(() -> {
                publishWithinDeadline(exchange, routingKey, message, attempts, deadline);
                return null;
            });
        } catch (RejectedExecutionException busy) {
            throw new PublishException("统计发布线程已满", busy);
        }
        try {
            publication.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            publication.cancel(true);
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
                                       int attempts, long deadline) throws InterruptedException {
        Exception lastFailure = null;
        for (int attempt = 0; attempt < attempts; attempt++) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
                break;
            }
            long attemptDeadline = System.nanoTime() + remaining / (attempts - attempt);
            CorrelationData correlation = new CorrelationData(UUID.randomUUID().toString());
            try {
                rabbitTemplate.send(exchange, routingKey, MessageBuilder.fromMessage(message).build(), correlation);
                CorrelationData.Confirm confirm = correlation.getFuture()
                        .get(Math.max(0, attemptDeadline - System.nanoTime()), TimeUnit.NANOSECONDS);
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

    private static class UnroutableMessageException extends RuntimeException {
    }

    public static class PublishException extends RuntimeException {
        public PublishException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
