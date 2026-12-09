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

package com.nageoffer.shortlink.project.mq.consumer;

import com.alibaba.fastjson2.JSON;
import com.nageoffer.shortlink.project.dto.biz.ShortLinkStatsRecordDTO;
import com.nageoffer.shortlink.project.mq.producer.RabbitStatsPublisher;
import com.nageoffer.shortlink.project.service.impl.ShortLinkStatsProcessService;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.io.IOException;

import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.DEAD_EXCHANGE;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.DEAD_ROUTING_KEY;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.QUEUE;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.RETRY_COUNT;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.RETRY_EXCHANGE;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.RETRY_ROUTING_KEY;

@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "short-link.stats.transport", havingValue = "rabbitmq", matchIfMissing = true)
public class RabbitShortLinkStatsConsumer {

    private final RabbitStatsPublisher publisher;
    private final ShortLinkStatsProcessService statsService;

    @Value("${short-link.stats.rabbitmq.max-retries:3}")
    private int maxRetries;

    @Value("${short-link.stats.rabbitmq.forward-budget-ms:3000}")
    private long forwardBudgetMs;

    @RabbitListener(queues = QUEUE, ackMode = "MANUAL")
    public void onMessage(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        ShortLinkStatsRecordDTO event;
        try {
            event = decode(message);
        } catch (RuntimeException invalid) {
            forwardFailure(message, channel, tag, 0, false, "InvalidEvent");
            return;
        }

        boolean applied;
        long started = System.nanoTime();
        try {
            applied = statsService.save(event);
        } catch (RuntimeException failure) {
            int retryCount = retryCount(message);
            boolean retryable = !(failure instanceof IllegalArgumentException
                    || failure instanceof DataIntegrityViolationException);
            forwardFailure(message, channel, tag, retryCount, retryable && retryCount < maxRetries,
                    failure.getClass().getSimpleName());
            return;
        }
        acknowledge(channel, tag);
        log.debug("统计消息已确认，eventId={}, applied={}, durationMs={}", event.getEventId(), applied,
                (System.nanoTime() - started) / 1_000_000);
    }

    private ShortLinkStatsRecordDTO decode(Message message) {
        ShortLinkStatsRecordDTO event = JSON.parseObject(message.getBody(), ShortLinkStatsRecordDTO.class);
        if (event == null || event.getEventId() == null || event.getEventId().isBlank()
                || event.getEventId().length() > 64
                || !"SHORT_LINK_VISITED".equals(event.getEventType())
                || !Integer.valueOf(1).equals(event.getSchemaVersion())
                || event.getFullShortUrl() == null || event.getFullShortUrl().isBlank()
                || event.getCurrentDate() == null || event.getUv() == null
                || event.getRemoteAddr() == null || event.getUvFirstFlag() == null
                || event.getUipFirstFlag() == null) {
            throw new IllegalArgumentException("缺少短链接统计事件字段");
        }
        return event;
    }

    private int retryCount(Message message) {
        Object count = message.getMessageProperties().getHeaders().get(RETRY_COUNT);
        return count instanceof Number number ? Math.max(0, number.intValue()) : 0;
    }

    private void forwardFailure(Message original, Channel channel, long tag,
                                int retryCount, boolean retry, String reason) throws IOException {
        String eventId = original.getMessageProperties().getMessageId();
        Message successor = MessageBuilder.withBody(original.getBody())
                .setMessageId(eventId)
                .setContentType(original.getMessageProperties().getContentType())
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setHeader(RETRY_COUNT, retry ? retryCount + 1 : retryCount)
                .setHeader("failure-type", reason)
                .build();
        try {
            publisher.publish(retry ? RETRY_EXCHANGE : DEAD_EXCHANGE,
                    retry ? RETRY_ROUTING_KEY : DEAD_ROUTING_KEY, successor, 1, forwardBudgetMs);
        } catch (RabbitStatsPublisher.PublishException failure) {
            log.warn("统计消息转发未确认，原消息将重新入队，eventId={}, reason={}", eventId, reason);
            requeueAfterBackoff(channel, tag);
            return;
        }
        log.warn("统计消息已转发，eventId={}, retryCount={}, retry={}, reason={}",
                eventId, retryCount, retry, reason);
        acknowledge(channel, tag);
    }

    private void acknowledge(Channel channel, long tag) throws IOException {
        try {
            channel.basicAck(tag, false);
        } catch (IOException | RuntimeException failure) {
            abort(channel, failure);
            throw failure;
        }
    }

    private void requeueAfterBackoff(Channel channel, long tag) throws IOException {
        try {
            Thread.sleep(1000);
            channel.basicNack(tag, false, true);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            abort(channel, interrupted);
            throw new IOException("统计消息重新入队等待被中断", interrupted);
        } catch (IOException | RuntimeException failure) {
            abort(channel, failure);
            throw failure;
        }
    }

    private void abort(Channel channel, Exception original) {
        try {
            channel.abort();
        } catch (IOException | RuntimeException closeFailure) {
            original.addSuppressed(closeFailure);
        }
    }
}
