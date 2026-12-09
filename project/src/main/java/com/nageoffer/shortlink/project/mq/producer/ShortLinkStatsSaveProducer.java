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

import com.alibaba.fastjson2.JSON;
import com.nageoffer.shortlink.project.dto.biz.ShortLinkStatsRecordDTO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static com.nageoffer.shortlink.project.common.constant.RedisKeyConstant.SHORT_LINK_STATS_STREAM_TOPIC_KEY;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.EXCHANGE;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.RETRY_COUNT;
import static com.nageoffer.shortlink.project.config.RabbitStatsConfiguration.ROUTING_KEY;

@Slf4j
@Component
@RequiredArgsConstructor
public class ShortLinkStatsSaveProducer {

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectProvider<RabbitStatsPublisher> rabbitPublisher;

    @Value("${short-link.stats.transport:rabbitmq}")
    private String transport;

    @Value("${short-link.stats.rabbitmq.publish-budget-ms:250}")
    private long publishBudgetMs;

    public void send(ShortLinkStatsRecordDTO statsRecord) {
        String payload = JSON.toJSONString(statsRecord);
        if ("redis".equals(transport)) {
            stringRedisTemplate.opsForStream().add(SHORT_LINK_STATS_STREAM_TOPIC_KEY, Map.of("statsRecord", payload));
            return;
        }
        rabbitPublisher.getObject().publish(EXCHANGE, ROUTING_KEY,
                MessageBuilder.withBody(payload.getBytes(StandardCharsets.UTF_8))
                        .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                        .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                        .setMessageId(statsRecord.getEventId())
                        .setHeader(RETRY_COUNT, 0)
                        .build(), 2, publishBudgetMs);
        log.debug("统计事件已确认发布，eventId={}", statsRecord.getEventId());
    }
}
