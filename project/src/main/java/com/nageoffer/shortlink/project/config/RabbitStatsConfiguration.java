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

package com.nageoffer.shortlink.project.config;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration
@ConditionalOnProperty(name = "short-link.stats.transport", havingValue = "rabbitmq", matchIfMissing = true)
public class RabbitStatsConfiguration {

    public static final String EXCHANGE = "shortlink.stats.exchange";
    public static final String QUEUE = "shortlink.stats.queue";
    public static final String ROUTING_KEY = "shortlink.stats";
    public static final String RETRY_EXCHANGE = "shortlink.stats.retry.exchange";
    public static final String RETRY_ROUTING_KEY = "shortlink.stats.retry";
    public static final String DEAD_EXCHANGE = "shortlink.stats.dead.exchange";
    public static final String DEAD_ROUTING_KEY = "shortlink.stats.dead";
    public static final String RETRY_COUNT = "retry-count";

    @Bean
    public Declarables statsTopology(@Value("${short-link.stats.rabbitmq.retry-delay-ms:5000}") int retryDelayMs) {
        DirectExchange exchange = new DirectExchange(EXCHANGE);
        DirectExchange retryExchange = new DirectExchange(RETRY_EXCHANGE);
        DirectExchange deadExchange = new DirectExchange(DEAD_EXCHANGE);
        Queue queue = QueueBuilder.durable(QUEUE).build();
        Queue retryQueue = QueueBuilder.durable("shortlink.stats.retry.queue")
                .ttl(retryDelayMs)
                .deadLetterExchange(EXCHANGE)
                .deadLetterRoutingKey(ROUTING_KEY)
                .build();
        Queue deadQueue = QueueBuilder.durable("shortlink.stats.dlq").build();
        return new Declarables(exchange, retryExchange, deadExchange, queue, retryQueue, deadQueue,
                BindingBuilder.bind(queue).to(exchange).with(ROUTING_KEY),
                BindingBuilder.bind(retryQueue).to(retryExchange).with(RETRY_ROUTING_KEY),
                BindingBuilder.bind(deadQueue).to(deadExchange).with(DEAD_ROUTING_KEY));
    }

    @Bean(destroyMethod = "shutdownNow")
    public ExecutorService statsPublishExecutor(
            @Value("${short-link.stats.rabbitmq.publish-workers:4}") int workers,
            @Value("${short-link.stats.rabbitmq.publish-queue-capacity:0}") int queueCapacity,
            ObjectProvider<MeterRegistry> registries) {
        if (workers <= 0 || queueCapacity < 0) {
            throw new IllegalArgumentException("RabbitMQ publish workers must be positive and queue capacity must be nonnegative");
        }
        BlockingQueue<Runnable> queue = queueCapacity == 0
                ? new SynchronousQueue<>() : new ArrayBlockingQueue<>(queueCapacity);
        ThreadPoolExecutor executor = new ThreadPoolExecutor(workers, workers, 0, TimeUnit.MILLISECONDS,
                queue, task -> new Thread(task, "stats-rabbit-publisher"), new ThreadPoolExecutor.AbortPolicy());
        registries.ifAvailable(registry ->
                new ExecutorServiceMetrics(executor, "stats-publisher", Tags.empty()).bindTo(registry));
        return executor;
    }
}
