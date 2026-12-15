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
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Opt-in JSONL trace for an isolated benchmark. File writes stay off the publish threads. */
@Slf4j
final class RabbitPublishTrace {

    private final ArrayBlockingQueue<Stage> queue = new ArrayBlockingQueue<>(32768);
    private final AtomicLong invocations = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final Thread writer;
    private volatile boolean closing;
    private volatile boolean failed;

    RabbitPublishTrace(Path path) throws IOException {
        BufferedWriter file = Files.newBufferedWriter(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        writer = new Thread(() -> write(file), "stats-publish-trace");
        writer.setDaemon(true);
        writer.start();
    }

    Invocation begin(String eventId, String routingKey) {
        return new Invocation(invocations.incrementAndGet(), eventId, routingKey);
    }

    private void write(BufferedWriter file) {
        try (file) {
            while (!closing || !queue.isEmpty()) {
                Stage entry = queue.poll(100, TimeUnit.MILLISECONDS);
                if (entry == null) {
                    file.flush();
                    continue;
                }
                file.write(JSON.toJSONString(entry));
                file.newLine();
            }
            file.write(JSON.toJSONString(new Summary(dropped.get())));
            file.newLine();
        } catch (IOException | InterruptedException | RuntimeException failure) {
            failed = true;
            log.error("RabbitMQ publish trace could not be written", failure);
        }
    }

    void close() {
        closing = true;
        try {
            writer.join(5000);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    final class Invocation {
        private final long id;
        private final String eventId;
        private final String routingKey;

        private Invocation(long id, String eventId, String routingKey) {
            this.id = id;
            this.eventId = eventId;
            this.routingKey = routingKey;
        }

        void record(String stage, int attempt, long started, long ended, String detail) {
            if (failed || !queue.offer(new Stage(id, eventId, routingKey, stage, attempt,
                    Instant.now().toString(), ended, ended - started, detail))) {
                dropped.incrementAndGet();
            }
        }
    }

    record Stage(long invocation, String eventId, String routingKey, String stage, int attemptNo,
                 String at, long nanoTime, long elapsedNs, String detail) {
    }

    record Summary(long dropped) {
    }
}
