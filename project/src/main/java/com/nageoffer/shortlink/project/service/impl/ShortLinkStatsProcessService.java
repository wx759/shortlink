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

package com.nageoffer.shortlink.project.service.impl;

import cn.hutool.http.HttpUtil;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.nageoffer.shortlink.project.dto.biz.ShortLinkStatsRecordDTO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Map;

import static com.nageoffer.shortlink.project.common.constant.RedisKeyConstant.LOCK_SHORT_LINK_RW_KEY;
import static com.nageoffer.shortlink.project.common.constant.ShortLinkConstant.AMAP_REMOTE_URL;

@Slf4j
@Service
@RequiredArgsConstructor
public class ShortLinkStatsProcessService {

    private static final Location FIXED_LOCATION = new Location("测试省份", "测试城市", "TEST");

    private final ShortLinkStatsWriter writer;
    private final RedissonClient redissonClient;

    @Value("${short-link.stats.locale.mode:amap}")
    private String localeMode;

    @Value("${short-link.stats.locale.amap-key}")
    private String amapKey;

    @Value("${short-link.stats.locale.timeout-ms:1000}")
    private int localeTimeoutMs;

    public boolean save(ShortLinkStatsRecordDTO statsRecord) {
        Location location = resolveLocation(statsRecord);
        RLock lock = redissonClient.getReadWriteLock(
                String.format(LOCK_SHORT_LINK_RW_KEY, statsRecord.getFullShortUrl())).readLock();
        lock.lock();
        try {
            return writer.save(statsRecord, location);
        } finally {
            lock.unlock();
        }
    }

    private Location resolveLocation(ShortLinkStatsRecordDTO statsRecord) {
        if ("fixed".equals(localeMode)) {
            return FIXED_LOCATION;
        }
        try {
            String response = HttpUtil.get(AMAP_REMOTE_URL,
                    Map.of("key", amapKey, "ip", statsRecord.getRemoteAddr()), localeTimeoutMs);
            JSONObject result = JSON.parseObject(response);
            if (result != null && "10000".equals(result.getString("infocode"))) {
                String province = result.getString("province");
                if (province != null && !province.isBlank() && !"[]".equals(province)) {
                    return new Location(province, knownOrUnknown(result.getString("city")),
                            knownOrUnknown(result.getString("adcode")));
                }
            }
        } catch (RuntimeException failure) {
            log.warn("地区查询失败，按未知地区统计，eventId={}, error={}",
                    statsRecord.getEventId(), failure.getClass().getSimpleName());
        }
        return new Location("未知", "未知", "未知");
    }

    private String knownOrUnknown(String value) {
        return value == null || value.isBlank() || "[]".equals(value) ? "未知" : value;
    }

    public record Location(String province, String city, String adcode) {
    }
}
