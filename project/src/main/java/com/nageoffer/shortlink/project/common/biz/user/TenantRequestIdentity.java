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

package com.nageoffer.shortlink.project.common.biz.user;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Map;

@Component("projectTenantRequestIdentity")
@RequiredArgsConstructor
public class TenantRequestIdentity {

    private final StringRedisTemplate redis;
    private final JdbcTemplate jdbc;

    public boolean authenticate(HttpServletRequest request, HttpServletResponse response, boolean tenantRequired)
            throws IOException {
        String username = request.getHeader("username");
        String token = request.getHeader("token");
        if (username == null || username.isBlank() || token == null || token.isBlank()) {
            return reject(response, 401, "请先登录");
        }
        Object session = redis.opsForHash().get("short-link:login:" + username, token);
        if (session == null) {
            return reject(response, 401, "登录已失效");
        }
        JSONObject user = JSON.parseObject(session.toString());
        Long userId = user.getLong("id");
        if (userId == null || !username.equals(user.getString("username"))) {
            return reject(response, 401, "登录已失效");
        }
        if (tenantRequired) {
            String requested = request.getHeader("X-Tenant-Id");
            if (requested == null || !requested.matches("[1-9][0-9]{0,18}")) {
                return reject(response, 403, "请先选择有效租户");
            }
            long tenantId;
            try {
                tenantId = Long.parseLong(requested);
            } catch (NumberFormatException invalid) {
                return reject(response, 403, "无效租户");
            }
            List<String> roles = jdbc.queryForList("""
                    SELECT m.role FROM t_tenant_member m JOIN t_tenant t ON t.id = m.tenant_id
                    WHERE m.user_id = ? AND m.tenant_id = ? AND m.status = 0 AND t.status = 0 AND t.del_flag = 0
                    """, String.class, userId, tenantId);
            if (roles.isEmpty()) {
                return reject(response, 403, "无租户访问权限");
            }
            TenantContext.set(tenantId, roles.get(0));
        }
        UserContext.setUser(new UserInfoDTO(userId.toString(), username, user.getString("realName")));
        return true;
    }

    private static boolean reject(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json;charset=UTF-8");
        response.getWriter().write(JSON.toJSONString(Map.of("code", Integer.toString(status), "message", message)));
        return false;
    }
}
