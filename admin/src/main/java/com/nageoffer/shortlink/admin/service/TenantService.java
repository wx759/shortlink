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

package com.nageoffer.shortlink.admin.service;

import com.baomidou.mybatisplus.core.toolkit.IdWorker;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.nageoffer.shortlink.admin.common.biz.user.TenantContext;
import com.nageoffer.shortlink.admin.common.biz.user.UserContext;
import com.nageoffer.shortlink.admin.common.convention.exception.ClientException;
import com.nageoffer.shortlink.admin.dao.entity.UserDO;
import com.nageoffer.shortlink.admin.dao.mapper.UserMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class TenantService {

    private final JdbcTemplate jdbc;
    private final UserMapper users;
    private final GroupService groups;

    public List<Tenant> mine() {
        return jdbc.query("""
                SELECT t.id, t.name, m.role FROM t_tenant t JOIN t_tenant_member m ON t.id = m.tenant_id
                WHERE m.user_id = ? AND m.status = 0 AND t.status = 0 AND t.del_flag = 0 ORDER BY t.id
                """, (rs, n) -> new Tenant(rs.getString("id"), rs.getString("name"), rs.getString("role")), actor());
    }

    @Transactional(rollbackFor = Exception.class)
    public Tenant create(String name) {
        String normalized = validName(name);
        long id = IdWorker.getId();
        jdbc.update("INSERT INTO t_tenant (id, tenant_code, name, created_by_user_id) VALUES (?, ?, ?, ?)",
                id, UUID.randomUUID().toString().replace("-", ""), normalized, actor());
        jdbc.update("INSERT INTO t_tenant_member (tenant_id, user_id, role, created_by_user_id) VALUES (?, ?, 'ADMIN', ?)",
                id, actor(), actor());
        groups.saveGroup(id, "默认分组");
        return new Tenant(Long.toString(id), normalized, "ADMIN");
    }

    public List<Member> members() {
        List<Member> entries = jdbc.query("""
                SELECT user_id, role FROM t_tenant_member WHERE tenant_id = ? AND status = 0 ORDER BY id
                """, (rs, n) -> new Member(rs.getString("user_id"), null, rs.getString("role")),
                TenantContext.requireTenantId());
        if (entries.isEmpty()) {
            return entries;
        }
        List<Long> ids = entries.stream().map(member -> Long.valueOf(member.userId())).toList();
        Map<Long, String> names = users.selectList(Wrappers.lambdaQuery(UserDO.class)
                        .select(UserDO::getId, UserDO::getUsername).in(UserDO::getId, ids)).stream()
                .collect(Collectors.toMap(UserDO::getId, UserDO::getUsername));
        return entries.stream().map(member -> new Member(member.userId(), names.get(Long.valueOf(member.userId())),
                member.role())).toList();
    }

    @Transactional(rollbackFor = Exception.class)
    public void add(String username) {
        long tenant = lockAsAdmin();
        if (username == null || username.isBlank()) {
            throw new ClientException("请输入已注册用户名");
        }
        UserDO target = users.selectOne(Wrappers.lambdaQuery(UserDO.class)
                .select(UserDO::getId).eq(UserDO::getUsername, username.trim()).eq(UserDO::getDelFlag, 0));
        if (target == null) {
            throw new ClientException("用户不存在");
        }
        List<Membership> existing = membership(tenant, target.getId());
        if (existing.isEmpty()) {
            jdbc.update("INSERT INTO t_tenant_member (tenant_id, user_id, role, created_by_user_id) VALUES (?, ?, 'MEMBER', ?)",
                    tenant, target.getId(), actor());
        } else if (existing.get(0).status() != 0) {
            jdbc.update("""
                    UPDATE t_tenant_member SET role = 'MEMBER', status = 0, created_by_user_id = ?
                    WHERE tenant_id = ? AND user_id = ?
                    """, actor(), tenant, target.getId());
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public void changeRole(long target, String role) {
        if (!"ADMIN".equals(role) && !"MEMBER".equals(role)) {
            throw new ClientException("无效角色");
        }
        change(target, role);
    }

    @Transactional(rollbackFor = Exception.class)
    public void remove(long target) {
        change(target, null);
    }

    @Transactional(rollbackFor = Exception.class)
    public void rename(String name) {
        long tenant = lockAsAdmin();
        jdbc.update("UPDATE t_tenant SET name = ? WHERE id = ?", validName(name), tenant);
    }

    private void change(long target, String role) {
        long tenant = lockAsAdmin();
        List<Membership> existing = membership(tenant, target);
        if (existing.isEmpty() || existing.get(0).status() != 0) {
            throw new ClientException("成员不存在");
        }
        if ("ADMIN".equals(existing.get(0).role()) && !"ADMIN".equals(role)) {
            Long count = jdbc.queryForObject("""
                    SELECT COUNT(*) FROM t_tenant_member WHERE tenant_id = ? AND role = 'ADMIN' AND status = 0
                    """, Long.class, tenant);
            if (count == null || count <= 1) {
                throw new ClientException("必须保留至少一位管理员");
            }
        }
        if (role == null) {
            jdbc.update("UPDATE t_tenant_member SET status = 1 WHERE tenant_id = ? AND user_id = ?", tenant, target);
        } else {
            jdbc.update("UPDATE t_tenant_member SET role = ? WHERE tenant_id = ? AND user_id = ?", role, tenant, target);
        }
    }

    private long lockAsAdmin() {
        long tenant = TenantContext.requireTenantId();
        List<Long> active = jdbc.queryForList("""
                SELECT id FROM t_tenant WHERE id = ? AND status = 0 AND del_flag = 0 FOR UPDATE
                """, Long.class, tenant);
        List<Membership> current = membership(tenant, actor());
        if (active.isEmpty() || current.isEmpty() || current.get(0).status() != 0
                || !"ADMIN".equals(current.get(0).role())) {
            throw new ClientException("需要租户管理员权限");
        }
        return tenant;
    }

    private List<Membership> membership(long tenant, long user) {
        return jdbc.query("SELECT role, status FROM t_tenant_member WHERE tenant_id = ? AND user_id = ?",
                (rs, n) -> new Membership(rs.getString("role"), rs.getInt("status")), tenant, user);
    }

    private static long actor() {
        return Long.parseLong(UserContext.getUserId());
    }

    private static String validName(String name) {
        if (name == null || name.isBlank() || name.trim().length() > 64) {
            throw new ClientException("租户名称必须为 1 到 64 个字符");
        }
        return name.trim();
    }

    public record Tenant(String tenantId, String name, String role) {
    }

    public record Member(String userId, String username, String role) {
    }

    private record Membership(String role, int status) {
    }
}
