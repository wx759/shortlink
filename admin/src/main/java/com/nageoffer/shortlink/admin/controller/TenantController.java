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

package com.nageoffer.shortlink.admin.controller;

import com.nageoffer.shortlink.admin.common.convention.result.Result;
import com.nageoffer.shortlink.admin.common.convention.result.Results;
import com.nageoffer.shortlink.admin.service.TenantService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/short-link/admin/v1/tenant")
public class TenantController {

    private final TenantService tenants;

    @GetMapping("/mine")
    public Result<List<TenantService.Tenant>> mine() {
        return Results.success(tenants.mine());
    }

    @PostMapping
    public Result<TenantService.Tenant> create(@RequestBody NameRequest body) {
        return Results.success(tenants.create(body.name()));
    }

    @PutMapping
    public Result<Void> rename(@RequestBody NameRequest body) {
        tenants.rename(body.name());
        return Results.success();
    }

    @GetMapping("/member")
    public Result<List<TenantService.Member>> members() {
        return Results.success(tenants.members());
    }

    @PostMapping("/member")
    public Result<Void> add(@RequestBody MemberRequest body) {
        tenants.add(body.username());
        return Results.success();
    }

    @PutMapping("/member/{userId}/role")
    public Result<Void> role(@PathVariable("userId") long userId, @RequestBody RoleRequest body) {
        tenants.changeRole(userId, body.role());
        return Results.success();
    }

    @DeleteMapping("/member/{userId}")
    public Result<Void> remove(@PathVariable("userId") long userId) {
        tenants.remove(userId);
        return Results.success();
    }

    public record NameRequest(String name) {
    }

    public record MemberRequest(String username) {
    }

    public record RoleRequest(String role) {
    }
}
