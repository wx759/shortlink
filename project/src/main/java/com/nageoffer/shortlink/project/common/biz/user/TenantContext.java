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

import com.nageoffer.shortlink.project.common.convention.exception.ClientException;

public final class TenantContext {

    private static final ThreadLocal<Membership> CURRENT = new ThreadLocal<>();

    private TenantContext() {
    }

    public static void set(long tenantId, String role) {
        CURRENT.set(new Membership(tenantId, role));
    }

    public static long requireTenantId() {
        Membership member = CURRENT.get();
        if (member == null) {
            throw new ClientException("请先选择有效租户");
        }
        return member.tenantId();
    }

    public static void clear() {
        CURRENT.remove();
    }

    private record Membership(long tenantId, String role) {
    }
}
