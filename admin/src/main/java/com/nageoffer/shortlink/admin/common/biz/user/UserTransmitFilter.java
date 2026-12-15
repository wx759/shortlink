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

package com.nageoffer.shortlink.admin.common.biz.user;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.util.UrlPathHelper;

import java.io.IOException;

@RequiredArgsConstructor
public class UserTransmitFilter implements Filter {

    private static final String API = "/api/short-link/admin/v1/";
    private final TenantRequestIdentity identity;

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        HttpServletRequest http = (HttpServletRequest) request;
        String path = UrlPathHelper.defaultInstance.getPathWithinApplication(http);
        if (!path.startsWith(API) || isPublic(path.substring(API.length()), http.getMethod())) {
            chain.doFilter(request, response);
            return;
        }
        String endpoint = path.substring(API.length());
        boolean tenantRequired = !(endpoint.startsWith("user/") || endpoint.equals("user")
                || endpoint.startsWith("actual/user/") || endpoint.equals("tenant/mine")
                || (endpoint.equals("tenant") && "POST".equals(http.getMethod())));
        try {
            if (identity.authenticate(http, (HttpServletResponse) response, tenantRequired)) {
                chain.doFilter(request, response);
            }
        } finally {
            TenantContext.clear();
            UserContext.removeUser();
        }
    }

    private boolean isPublic(String endpoint, String method) {
        return ("POST".equals(method) && (endpoint.equals("user") || endpoint.equals("user/login")))
                || ("GET".equals(method) && (endpoint.equals("user/has-username") || endpoint.equals("user/check-login")));
    }
}
