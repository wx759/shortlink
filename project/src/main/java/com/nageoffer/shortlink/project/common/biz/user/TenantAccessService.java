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

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.nageoffer.shortlink.project.common.convention.exception.ClientException;
import com.nageoffer.shortlink.project.dao.entity.GroupDO;
import com.nageoffer.shortlink.project.dao.entity.ShortLinkDO;
import com.nageoffer.shortlink.project.dao.mapper.LinkGroupMapper;
import com.nageoffer.shortlink.project.dao.mapper.ShortLinkMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
public class TenantAccessService {

    private final LinkGroupMapper groups;
    private final ShortLinkMapper links;

    public void requireGroup(String gid) {
        if (gid == null || gid.isBlank()) {
            throw new ClientException("分组不存在");
        }
        requireGroups(List.of(gid));
    }

    public void requireGroups(List<String> gids) {
        if (!gids.isEmpty() && groups.selectCount(Wrappers.lambdaQuery(GroupDO.class)
                .eq(GroupDO::getTenantId, TenantContext.requireTenantId())
                .in(GroupDO::getGid, gids).eq(GroupDO::getDelFlag, 0)) != gids.stream().distinct().count()) {
            throw new ClientException("分组不存在");
        }
    }

    public String requireLink(String gid, String url, Integer enableStatus) {
        requireGroup(gid);
        ShortLinkDO link = links.selectOne(Wrappers.lambdaQuery(ShortLinkDO.class)
                .select(ShortLinkDO::getFullShortUrl).eq(ShortLinkDO::getTenantId, TenantContext.requireTenantId())
                .eq(ShortLinkDO::getGid, gid).eq(ShortLinkDO::getFullShortUrl, url)
                .eq(ShortLinkDO::getDelFlag, 0).eq(ShortLinkDO::getDelTime, 0L)
                .eq(ShortLinkDO::getEnableStatus, enableStatus == null ? 0 : enableStatus));
        if (link == null) {
            throw new ClientException("短链接记录不存在");
        }
        return link.getFullShortUrl();
    }
}
