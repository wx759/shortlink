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

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.nageoffer.shortlink.project.common.biz.user.TenantAccessService;
import com.nageoffer.shortlink.project.common.biz.user.TenantContext;
import com.nageoffer.shortlink.project.common.convention.exception.ClientException;
import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.nageoffer.shortlink.project.cache.ShortLinkRedirectCache;
import com.nageoffer.shortlink.project.dao.entity.ShortLinkDO;
import com.nageoffer.shortlink.project.dao.mapper.ShortLinkMapper;
import com.nageoffer.shortlink.project.dto.req.RecycleBinRecoverReqDTO;
import com.nageoffer.shortlink.project.dto.req.RecycleBinRemoveReqDTO;
import com.nageoffer.shortlink.project.dto.req.RecycleBinSaveReqDTO;
import com.nageoffer.shortlink.project.dto.req.ShortLinkRecycleBinPageReqDTO;
import com.nageoffer.shortlink.project.dto.resp.ShortLinkPageRespDTO;
import com.nageoffer.shortlink.project.service.RecycleBinService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * 回收站管理接口实现层
 * 公众号：马丁玩编程，回复：加群，添加马哥微信（备注：link）获取项目资料
 */
@Service
@RequiredArgsConstructor
public class RecycleBinServiceImpl extends ServiceImpl<ShortLinkMapper, ShortLinkDO> implements RecycleBinService {

    private final ShortLinkRedirectCache redirectCache;
    private final TenantAccessService tenantAccess;

    @Override
    public void saveRecycleBin(RecycleBinSaveReqDTO requestParam) {
        tenantAccess.requireGroup(requestParam.getGid());
        LambdaUpdateWrapper<ShortLinkDO> updateWrapper = Wrappers.lambdaUpdate(ShortLinkDO.class)
                .eq(ShortLinkDO::getTenantId, TenantContext.requireTenantId())
                .eq(ShortLinkDO::getFullShortUrl, requestParam.getFullShortUrl())
                .eq(ShortLinkDO::getGid, requestParam.getGid())
                .eq(ShortLinkDO::getEnableStatus, 0)
                .eq(ShortLinkDO::getDelFlag, 0);
        ShortLinkDO shortLinkDO = ShortLinkDO.builder()
                .enableStatus(1)
                .build();
        String fullShortUrl = requestParam.getFullShortUrl();
        redirectCache.withWriteLock(fullShortUrl, "disable", () -> {
            if (baseMapper.update(shortLinkDO, updateWrapper) == 0) {
                throw new ClientException("短链接记录不存在");
            }
            redirectCache.invalidateAfterCommit(fullShortUrl, "disable");
            return null;
        });
    }

    @Override
    public IPage<ShortLinkPageRespDTO> pageShortLink(ShortLinkRecycleBinPageReqDTO requestParam) {
        if (requestParam.getGidList() == null || requestParam.getGidList().isEmpty()) {
            return new Page<>(requestParam.getCurrent(), requestParam.getSize());
        }
        tenantAccess.requireGroups(requestParam.getGidList());
        requestParam.setTenantId(TenantContext.requireTenantId());
        IPage<ShortLinkDO> resultPage = baseMapper.pageRecycleBinLink(requestParam);
        return resultPage.convert(each -> {
            ShortLinkPageRespDTO result = BeanUtil.toBean(each, ShortLinkPageRespDTO.class);
            result.setDomain("http://" + result.getDomain());
            return result;
        });
    }

    @Override
    public void recoverRecycleBin(RecycleBinRecoverReqDTO requestParam) {
        tenantAccess.requireGroup(requestParam.getGid());
        LambdaUpdateWrapper<ShortLinkDO> updateWrapper = Wrappers.lambdaUpdate(ShortLinkDO.class)
                .eq(ShortLinkDO::getTenantId, TenantContext.requireTenantId())
                .eq(ShortLinkDO::getFullShortUrl, requestParam.getFullShortUrl())
                .eq(ShortLinkDO::getGid, requestParam.getGid())
                .eq(ShortLinkDO::getEnableStatus, 1)
                .eq(ShortLinkDO::getDelFlag, 0);
        ShortLinkDO shortLinkDO = ShortLinkDO.builder()
                .enableStatus(0)
                .build();
        String fullShortUrl = requestParam.getFullShortUrl();
        redirectCache.withWriteLock(fullShortUrl, "recover", () -> {
            if (baseMapper.update(shortLinkDO, updateWrapper) == 0) {
                throw new ClientException("短链接记录不存在");
            }
            redirectCache.invalidateAfterCommit(fullShortUrl, "recover");
            return null;
        });
    }

    @Override
    public void removeRecycleBin(RecycleBinRemoveReqDTO requestParam) {
        tenantAccess.requireGroup(requestParam.getGid());
        LambdaUpdateWrapper<ShortLinkDO> updateWrapper = Wrappers.lambdaUpdate(ShortLinkDO.class)
                .eq(ShortLinkDO::getTenantId, TenantContext.requireTenantId())
                .eq(ShortLinkDO::getFullShortUrl, requestParam.getFullShortUrl())
                .eq(ShortLinkDO::getGid, requestParam.getGid())
                .eq(ShortLinkDO::getEnableStatus, 1)
                .eq(ShortLinkDO::getDelTime, 0L)
                .eq(ShortLinkDO::getDelFlag, 0);
        ShortLinkDO delShortLinkDO = ShortLinkDO.builder()
                .delTime(System.currentTimeMillis())
                .build();
        delShortLinkDO.setDelFlag(1);
        String fullShortUrl = requestParam.getFullShortUrl();
        redirectCache.withWriteLock(fullShortUrl, "delete", () -> {
            if (baseMapper.update(delShortLinkDO, updateWrapper) == 0) {
                throw new ClientException("短链接记录不存在");
            }
            redirectCache.invalidateAfterCommit(fullShortUrl, "delete");
            return null;
        });
    }
}
