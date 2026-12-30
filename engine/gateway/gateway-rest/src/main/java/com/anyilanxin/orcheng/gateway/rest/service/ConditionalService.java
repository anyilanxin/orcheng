/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.gateway.rest.service;

import com.anyilanxin.orcheng.gateway.rest.controller.dto.ConditionalEvaluateDto;
import com.anyilanxin.orcheng.gateway.rest.service.vo.ConditionalEvaluateVo;
import reactor.core.publisher.Mono;

/** 条件开始事件外部评估业务。 */
public interface ConditionalService {

  /** 触发条件开始事件无状态外部评估，返回异步受理回执。 */
  Mono<ConditionalEvaluateVo> evaluate(ConditionalEvaluateDto dto);
}
