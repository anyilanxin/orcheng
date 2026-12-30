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
package com.anyilanxin.orcheng.gateway.rest.controller;

import com.anyilanxin.orcheng.gateway.rest.controller.dto.DecisionEvaluateDto;
import com.anyilanxin.orcheng.gateway.rest.core.Result;
import com.anyilanxin.orcheng.gateway.rest.service.DecisionService;
import com.anyilanxin.orcheng.gateway.rest.service.vo.DecisionEvaluateVo;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * 独立决策评估接口。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@RestController
@RequestMapping(
    value = "/{version}/decisions",
    version = "v1",
    produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "决策", description = "独立 DMN 决策评估")
public class DecisionController {
  private final DecisionService decisionService;

  public DecisionController(final DecisionService decisionService) {
    this.decisionService = decisionService;
  }

  @PostMapping("/evaluate")
  @Operation(summary = "评估 DMN 决策并返回输出与 trace")
  public Mono<Result<DecisionEvaluateVo>> evaluate(@RequestBody final DecisionEvaluateDto dto) {
    return decisionService.evaluate(dto).map(Result::ok);
  }
}
