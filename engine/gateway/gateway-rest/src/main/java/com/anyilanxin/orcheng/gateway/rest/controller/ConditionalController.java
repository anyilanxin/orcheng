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

import com.anyilanxin.orcheng.gateway.rest.controller.dto.ConditionalEvaluateDto;
import com.anyilanxin.orcheng.gateway.rest.core.Result;
import com.anyilanxin.orcheng.gateway.rest.service.ConditionalService;
import com.anyilanxin.orcheng.gateway.rest.service.vo.ConditionalEvaluateVo;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/** 条件开始事件外部评估接口。 */
@RestController
@RequestMapping(
    value = "/{version}/conditionals",
    version = "v1",
    produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "条件事件", description = "条件开始事件外部评估")
public class ConditionalController {
  private final ConditionalService conditionalService;

  public ConditionalController(final ConditionalService conditionalService) {
    this.conditionalService = conditionalService;
  }

  @PostMapping("/evaluations")
  @Operation(summary = "无状态评估条件开始事件（异步受理）")
  public Mono<Result<ConditionalEvaluateVo>> evaluate(
      @Valid @RequestBody final ConditionalEvaluateDto dto) {
    return conditionalService.evaluate(dto).map(Result::ok);
  }
}
