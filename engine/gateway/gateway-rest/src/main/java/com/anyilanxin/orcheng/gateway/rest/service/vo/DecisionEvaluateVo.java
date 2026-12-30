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
package com.anyilanxin.orcheng.gateway.rest.service.vo;

import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateResponseRecord;

/**
 * 独立决策评估响应视图。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public record DecisionEvaluateVo(
    long decisionEvaluationId,
    long decisionDefinitionId,
    String decisionDefinitionKey,
    String decisionDefinitionName,
    int decisionDefinitionVersion,
    long decisionRequirementDefinitionId,
    String decisionRequirementDefinitionKey,
    String decisionOutputJson,
    String evaluatedDecisionsJson,
    boolean traceTruncated,
    String failedDecisionKey,
    String failureMessage) {

  public static DecisionEvaluateVo of(final DecisionEvaluateResponseRecord record) {
    return new DecisionEvaluateVo(
        record.getDecisionEvaluationId(),
        record.getDecisionDefinitionId(),
        record.getDecisionDefinitionKey(),
        record.getDecisionDefinitionName(),
        record.getDecisionDefinitionVersion(),
        record.getDecisionRequirementDefinitionId(),
        record.getDecisionRequirementDefinitionKey(),
        record.getDecisionOutputJson(),
        record.getEvaluatedDecisionsJson(),
        record.isTraceTruncated(),
        record.getFailedDecisionKey(),
        record.getFailureMessage());
  }
}
