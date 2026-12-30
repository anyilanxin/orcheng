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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.dmn;

import java.util.List;

/**
 * DMN 决策求值完整输出（含原始结果、规范化值及有界求值跟踪）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public record DmnEvaluationOutcome(
    String decisionKey,
    String decisionName,
    String hitPolicy,
    DmnDecisionResult result,
    Object convertedResult,
    List<EvaluatedDecisionTrace> evaluatedDecisions,
    boolean traceTruncated) {
  public DmnEvaluationOutcome {
    evaluatedDecisions = evaluatedDecisions == null ? List.of() : List.copyOf(evaluatedDecisions);
  }
}
