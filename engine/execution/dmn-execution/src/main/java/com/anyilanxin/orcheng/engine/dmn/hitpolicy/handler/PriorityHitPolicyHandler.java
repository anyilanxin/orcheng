/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionTableEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnDecisionTableEvaluationEventImpl;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandler;
import java.util.Collections;
import java.util.List;

/**
 * PRIORITY 命中策略处理器：按各输出列声明的 {@code <outputValues>} 顺序选取优先级最高的首条命中规则。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PriorityHitPolicyHandler implements DmnHitPolicyHandler {

  @Override
  public HitPolicyType getHitPolicy() {
    return HitPolicyType.PRIORITY;
  }

  @Override
  public DmnDecisionTableEvaluationEvent apply(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    final List<DmnEvaluatedDecisionRule> matchingRules =
        decisionTableEvaluationEvent.getMatchingRules();
    if (matchingRules.isEmpty()) {
      return decisionTableEvaluationEvent;
    }
    final DmnDecisionTableImpl decisionTable =
        (DmnDecisionTableImpl) decisionTableEvaluationEvent.getDecision().getDecisionLogic();
    final List<DmnEvaluatedDecisionRule> sorted =
        OutputOrderHitPolicyHandler.sortByOutputValues(
            getHitPolicy(), decisionTable, matchingRules);
    ((DmnDecisionTableEvaluationEventImpl) decisionTableEvaluationEvent)
        .setMatchingRules(Collections.singletonList(sorted.getFirst()));
    return decisionTableEvaluationEvent;
  }

  @Override
  public String toString() {
    return "PriorityHitPolicyHandler{}";
  }
}
