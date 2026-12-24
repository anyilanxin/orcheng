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
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableOutputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.engine.dmn.DmnLogger;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionTableEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedOutput;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnDecisionTableEvaluationEventImpl;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandler;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * OUTPUT ORDER 命中策略处理器：按各输出列声明的 {@code <outputValues>} 顺序对命中规则进行稳定排序。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class OutputOrderHitPolicyHandler implements DmnHitPolicyHandler {

  public static final DmnHitPolicyLogger LOG = DmnLogger.HIT_POLICY_LOGGER;

  @Override
  public HitPolicyType getHitPolicy() {
    return HitPolicyType.OUTPUT_ORDER;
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
        sortByOutputValues(getHitPolicy(), decisionTable, matchingRules);
    ((DmnDecisionTableEvaluationEventImpl) decisionTableEvaluationEvent).setMatchingRules(sorted);
    return decisionTableEvaluationEvent;
  }

  static List<DmnEvaluatedDecisionRule> sortByOutputValues(
      final HitPolicyType hitPolicy,
      final DmnDecisionTableImpl decisionTable,
      final List<DmnEvaluatedDecisionRule> matchingRules) {
    final List<OutputPriority> priorities = buildPriorities(decisionTable);
    if (priorities.isEmpty()) {
      throw LOG.outputOrderRequiresOutputValues(hitPolicy);
    }
    final List<DmnEvaluatedDecisionRule> sorted = new ArrayList<>(matchingRules);
    sorted.sort(buildComparator(hitPolicy, priorities));
    return sorted;
  }

  private static List<OutputPriority> buildPriorities(final DmnDecisionTableImpl decisionTable) {
    final List<OutputPriority> priorities = new ArrayList<>();
    for (final DmnDecisionTableOutputImpl output : decisionTable.getOutputs()) {
      final List<String> allowed = output.getOutputValues();
      if (allowed != null && !allowed.isEmpty()) {
        final Map<String, Integer> rank = new HashMap<>(allowed.size() * 2);
        for (int i = 0; i < allowed.size(); i++) {
          rank.putIfAbsent(allowed.get(i), i);
        }
        priorities.add(new OutputPriority(output.getOutputName(), allowed, rank));
      }
    }
    return priorities;
  }

  private static Comparator<DmnEvaluatedDecisionRule> buildComparator(
      final HitPolicyType hitPolicy, final List<OutputPriority> priorities) {
    return (r1, r2) -> {
      for (final OutputPriority priority : priorities) {
        final int rank1 = resolveRank(hitPolicy, priority, r1);
        final int rank2 = resolveRank(hitPolicy, priority, r2);
        final int cmp = Integer.compare(rank1, rank2);
        if (cmp != 0) {
          return cmp;
        }
      }
      return 0;
    };
  }

  private static int resolveRank(
      final HitPolicyType hitPolicy,
      final OutputPriority priority,
      final DmnEvaluatedDecisionRule rule) {
    final Map<String, DmnEvaluatedOutput> entries = rule.getOutputEntries();
    final DmnEvaluatedOutput output = entries != null ? entries.get(priority.outputName()) : null;
    if (output == null || output.getValue() == null || output.getValue().getValue() == null) {
      throw LOG.valueNotInOutputValues(hitPolicy, priority.outputName(), null, priority.allowed());
    }
    final TypedValue typedValue = output.getValue();
    final Object raw = typedValue.getValue();
    final String key = raw.toString();
    final Integer rank = priority.ranks().get(key);
    if (rank == null) {
      throw LOG.valueNotInOutputValues(hitPolicy, priority.outputName(), raw, priority.allowed());
    }
    return rank;
  }

  private record OutputPriority(
      String outputName, List<String> allowed, Map<String, Integer> ranks) {}

  @Override
  public String toString() {
    return "OutputOrderHitPolicyHandler{}";
  }
}
