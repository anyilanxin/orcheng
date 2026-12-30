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

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * DMN 结果规范化转换器：统一将 {@link DmnDecisionResult} 转换为标量 / Map / List&lt;Object&gt; / List&lt;Map&gt; /
 * 空列表 / null，供 {@code BusinessRuleTask} 与独立 {@code EvaluateDecision} API 共用。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class DmnResultConverter {
  private DmnResultConverter() {}

  public static Object toValue(final DmnDecision decision, final DmnDecisionResult result) {
    if (decision != null && decision.isDecisionTable()) {
      return toDecisionTableValue((DmnDecisionTableImpl) decision.getDecisionLogic(), result);
    }
    if (result == null || result.isEmpty()) {
      return null;
    }
    return toSingleOrMultiValue(false, 1, result);
  }

  /**
   * 将决策表求值结果规范化为标量 / Map / List&lt;Object&gt; / List&lt;Map&gt; / 空列表 / null（Decision 与 BKM 共用）。
   */
  public static Object toDecisionTableValue(
      final DmnDecisionTableImpl table, final DmnDecisionResult result) {
    final boolean listPolicy = isListPolicy(table);
    final int outputColumnCount =
        table != null && table.getOutputs() != null ? table.getOutputs().size() : 0;
    if (result == null || result.isEmpty()) {
      return listPolicy ? List.of() : null;
    }
    return toSingleOrMultiValue(listPolicy, outputColumnCount, result);
  }

  private static Object toSingleOrMultiValue(
      final boolean listPolicy, final int outputColumnCount, final DmnDecisionResult result) {
    if (listPolicy) {
      if (outputColumnCount == 1) {
        final List<Object> values = new ArrayList<>(result.size());
        for (final DmnDecisionResultEntries entries : result) {
          values.add(extractSingleColumnValue(entries));
        }
        return values;
      }
      final List<Map<String, Object>> rows = new ArrayList<>(result.size());
      for (final Map<String, Object> row : result.getResultList()) {
        rows.add(new LinkedHashMap<>(row));
      }
      return rows;
    }

    if (result.size() == 1) {
      final DmnDecisionResultEntries single = result.getFirstResult();
      if (single == null || single.isEmpty()) {
        return null;
      }
      if (single.size() == 1) {
        return single.values().iterator().next();
      }
      return new LinkedHashMap<>(single.getEntryMap());
    }

    // 多行且非显式 listPolicy（防御性展开为 List<Map>）
    final List<Map<String, Object>> rows = new ArrayList<>(result.size());
    for (final Map<String, Object> row : result.getResultList()) {
      rows.add(new LinkedHashMap<>(row));
    }
    return rows;
  }

  public static boolean isListPolicy(final DmnDecision decision) {
    if (decision == null || !decision.isDecisionTable()) {
      return false;
    }
    return isListPolicy((DmnDecisionTableImpl) decision.getDecisionLogic());
  }

  public static boolean isListPolicy(final DmnDecisionTableImpl table) {
    if (table == null) {
      return false;
    }
    final HitPolicyType hitPolicy = table.getHitPolicy();
    return hitPolicy == HitPolicyType.COLLECT
        || hitPolicy == HitPolicyType.RULE_ORDER
        || hitPolicy == HitPolicyType.OUTPUT_ORDER;
  }

  private static Object extractSingleColumnValue(final DmnDecisionResultEntries entries) {
    if (entries == null || entries.isEmpty()) {
      return null;
    }
    return entries.values().iterator().next();
  }
}
