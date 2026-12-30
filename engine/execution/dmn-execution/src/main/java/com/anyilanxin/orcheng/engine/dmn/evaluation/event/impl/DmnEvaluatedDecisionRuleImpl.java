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

package com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableRuleImpl;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedOutput;
import java.util.Map;

public class DmnEvaluatedDecisionRuleImpl implements DmnEvaluatedDecisionRule {

  protected String id;
  protected int ruleIndex = -1;
  protected String description;
  protected Map<String, DmnEvaluatedOutput> outputEntries;

  public DmnEvaluatedDecisionRuleImpl(final DmnDecisionTableRuleImpl matchingRule) {
    this(matchingRule, -1);
  }

  public DmnEvaluatedDecisionRuleImpl(
      final DmnDecisionTableRuleImpl matchingRule, final int ruleIndex) {
    this.id = matchingRule.getKey();
    this.description = matchingRule.getDescription();
    this.ruleIndex = ruleIndex;
  }

  /** 合成默认输出规则（DMN 1.6 {@code <defaultOutputEntry>}）。 */
  public DmnEvaluatedDecisionRuleImpl(final String id, final String description) {
    this.id = id;
    this.description = description;
    this.ruleIndex = -1;
  }

  @Override
  public String getId() {
    return id;
  }

  public void setId(final String id) {
    this.id = id;
  }

  public int getRuleIndex() {
    return ruleIndex;
  }

  public String getDescription() {
    return description;
  }

  @Override
  public Map<String, DmnEvaluatedOutput> getOutputEntries() {
    return outputEntries;
  }

  public void setOutputEntries(final Map<String, DmnEvaluatedOutput> outputEntries) {
    this.outputEntries = outputEntries;
  }

  @Override
  public String toString() {
    return "DmnEvaluatedDecisionRuleImpl{"
        + "id='"
        + id
        + '\''
        + ", ruleIndex="
        + ruleIndex
        + ", outputEntries="
        + outputEntries
        + '}';
  }
}
