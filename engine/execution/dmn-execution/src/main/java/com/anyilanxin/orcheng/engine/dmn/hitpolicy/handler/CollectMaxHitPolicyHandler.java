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

package com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler;

import com.anyilanxin.orcheng.bpm.model.dmn.BuiltinAggregator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.Variables;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.AbstractNumericCollectHitPolicyHandler;
import java.math.BigDecimal;
import java.util.List;

public class CollectMaxHitPolicyHandler extends AbstractNumericCollectHitPolicyHandler {
  @Override
  public HitPolicyType getHitPolicy() {
    return HitPolicyType.COLLECT_MAX;
  }

  @Override
  protected BuiltinAggregator getAggregator() {
    return BuiltinAggregator.MAX;
  }

  @Override
  protected Integer aggregateIntegerValues(final List<Integer> intValues) {
    Integer max = null;
    for (final Integer value : intValues) {
      if (value != null && (max == null || value > max)) {
        max = value;
      }
    }
    return max;
  }

  @Override
  protected Long aggregateLongValues(final List<Long> longValues) {
    Long max = null;
    for (final Long value : longValues) {
      if (value != null && (max == null || value > max)) {
        max = value;
      }
    }
    return max;
  }

  @Override
  protected TypedValue aggregateBigDecimalTypedValues(final List<BigDecimal> decimalValues) {
    BigDecimal max = null;
    for (final BigDecimal value : decimalValues) {
      if (value != null && (max == null || value.compareTo(max) > 0)) {
        max = value;
      }
    }
    return max == null ? null : Variables.untypedValue(max);
  }

  @Override
  protected Double aggregateDoubleValues(final List<Double> doubleValues) {
    Double max = null;
    for (final Double value : doubleValues) {
      if (value == null) {
        continue;
      }
      if (Double.isNaN(value)) {
        throw LOG.invalidNumericAggregationValue(getAggregator(), value);
      }
      if (max == null || value > max) {
        max = value;
      }
    }
    return max;
  }

  @Override
  public String toString() {
    return "CollectMaxHitPolicyHandler{}";
  }
}
