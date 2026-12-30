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
package com.anyilanxin.orcheng.bpm.parse.dmn.type.impl;

import com.anyilanxin.orcheng.bpm.parse.dmn.type.DmnDataTypeTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.Variables;
import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * 将 DMN 1.3 标准 {@code number} 类型的值转换为保留精度的数值 {@link TypedValue}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class NumberDataTypeTransformer implements DmnDataTypeTransformer {

  private static final BigInteger INT_MIN = BigInteger.valueOf(Integer.MIN_VALUE);
  private static final BigInteger INT_MAX = BigInteger.valueOf(Integer.MAX_VALUE);
  private static final BigInteger LONG_MIN = BigInteger.valueOf(Long.MIN_VALUE);
  private static final BigInteger LONG_MAX = BigInteger.valueOf(Long.MAX_VALUE);

  @Override
  public TypedValue transform(final Object value) throws IllegalArgumentException {
    if (value == null) {
      throw new IllegalArgumentException("Unable to transform null to number");
    }
    if (value instanceof final Number number) {
      return transformNumber(number);
    }
    if (value instanceof final String text) {
      final String trimmed = text.trim();
      if (trimmed.isEmpty()) {
        throw new IllegalArgumentException("Unable to transform empty string to number");
      }
      try {
        return transformBigDecimal(new BigDecimal(trimmed));
      } catch (final NumberFormatException e) {
        throw new IllegalArgumentException(
            "Unable to transform string '" + text + "' to number", e);
      }
    }
    throw new IllegalArgumentException(
        "Unable to transform value of type '" + value.getClass().getName() + "' to number");
  }

  private TypedValue transformNumber(final Number value) {
    if (value instanceof final Integer i) {
      return Variables.integerValue(i);
    }
    if (value instanceof final Short s) {
      return Variables.integerValue(s.intValue());
    }
    if (value instanceof final Byte b) {
      return Variables.integerValue(b.intValue());
    }
    if (value instanceof final Long l) {
      return Variables.longValue(l);
    }
    if (value instanceof final Double d) {
      return Variables.doubleValue(d);
    }
    if (value instanceof final Float f) {
      return Variables.doubleValue(f.doubleValue());
    }
    if (value instanceof final BigInteger bi) {
      return transformBigInteger(bi);
    }
    if (value instanceof final BigDecimal bd) {
      return transformBigDecimal(bd);
    }
    return Variables.doubleValue(value.doubleValue());
  }

  private TypedValue transformBigInteger(final BigInteger value) {
    if (value.compareTo(INT_MIN) >= 0 && value.compareTo(INT_MAX) <= 0) {
      return Variables.integerValue(value.intValueExact());
    }
    if (value.compareTo(LONG_MIN) >= 0 && value.compareTo(LONG_MAX) <= 0) {
      return Variables.longValue(value.longValueExact());
    }
    return Variables.untypedValue(value);
  }

  private TypedValue transformBigDecimal(final BigDecimal value) {
    final BigDecimal normalized = value.stripTrailingZeros();
    if (normalized.scale() <= 0) {
      return transformBigInteger(normalized.toBigIntegerExact());
    }
    return Variables.untypedValue(normalized);
  }
}
