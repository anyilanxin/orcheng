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
 * 将 {@link Number} 和 {@link String} 类型的值转换为 {@link LongValue}。
 *
 * @author Philipp Ossler
 * @since 2026.9.0
 */
public class LongDataTypeTransformer implements DmnDataTypeTransformer {

  private static final double MIN_LONG_DOUBLE = -9223372036854775808.0;
  private static final double EXCLUSIVE_MAX_LONG_DOUBLE = 9223372036854775808.0;

  @Override
  public TypedValue transform(final Object value) throws IllegalArgumentException {
    if (value == null) {
      throw new IllegalArgumentException("Unable to transform null to long");
    }
    if (value instanceof final Number number) {
      final long longValue = transformNumber(number);
      return Variables.longValue(longValue);

    } else if (value instanceof final String text) {
      final long longValue = transformString(text);
      return Variables.longValue(longValue);

    } else {
      throw new IllegalArgumentException(
          "Unable to transform value of type '" + value.getClass().getName() + "' to long");
    }
  }

  protected long transformNumber(final Number value) {
    if (value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte) {
      return value.longValue();
    }
    if (value instanceof final BigInteger bigInteger) {
      try {
        return bigInteger.longValueExact();
      } catch (final ArithmeticException e) {
        throw new IllegalArgumentException(
            "Unable to transform number '" + value + "' to long: out of range", e);
      }
    }
    if (value instanceof final BigDecimal bigDecimal) {
      try {
        final BigDecimal normalized = bigDecimal.stripTrailingZeros();
        if (normalized.scale() > 0) {
          throw notIntegral(value);
        }
        return normalized.longValueExact();
      } catch (final ArithmeticException e) {
        throw new IllegalArgumentException(
            "Unable to transform number '" + value + "' to long: out of range", e);
      }
    }
    if (value instanceof Double || value instanceof Float) {
      final double d = value.doubleValue();
      if (Double.isFinite(d)
          && Math.rint(d) == d
          && d >= MIN_LONG_DOUBLE
          && d < EXCLUSIVE_MAX_LONG_DOUBLE) {
        return (long) d;
      }
      throw notIntegral(value);
    }
    try {
      final BigDecimal normalized = new BigDecimal(value.toString()).stripTrailingZeros();
      if (normalized.scale() > 0) {
        throw notIntegral(value);
      }
      return normalized.longValueExact();
    } catch (final NumberFormatException | ArithmeticException e) {
      throw new IllegalArgumentException(
          "Unable to transform number '" + value + "' to long: not an exact long value", e);
    }
  }

  protected boolean isLong(final Number value) {
    try {
      transformNumber(value);
      return true;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  private static IllegalArgumentException notIntegral(final Number value) {
    return new IllegalArgumentException(
        "Unable to transform number '" + value + "' to long: not an integral number");
  }

  protected long transformString(final String value) {
    return Long.parseLong(value);
  }
}
