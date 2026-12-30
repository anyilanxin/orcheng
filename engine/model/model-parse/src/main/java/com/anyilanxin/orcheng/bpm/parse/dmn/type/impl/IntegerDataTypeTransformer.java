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
 * 将 {@link Number} 和 {@link String} 类型的值转换为 {@link IntegerValue}。
 *
 * @author Philipp Ossler
 * @since 2026.9.0
 */
public class IntegerDataTypeTransformer implements DmnDataTypeTransformer {

  @Override
  public TypedValue transform(final Object value) throws IllegalArgumentException {
    if (value == null) {
      throw new IllegalArgumentException("Unable to transform null to integer");
    }
    if (value instanceof final Number number) {
      final int intValue = transformNumber(number);
      return Variables.integerValue(intValue);

    } else if (value instanceof final String text) {
      final int intValue = transformString(text);
      return Variables.integerValue(intValue);

    } else {
      throw new IllegalArgumentException(
          "Unable to transform value of type '" + value.getClass().getName() + "' to integer");
    }
  }

  protected int transformNumber(final Number value) {
    if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
      return value.intValue();
    }
    if (value instanceof final Long longValue) {
      try {
        return Math.toIntExact(longValue);
      } catch (final ArithmeticException e) {
        throw new IllegalArgumentException(
            "Unable to transform number '" + value + "' to integer: out of range", e);
      }
    }
    if (value instanceof final BigInteger bigInteger) {
      try {
        return bigInteger.intValueExact();
      } catch (final ArithmeticException e) {
        throw new IllegalArgumentException(
            "Unable to transform number '" + value + "' to integer: out of range", e);
      }
    }
    if (value instanceof final BigDecimal bigDecimal) {
      try {
        final BigDecimal normalized = bigDecimal.stripTrailingZeros();
        if (normalized.scale() > 0) {
          throw notIntegral(value);
        }
        return normalized.intValueExact();
      } catch (final ArithmeticException e) {
        throw new IllegalArgumentException(
            "Unable to transform number '" + value + "' to integer: out of range", e);
      }
    }
    if (value instanceof Double || value instanceof Float) {
      final double d = value.doubleValue();
      if (Double.isFinite(d)
          && Math.rint(d) == d
          && d >= Integer.MIN_VALUE
          && d <= Integer.MAX_VALUE) {
        return (int) d;
      }
      throw notIntegral(value);
    }
    try {
      final BigDecimal normalized = new BigDecimal(value.toString()).stripTrailingZeros();
      if (normalized.scale() > 0) {
        throw notIntegral(value);
      }
      return normalized.intValueExact();
    } catch (final NumberFormatException | ArithmeticException e) {
      throw new IllegalArgumentException(
          "Unable to transform number '" + value + "' to integer: not an exact integer value", e);
    }
  }

  protected boolean isInteger(final Number value) {
    try {
      transformNumber(value);
      return true;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  private static IllegalArgumentException notIntegral(final Number value) {
    return new IllegalArgumentException(
        "Unable to transform number '" + value + "' to integer: not an integral number");
  }

  protected int transformString(final String value) {
    return Integer.parseInt(value);
  }
}
