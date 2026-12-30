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

package com.anyilanxin.orcheng.engine.script.impl.qlexpress.function;

/** Helper：将 QL 参数转为 {@link Number}（支持 Number 与数值字符串，无法转换时返回 null）。 */
final class NumberConversionHelper {
  private NumberConversionHelper() {}

  static Number toNumber(final Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof final Number number) {
      return number;
    }
    if (value instanceof final String text) {
      final String trimmed = text.trim();
      if (trimmed.isEmpty()) {
        return null;
      }
      try {
        return Double.parseDouble(trimmed);
      } catch (final NumberFormatException ignored) {
        return null;
      }
    }
    return null;
  }
}
