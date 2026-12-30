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

import com.alibaba.qlexpress4.runtime.Parameters;
import com.alibaba.qlexpress4.runtime.QContext;
import com.anyilanxin.orcheng.engine.script.impl.qlexpress.QLFunction;

/**
 * substring(string, position) substring(string, position, length) — FEEL 1-based indexing
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class StringSubFunction implements QLFunction {

  @Override
  public Object call(final QContext qContext, final Parameters parameters) throws Throwable {
    final int size = parameters.size();
    if (size == 0) {
      return null;
    }
    return switch (size) {
      case 2 -> subString(parameters.getValue(0), parameters.getValue(1), null);
      case 3 -> subString(parameters.getValue(0), parameters.getValue(1), parameters.getValue(2));
      default -> parameters.getValue(parameters.size() - 1);
    };
  }

  private String subString(final Object value, final Object position, final Object length) {
    if (value == null) {
      return null;
    }
    final String string = value.toString();
    if (position == null) {
      return string;
    }
    final int posi = Integer.parseInt(position.toString());
    final int start = posi > 0 ? posi - 1 : (posi < 0 ? Math.max(0, string.length() + posi) : 0);
    if (start >= string.length()) {
      return "";
    }
    if (length == null) {
      return string.substring(start);
    }
    final int len = Integer.parseInt(length.toString());
    if (len <= 0) {
      return "";
    }
    return string.substring(start, Math.min(string.length(), start + len));
  }

  @Override
  public String getSignature() {
    return "substring";
  }
}
