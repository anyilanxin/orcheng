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
package com.anyilanxin.orcheng.engine.script.impl.qlexpress.function.booleanandlogic;

import com.alibaba.qlexpress4.runtime.Parameters;
import com.alibaba.qlexpress4.runtime.QContext;
import com.anyilanxin.orcheng.engine.script.exception.CustomBusinessException;
import com.anyilanxin.orcheng.engine.script.impl.qlexpress.QLFunction;
import java.util.Map;

/**
 * getOrElse(value, default) or getOrElse(context, key, default).
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class GetOrElseFunction implements QLFunction {
  @Override
  public Object call(final QContext qContext, final Parameters parameters) throws Throwable {
    if (parameters.size() == 2) {
      final Object value = parameters.getValue(0);
      final Object defaultValue = parameters.getValue(1);
      return value == null ? defaultValue : value;
    }
    if (parameters.size() == 3) {
      final Object context = parameters.getValue(0);
      final Object key = parameters.getValue(1);
      final Object defaultValue = parameters.getValue(2);
      if (context instanceof final Map<?, ?> map) {
        final Object value = map.get(key);
        return value == null ? defaultValue : value;
      }
      return defaultValue;
    }
    throw new CustomBusinessException("参数异常，需要两个参数(value, default)或三个参数(context, key, default)");
  }

  @Override
  public String getSignature() {
    return "getOrElse";
  }
}
