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

import com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler.DmnHitPolicyLogger;
import org.slf4j.helpers.MessageFormatter;

/** DMN 模块统一日志与异常消息入口（基于标准 SLF4J）。 */
public final class DmnLogger {

  public static final DmnEngineLogger ENGINE_LOGGER = new DmnEngineLogger();
  public static final DmnHitPolicyLogger HIT_POLICY_LOGGER = new DmnHitPolicyLogger();

  private DmnLogger() {}

  public static String formatMessage(
      final String code, final String template, final Object... args) {
    final String formatted = MessageFormatter.arrayFormat(template, args).getMessage();
    return code + " " + formatted;
  }
}
