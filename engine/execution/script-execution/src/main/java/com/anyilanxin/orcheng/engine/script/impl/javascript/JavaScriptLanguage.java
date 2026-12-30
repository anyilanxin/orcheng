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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.script.impl.javascript;

import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.engine.script.ScriptLanguage;
import org.graalvm.polyglot.Engine;

/**
 * GraalJS 语言实现：使用线程安全的共享 Polyglot {@link Engine}（弃用易受 Magic Bindings 提权与全局污染的 JSR-223 {@code
 * GraalJSScriptEngine}）；每次求值在独立受限 {@code Context} 中执行并立即关闭（ENG-P0-29 / ENG-P0-30）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class JavaScriptLanguage implements ScriptLanguage {
  private final Engine sharedEngine;

  public JavaScriptLanguage() {
    this.sharedEngine =
        Engine.newBuilder("js").option("engine.WarnInterpreterOnly", "false").build();
  }

  @Override
  public ScriptExpression parse(final String expression) {
    return new JavaScriptExpression(sharedEngine, expression);
  }
}
