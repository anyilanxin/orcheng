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
package com.anyilanxin.orcheng.engine.script.impl.python;

import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.engine.script.ScriptLanguage;

/**
 * Python 脚本语言支持（按 A2 决策保留启用，移除共享单例 {@code PyScriptEngine} 并由 {@link PythonExpression}
 * 实施每次求值独立隔离、受限内建、白名单导入与超时保护）。
 *
 * <p><b>安全边界说明（残余风险）</b>：Jython 与引擎运行在同一 JVM 进程内，尽管已执行静态语法校验、隔离局部作用域与受限 {@code __builtins__}/白名单
 * {@code __import__}，仍无法在极端恶意字节码或不可中断的纯计算死循环下提供操作系统级硬隔离。 对于完全不可信的多租户用户脚本，建议优先使用 GraalJS 或
 * QLExpress。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class PythonLanguage implements ScriptLanguage {

  public PythonLanguage() {}

  @Override
  public ScriptExpression parse(final String expression) {
    return new PythonExpression(expression);
  }
}
