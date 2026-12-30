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
package com.anyilanxin.orcheng.engine.script;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** Phase 1 条件表达式求值语义（D3）与 outVarNames 测试。 */
class ConditionalExpressionEvaluationTest {
  private final ScriptEngine engine = ScriptEngineFactory.createScriptEngine();

  @Test
  void missingVariableEvaluatesToFalseWhileSyntaxAndNonBooleanFail() {
    final ScriptExpression expr = engine.parse("=amount > 100");
    assertTrue(expr.isValid());
    // D3：缺失变量 -> false（继续等待）
    final var missing = expr.evaluateConditionBoolean(Map::of);
    assertTrue(missing.isRight(), () -> "Expected false for missing var, got: " + missing);
    assertFalse(missing.get());

    // 条件满足 -> true
    final var hit = expr.evaluateConditionBoolean(() -> Map.of("amount", 150));
    assertTrue(hit.isRight());
    assertTrue(hit.get());

    // 条件不满足 -> false
    final var miss = expr.evaluateConditionBoolean(() -> Map.of("amount", 50));
    assertTrue(miss.isRight());
    assertFalse(miss.get());

    // 语法错误 -> Left
    final ScriptExpression badSyntax = engine.parse("=amount >");
    assertTrue(badSyntax.evaluateConditionBoolean(Map::of).isLeft());

    // 非布尔返回值 -> Left
    final ScriptExpression nonBool = engine.parse("=amount + 1");
    assertTrue(nonBool.evaluateConditionBoolean(() -> Map.of("amount", 10)).isLeft());
    final ScriptExpression yesStr = engine.parse("=flag");
    assertTrue(yesStr.evaluateConditionBoolean(() -> Map.of("flag", "yes")).isLeft());

    // 变量已存在但值为 null -> 非缺失变量，无法转 Boolean 严格返回 Left
    final var explicitNull =
        engine
            .parse("=flag")
            .evaluateConditionBoolean(() -> java.util.Collections.singletonMap("flag", null));
    assertTrue(explicitNull.isLeft());

    // JSR-223 / static outVarNames 不再抛 not implemented
    assertEquals(0, engine.parse("true").outVarNames().size());
  }
}
