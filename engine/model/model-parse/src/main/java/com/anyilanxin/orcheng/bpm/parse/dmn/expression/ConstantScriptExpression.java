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
package com.anyilanxin.orcheng.bpm.parse.dmn.expression;

import com.anyilanxin.orcheng.engine.script.Language;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.utils.Either;
import java.time.Duration;
import java.time.Period;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 零开销常量脚本表达式，用于 DMN 空白/通配（"-"）条件与空白（null）表达式，跳过脚本引擎编译与求值。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ConstantScriptExpression implements ScriptExpression {

  /** 恒真条件表达式（对应 DMN 空白或 "-" 条件单元格）。 */
  public static final ConstantScriptExpression TRUE =
      new ConstantScriptExpression("true", Boolean.TRUE);

  /** 恒空表达式（对应 DMN 空白输入/输出/字面量表达式）。 */
  public static final ConstantScriptExpression NULL = new ConstantScriptExpression("null", null);

  private static final Either<String, Boolean> TRUE_BOOLEAN = Either.right(Boolean.TRUE);
  private static final Either<String, Object> TRUE_OBJECT = Either.right(Boolean.TRUE);
  private static final Either<String, Object> NULL_OBJECT = Either.right(null);
  private static final Either<String, Boolean> NULL_BOOLEAN = Either.right(null);

  private final String sourceText;
  private final Object value;
  private final Either<String, Object> objectResult;
  private final Either<String, Boolean> booleanResult;

  private ConstantScriptExpression(final String sourceText, final Object value) {
    this.sourceText = sourceText;
    this.value = value;
    if (Boolean.TRUE.equals(value)) {
      this.objectResult = TRUE_OBJECT;
      this.booleanResult = TRUE_BOOLEAN;
    } else if (value == null) {
      this.objectResult = NULL_OBJECT;
      this.booleanResult = NULL_BOOLEAN;
    } else {
      this.objectResult = Either.right(value);
      this.booleanResult =
          value instanceof final Boolean boolValue
              ? Either.right(boolValue)
              : Either.left("Expected boolean constant but got: " + value);
    }
  }

  @Override
  public Language getLanguage() {
    return Language.DEFAULT;
  }

  @Override
  public boolean isStatic() {
    return true;
  }

  @Override
  public boolean isValid() {
    return true;
  }

  @Override
  public String getFailureMessage() {
    return null;
  }

  @Override
  public String getParsedText() {
    return sourceText;
  }

  @Override
  public Set<String> outVarNames() {
    return Set.of();
  }

  @Override
  public String getSourceText() {
    return sourceText;
  }

  @Override
  public Either<String, Object> evaluateObject(final ScriptContext scriptContext) {
    return objectResult;
  }

  @Override
  public Either<String, Object> evaluateObject() {
    return objectResult;
  }

  @Override
  public Either<String, String> evaluateString(final ScriptContext scriptContext) {
    return value == null ? Either.right(null) : Either.right(value.toString());
  }

  @Override
  public Either<String, String> evaluateString() {
    return evaluateString(null);
  }

  @Override
  public Either<String, Boolean> evaluateBoolean(final ScriptContext scriptContext) {
    return booleanResult;
  }

  @Override
  public Either<String, Boolean> evaluateBoolean() {
    return booleanResult;
  }

  @Override
  public Either<String, Number> evaluateNumber(final ScriptContext scriptContext) {
    return value instanceof final Number number
        ? Either.right(number)
        : (value == null
            ? Either.right(null)
            : Either.left("Expected number constant but got: " + value));
  }

  @Override
  public Either<String, Number> evaluateNumber() {
    return evaluateNumber(null);
  }

  @Override
  public Either<String, Duration> evaluateDuration(final ScriptContext scriptContext) {
    return value == null
        ? Either.right(null)
        : Either.left("Expected duration constant but got: " + value);
  }

  @Override
  public Either<String, Duration> evaluateDuration() {
    return evaluateDuration(null);
  }

  @Override
  public Either<String, Period> evaluatePeriod(final ScriptContext scriptContext) {
    return value == null
        ? Either.right(null)
        : Either.left("Expected period constant but got: " + value);
  }

  @Override
  public Either<String, Period> evaluatePeriod() {
    return evaluatePeriod(null);
  }

  @Override
  public Either<String, ZonedDateTime> evaluateDateTime(final ScriptContext scriptContext) {
    return value == null
        ? Either.right(null)
        : Either.left("Expected dateTime constant but got: " + value);
  }

  @Override
  public Either<String, ZonedDateTime> evaluateDateTime() {
    return evaluateDateTime(null);
  }

  @Override
  public Either<String, List<String>> evaluateListString(final ScriptContext scriptContext) {
    return value == null
        ? Either.right(null)
        : Either.left("Expected list constant but got: " + value);
  }

  @Override
  public Either<String, List<String>> evaluateListString() {
    return evaluateListString(null);
  }

  @Override
  public Either<String, Map<String, Object>> evaluateMapObject(final ScriptContext scriptContext) {
    return value == null
        ? Either.right(null)
        : Either.left("Expected map constant but got: " + value);
  }

  @Override
  public Either<String, Map<String, Object>> evaluateMapObject() {
    return evaluateMapObject(null);
  }
}
