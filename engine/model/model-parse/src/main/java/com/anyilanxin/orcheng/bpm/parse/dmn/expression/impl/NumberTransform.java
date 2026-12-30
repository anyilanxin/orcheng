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
package com.anyilanxin.orcheng.bpm.parse.dmn.expression.impl;

import com.anyilanxin.orcheng.bpm.parse.dmn.expression.DmnValueType;
import com.anyilanxin.orcheng.bpm.parse.dmn.expression.ExpressTransformer;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 数值类型（number）的一元测试转换器，同时承接 integer/long/double 等 DMN 数值 typeRef：
 * 支持比较运算符（==、&gt;=、&lt;=、&gt;、&lt;）、FEEL 区间（[a..b]/(a..b]/[a..b)/(a..b)）、逗号多值列表与相等判断。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class NumberTransform implements ExpressTransformer {
  private static final Pattern COMPARISON_PATTERN = Pattern.compile("^(==|!=|>=|<=|>|<).+$");
  private static final Pattern RANGE_PATTERN =
      Pattern.compile("^([\\[(])\\s*(.+?)\\s*\\.\\.\\s*([^\\])]+?)\\s*([\\])])$");
  private static final Pattern NOT_PATTERN = Pattern.compile("^not\\s*\\((.*)\\)$");

  @Override
  public DmnValueType valueType() {
    return DmnValueType.NUMBER;
  }

  @Override
  public String transformSimpleUnaryTests(final String simpleUnaryTests, final String inputName) {
    final String trimmed = simpleUnaryTests.trim();
    final Matcher notMatcher = NOT_PATTERN.matcher(trimmed);
    if (notMatcher.matches()) {
      final String inner = notMatcher.group(1).trim();
      return "!(" + transformPositive(inner, inputName) + ")";
    }
    return transformPositive(trimmed, inputName);
  }

  private String transformPositive(final String trimmed, final String inputName) {
    final List<String> parts = splitTopLevel(trimmed);
    if (parts.size() > 1) {
      final List<String> clauses = new ArrayList<>(parts.size());
      for (final String part : parts) {
        clauses.add("(" + transformSingle(part.trim(), inputName) + ")");
      }
      return String.join(" || ", clauses);
    }
    return transformSingle(trimmed, inputName);
  }

  private String transformSingle(final String expr, final String inputName) {
    final Matcher rangeMatcher = RANGE_PATTERN.matcher(expr);
    if (rangeMatcher.matches()) {
      final String lowerOp = "[".equals(rangeMatcher.group(1)) ? ">=" : ">";
      final String upperOp = "]".equals(rangeMatcher.group(4)) ? "<=" : "<";
      return "%s %s %s && %s %s %s"
          .formatted(
              inputName,
              lowerOp,
              rangeMatcher.group(2).trim(),
              inputName,
              upperOp,
              rangeMatcher.group(3).trim());
    }
    final Matcher matcher = COMPARISON_PATTERN.matcher(expr);
    if (matcher.find()) {
      return "%s %s".formatted(inputName, expr);
    }
    return "%s == %s".formatted(inputName, expr);
  }

  private List<String> splitTopLevel(final String text) {
    final List<String> parts = new ArrayList<>();
    int depth = 0;
    int start = 0;
    for (int i = 0; i < text.length(); i++) {
      final char ch = text.charAt(i);
      if (ch == '[' || ch == '(') {
        depth++;
      } else if (ch == ']' || ch == ')') {
        depth--;
      } else if (ch == ',' && depth == 0) {
        parts.add(text.substring(start, i));
        start = i + 1;
      }
    }
    parts.add(text.substring(start));
    return parts;
  }
}
