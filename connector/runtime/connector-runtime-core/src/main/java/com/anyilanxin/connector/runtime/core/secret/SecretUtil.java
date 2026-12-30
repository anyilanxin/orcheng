/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.connector.runtime.core.secret;

import com.anyilanxin.connector.api.secret.SecretContext;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.io.JsonStringEncoder;

/** Utility class to replace secrets in strings. */
public class SecretUtil {

  private static final JsonStringEncoder encoder = JsonStringEncoder.getInstance();

  private static final Pattern SECRET_PATTERN_SECRETS =
      Pattern.compile("secrets\\.(?<secret>([a-zA-Z0-9]+[\\/._-])*[a-zA-Z0-9]+)");

  private static final Pattern SECRET_PATTERN_PARENTHESES =
      Pattern.compile("\\{\\{\\s*secrets\\.(?<secret>\\S+?\\s*)}}");

  private static final Pattern COMBINED_SECRET_PATTERN =
      Pattern.compile(
          "\\{\\{\\s*secrets\\.(?<secretParen>\\S+?\\s*)}}|secrets\\.(?<secret>([a-zA-Z0-9]+[\\/._-])*[a-zA-Z0-9]+)");

  public static String replaceSecrets(
      String input, SecretContext context, SecretReplacer secretReplacer) {
    if (input == null) {
      throw new IllegalStateException("input cant be null.");
    }
    // 单遍扫描替换：避免已替换的密钥值内含 secrets.xxx 被二次展开导致越权泄露或 O(N²)（ENG-P1-77）
    final Matcher matcher = COMBINED_SECRET_PATTERN.matcher(input);
    final StringBuilder output = new StringBuilder(input.length());
    int lastIndex = 0;
    while (matcher.find()) {
      output.append(input, lastIndex, matcher.start());
      final String rawName =
          matcher.group("secretParen") != null
              ? matcher.group("secretParen")
              : matcher.group("secret");
      final String replacement = resolveSecretValue(context, secretReplacer, rawName, matcher);
      if (replacement != null) {
        output.append(replacement);
      }
      lastIndex = matcher.end();
    }
    if (lastIndex < input.length()) {
      output.append(input, lastIndex, input.length());
    }
    return output.toString();
  }

  private static @Nullable String resolveSecretValue(
      SecretContext context, SecretReplacer secretReplacer, String rawName, Matcher matcher) {
    var secretName = rawName == null ? "" : rawName.trim();
    if (!secretName.isBlank()) {
      var result = secretReplacer.replaceSecrets(secretName, context);
      if (result != null) {
        var quoted = new StringBuilder();
        encoder.quoteAsString(result, quoted);
        return quoted.toString();
      } else {
        return matcher.group();
      }
    } else {
      return null;
    }
  }

  public static String replaceTokens(
      String original, Pattern pattern, Function<Matcher, String> converter) {
    int lastIndex = 0;
    StringBuilder output = new StringBuilder();
    Matcher matcher = pattern.matcher(original);
    while (matcher.find()) {
      output.append(original, lastIndex, matcher.start()).append(converter.apply(matcher));
      lastIndex = matcher.end();
    }
    if (lastIndex < original.length()) {
      output.append(original, lastIndex, original.length());
    }
    return output.toString();
  }

  public static List<String> retrieveSecretKeysInInput(String input) {
    return Objects.isNull(input)
        ? List.of()
        : Stream.of(SECRET_PATTERN_PARENTHESES, SECRET_PATTERN_SECRETS)
            .map(pattern -> pattern.matcher(input))
            .flatMap(Matcher::results)
            .map(matchResult -> matchResult.group("secret"))
            .distinct()
            .toList();
  }
}
