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

import com.anyilanxin.orcheng.engine.script.EvaluationResult;
import com.anyilanxin.orcheng.engine.script.Language;
import com.anyilanxin.orcheng.engine.script.ScriptAbstractExpression;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.impl.EvaluationResultImpl;
import com.anyilanxin.orcheng.engine.script.impl.ScriptSandboxConfig;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.ResourceLimits;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.io.IOAccess;
import tools.jackson.databind.ObjectMapper;

/**
 * 隔离沙箱化的 GraalJS 表达式：构造期预建不可变 {@link Source} 并在短命受限 {@link Context} 中做语法校验； 每次求值独立创建并关闭受限
 * Context（禁止 Host/IO/线程/进程/原生/环境变量/Polyglot 访问），通过 JSON 传入纯 JS 变量避免暴露 Java Host 代理，
 * 并通过看门狗强制超时中断（ENG-P0-29 / ENG-P0-30）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class JavaScriptExpression extends ScriptAbstractExpression {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String POLYGLOT_PREFIX = "polyglot.";

  private final Engine sharedEngine;
  private final String sourceText;
  private final Source source;
  private final String failureMessage;
  private final boolean isValid;

  public JavaScriptExpression(final Engine sharedEngine, final String expression) {
    this.sharedEngine = sharedEngine;
    this.sourceText = expression;
    Source builtSource = null;
    String failure = null;
    try {
      builtSource = Source.newBuilder("js", expression, "expr.js").cached(true).build();
      try (final Context parseContext = newRestrictedContext(sharedEngine)) {
        parseContext.parse(builtSource);
      }
    } catch (final Exception e) {
      failure = e.getMessage();
      builtSource = null;
    }
    this.source = builtSource;
    this.failureMessage = failure;
    this.isValid = builtSource != null;
  }

  private static final long MAX_STATEMENT_LIMIT = 100_000L;

  private static Context newRestrictedContext(final Engine engine) {
    return Context.newBuilder("js")
        .engine(engine)
        .allowAllAccess(false)
        .allowHostAccess(HostAccess.NONE)
        .allowHostClassLookup(className -> false)
        .allowHostClassLoading(false)
        .allowIO(IOAccess.NONE)
        .allowCreateThread(false)
        .allowNativeAccess(false)
        .allowCreateProcess(false)
        .allowEnvironmentAccess(EnvironmentAccess.NONE)
        .allowPolyglotAccess(PolyglotAccess.NONE)
        .resourceLimits(
            ResourceLimits.newBuilder().statementLimit(MAX_STATEMENT_LIMIT, null).build())
        .build();
  }

  @Override
  public boolean isStatic() {
    return false;
  }

  @Override
  public boolean isValid() {
    return isValid;
  }

  @Override
  public String getFailureMessage() {
    return failureMessage;
  }

  @Override
  public String getParsedText() {
    return isValid ? sourceText : "";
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
  public Language getLanguage() {
    return Language.JAVA_SCRIPT;
  }

  @Override
  protected EvaluationResult evaluate(final ScriptContext scriptContext) {
    final EvaluationResultImpl evaluationResult = new EvaluationResultImpl(sourceText);
    if (!isValid) {
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage(failureMessage);
      return evaluationResult;
    }
    final Map<String, Object> variables =
        scriptContext == null ? null : scriptContext.getVariable();
    if (variables != null) {
      for (final String key : variables.keySet()) {
        if (key != null && key.startsWith(POLYGLOT_PREFIX)) {
          evaluationResult.setFailure(true);
          evaluationResult.setFailureMessage("Disallowed variable key: " + key);
          return evaluationResult;
        }
      }
    }

    final long timeoutMs = ScriptSandboxConfig.timeoutMillis();
    final AtomicBoolean timedOut = new AtomicBoolean(false);
    try (final Context context = newRestrictedContext(sharedEngine)) {
      final ScheduledFuture<?> watchdog =
          ScriptSandboxConfig.TIMEOUT_WATCHDOG.schedule(
              () -> {
                timedOut.set(true);
                context.close(true);
              },
              timeoutMs,
              TimeUnit.MILLISECONDS);
      try {
        bindVariablesAsJsValues(context, variables);
        final Value raw = context.eval(source);
        final Object javaValue = toJavaValue(raw);
        evaluationResult.setFailure(false);
        evaluationResult.setResult(javaValue);
      } finally {
        watchdog.cancel(false);
      }
    } catch (final PolyglotException e) {
      evaluationResult.setFailure(true);
      if (e.isResourceExhausted()) {
        evaluationResult.setFailureMessage(
            "JavaScript evaluation exceeded statement limit (" + MAX_STATEMENT_LIMIT + ")");
      } else {
        evaluationResult.setFailureMessage(
            timedOut.get() || e.isCancelled()
                ? "JavaScript evaluation timed out after " + timeoutMs + " ms"
                : e.getMessage());
      }
    } catch (final Exception e) {
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage(
          timedOut.get()
              ? "JavaScript evaluation timed out after " + timeoutMs + " ms"
              : e.getMessage());
    }
    return evaluationResult;
  }

  private static void bindVariablesAsJsValues(
      final Context context, final Map<String, Object> variables) {
    if (variables == null || variables.isEmpty()) {
      return;
    }
    // 经 JSON 序列化传入纯 JS 值，避免向 JS 沙箱暴露任何 Java Host 代理对象
    final String json = JSON.writeValueAsString(variables);
    final Value bindings = context.getBindings("js");
    final Value jsonParse = bindings.getMember("JSON").getMember("parse");
    final Value parsed = jsonParse.execute(json);
    for (final String key : parsed.getMemberKeys()) {
      bindings.putMember(key, parsed.getMember(key));
    }
  }

  private static Object toJavaValue(final Value value) {
    if (value == null || value.isNull()) {
      return null;
    }
    if (value.isBoolean()) {
      return value.asBoolean();
    }
    if (value.isNumber()) {
      if (value.fitsInInt()) {
        return value.asInt();
      }
      if (value.fitsInLong()) {
        return value.asLong();
      }
      return value.asDouble();
    }
    if (value.isString()) {
      return value.asString();
    }
    if (value.hasArrayElements()) {
      final int size = Math.toIntExact(value.getArraySize());
      final List<Object> list = new ArrayList<>(size);
      for (int i = 0; i < size; i++) {
        list.add(toJavaValue(value.getArrayElement(i)));
      }
      return list;
    }
    if (value.hasMembers() && !value.canExecute()) {
      final Map<String, Object> map = new LinkedHashMap<>();
      for (final String key : value.getMemberKeys()) {
        map.put(key, toJavaValue(value.getMember(key)));
      }
      return map;
    }
    return value.toString();
  }
}
