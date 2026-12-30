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
package com.anyilanxin.orcheng.engine.script.impl.qlexpress;

import com.alibaba.qlexpress4.Express4Runner;
import com.alibaba.qlexpress4.QLOptions;
import com.alibaba.qlexpress4.QLResult;
import com.alibaba.qlexpress4.api.parsecache.LoadedParseCache;
import com.alibaba.qlexpress4.exception.QLRuntimeException;
import com.alibaba.qlexpress4.exception.lsp.Diagnostic;
import com.anyilanxin.orcheng.engine.script.EvaluationResult;
import com.anyilanxin.orcheng.engine.script.Language;
import com.anyilanxin.orcheng.engine.script.ScriptAbstractExpression;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.exception.CustomBusinessException;
import com.anyilanxin.orcheng.engine.script.impl.EvaluationResultImpl;
import com.anyilanxin.orcheng.engine.script.impl.ScriptSandboxConfig;
import com.anyilanxin.orcheng.utils.Either;
import java.util.HashSet;
import java.util.Set;
import org.springframework.beans.factory.BeanFactory;

/**
 * QLExpress 表达式实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class QlExpressExpression extends ScriptAbstractExpression {
  private boolean isValid;
  private String failureMessage;
  private String parsedText;
  private String sourceText;
  private final BeanFactory beanFactory;
  final Express4Runner express4Runner;
  private Set<String> outVarNames;
  private LoadedParseCache compiledCache;

  public QlExpressExpression(
      final Express4Runner express4Runner, final String expression, final BeanFactory beanFactory) {
    this.beanFactory = beanFactory;
    this.express4Runner = express4Runner;
    try {
      express4Runner.check(expression);
      parsedText = expression;
      sourceText = expression;
      outVarNames = express4Runner.getOutVarNames(parsedText);
      // 实例级编译解析缓存：随模型 Caffeine 缓存有界回收，避免热路径重复 ANTLR 解析（ENG-P1-39）
      compiledCache =
          express4Runner.loadSerializableCache(express4Runner.parseToSerializableCache(parsedText));
      isValid = true;
    } catch (final Exception e) {
      failureMessage = e.getMessage();
      isValid = false;
      parsedText = "";
      sourceText = expression;
      outVarNames = new HashSet<>();
      compiledCache = null;
    }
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
    return parsedText;
  }

  @Override
  public Set<String> outVarNames() {
    return outVarNames;
  }

  @Override
  public String getSourceText() {
    return sourceText;
  }

  @Override
  public Language getLanguage() {
    return Language.QL_EXPRESS;
  }

  @Override
  public Either<String, Boolean> evaluateConditionBoolean(final ScriptContext scriptContext) {
    if (!isValid()) {
      return Either.left(getFailureMessage());
    }
    final QLSpringContext context =
        new QLSpringContext(outVarNames, scriptContext.getVariable(), null, true);
    try {
      final QLResult execute = express4Runner.execute(compiledCache, context, boundedOptions());
      final Object result = execute.getResult();
      if (result == null && context.isMissingVarEncountered()) {
        return Either.right(false);
      }
      final EvaluationResultImpl evaluationResult = new EvaluationResultImpl(getSourceText());
      evaluationResult.setFailure(false);
      evaluationResult.setResult(result);
      final Boolean booleanValue = evaluationResult.getBoolean();
      if (evaluationResult.isFailure()) {
        return Either.left(evaluationResult.getFailureMessage());
      }
      return Either.right(booleanValue);
    } catch (final Exception e) {
      if (context.isMissingVarEncountered() && isNullOperandFailure(e)) {
        return Either.right(false);
      }
      if (e.getCause() instanceof final CustomBusinessException businessException) {
        return Either.left(businessException.getMessage());
      }
      if (e instanceof final QLRuntimeException qlRuntimeException) {
        final Diagnostic diagnostic = qlRuntimeException.getDiagnostic();
        final String message =
            diagnostic.getMessage().replace("com.alibaba.qlexpress4.runtime.", "");
        return Either.left("[" + diagnostic.getSnippet() + "]:" + message);
      }
      return Either.left(e.getMessage());
    }
  }

  private static boolean isNullOperandFailure(final Throwable throwable) {
    Throwable cur = throwable;
    while (cur != null) {
      if (cur instanceof NullPointerException) {
        return true;
      }
      final String msg = cur.getMessage();
      if (msg != null && (msg.contains("null") || msg.contains("NULL"))) {
        return true;
      }
      cur = cur.getCause();
    }
    return false;
  }

  @Override
  protected EvaluationResult evaluate(final ScriptContext scriptContext) {
    final EvaluationResultImpl evaluationResult = new EvaluationResultImpl(getSourceText());
    if (!isValid()) {
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage(getFailureMessage());
    } else {
      final QLSpringContext context =
          new QLSpringContext(outVarNames, scriptContext.getVariable(), null);
      try {
        final QLResult execute = express4Runner.execute(compiledCache, context, boundedOptions());
        final Object result = execute.getResult();
        evaluationResult.setFailure(false);
        evaluationResult.setResult(result);
      } catch (final Exception e) {
        evaluationResult.setFailure(true);
        if (e.getCause() instanceof final CustomBusinessException businessException) {
          evaluationResult.setFailureMessage(businessException.getMessage());
          return evaluationResult;
        }
        if (e instanceof final QLRuntimeException qlRuntimeException) {
          final Diagnostic diagnostic = qlRuntimeException.getDiagnostic();
          final String message =
              diagnostic.getMessage().replace("com.alibaba.qlexpress4.runtime.", "");
          evaluationResult.setFailureMessage("[" + diagnostic.getSnippet() + "]:" + message);
        } else {
          evaluationResult.setFailureMessage(e.getMessage());
        }
      }
    }
    return evaluationResult;
  }

  private static QLOptions boundedOptions() {
    return QLOptions.builder()
        .timeoutMillis(ScriptSandboxConfig.timeoutMillis())
        .maxArrLength(ScriptSandboxConfig.DEFAULT_MAX_ARRAY_LENGTH)
        .build();
  }
}
