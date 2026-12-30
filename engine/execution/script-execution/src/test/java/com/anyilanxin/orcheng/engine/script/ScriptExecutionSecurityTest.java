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
package com.anyilanxin.orcheng.engine.script;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.engine.script.impl.ScriptSandboxConfig;
import com.anyilanxin.orcheng.engine.script.impl.javascript.JavaScriptLanguage;
import com.anyilanxin.orcheng.engine.script.impl.python.PythonLanguage;
import com.anyilanxin.orcheng.engine.script.impl.qlexpress.QlExpressLanguage;
import com.anyilanxin.orcheng.utils.Either;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

/**
 * 脚本引擎沙箱隔离、红队 RCE 阻断、超时中断与并发零串扰压测（ENG-P0-29 / ENG-P0-30）。
 *
 * <p>注：按 A2 决策保留 Jython 启用，验证其受限内建、白名单导入、变量隔离与超时保护。
 */
class ScriptExecutionSecurityTest {

  private final JavaScriptLanguage js = new JavaScriptLanguage();
  private final PythonLanguage python = new PythonLanguage();

  @Test
  void jsBlocksHostAccessMagicBindingsAndTimeoutWithoutPoisoningSubsequentCalls() {
    final ScriptExpression runtimeExpr = js.parse("Java.type('java.lang.Runtime').getRuntime()");
    final Either<String, Object> runtimeRes = runtimeExpr.evaluateObject(Map::of);
    assertThat(runtimeRes.isLeft()).isTrue();

    final ScriptExpression addExpr = js.parse("a + b");
    final Either<String, Object> poisoned =
        addExpr.evaluateObject(() -> Map.of("polyglot.js.allowAllAccess", true, "a", 1, "b", 2));
    assertThat(poisoned.isLeft()).isTrue();
    assertThat(poisoned.getLeft()).contains("polyglot.");

    // 被拒后后续正常求值不受污染
    final Either<String, Object> ok = addExpr.evaluateObject(() -> Map.of("a", 10, "b", 32));
    assertThat(ok.isRight()).isTrue();
    assertThat(ok.get()).isEqualTo(42);

    // 死循环超时中断
    final String prev = System.getProperty("orcheng.script.timeout-ms");
    System.setProperty("orcheng.script.timeout-ms", "200");
    try {
      final ScriptExpression loop = js.parse("while (true) {}");
      final Either<String, Object> loopRes = loop.evaluateObject(Map::of);
      assertThat(loopRes.isLeft()).isTrue();
      assertThat(loopRes.getLeft()).contains("timed out");
    } finally {
      restoreTimeout(prev);
    }
  }

  @Test
  void qlExpressDoesNotExposeSpringBeansAndEnforcesLimits() {
    final DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
    beanFactory.registerSingleton("secretBroker", "top-secret-bean");
    final QlExpressLanguage ql = new QlExpressLanguage(beanFactory);

    final ScriptExpression beanExpr = ql.parse("secretBroker");
    final Either<String, Object> beanRes = beanExpr.evaluateObject(Map::of);
    assertThat(beanRes.isLeft()).isTrue();
    assertThat(beanRes.getLeft()).contains("secretBroker");

    // 阻断高危 Java 调用
    final ScriptExpression rceExpr = ql.parse("java.lang.Runtime.getRuntime().exec('id')");
    final Either<String, Object> rceRes = rceExpr.evaluateObject(Map::of);
    assertThat(rceRes.isLeft()).isTrue();

    // 超时中断
    final String prev = System.getProperty("orcheng.script.timeout-ms");
    System.setProperty("orcheng.script.timeout-ms", "200");
    try {
      final ScriptExpression loop = ql.parse("i = 0; while (true) { i = i + 1; }");
      final Either<String, Object> loopRes = loop.evaluateObject(Map::of);
      assertThat(loopRes.isLeft()).isTrue();
    } finally {
      restoreTimeout(prev);
    }
  }

  @Test
  void pythonIsDisabledByDefaultForSecurity() {
    final String prev = System.getProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP);
    System.clearProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP);
    try {
      assertThat(ScriptSandboxConfig.isPythonEnabled()).isFalse();
      final ScriptExpression expr = python.parse("1 + 1");
      assertThat(expr.isValid()).isFalse();
      assertThat(expr.getFailureMessage()).contains(ScriptSandboxConfig.PYTHON_ENABLED_PROP);
      final Either<String, Object> result = expr.evaluateObject(Map::of);
      assertThat(result.isLeft()).isTrue();
      assertThat(result.getLeft()).contains("disabled");
    } finally {
      restoreProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP, prev);
    }
  }

  @Test
  void pythonWhenExplicitlyEnabledEnforcesSandboxRestrictionsWhitelistAndLexicalScanner() {
    final String prev = System.getProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP);
    System.setProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP, "true");
    try {
      // 合法纯计算 + 白名单模块 + JSON 原始值（嵌套 dict/list）可用
      final ScriptExpression calc = python.parse("price * qty + extra['fee'] + items[0]");
      final Either<String, Object> calcRes =
          calc.evaluateObject(
              () -> Map.of("price", 15, "qty", 4, "extra", Map.of("fee", 5), "items", List.of(2)));
      assertThat(calcRes.isRight()).as(() -> "err: " + calcRes.getLeft()).isTrue();
      assertThat(calcRes.get()).isEqualTo(67);

      final ScriptExpression mathExpr = python.parse("import math\nresult = int(math.sqrt(16))");
      final Either<String, Object> mathRes = mathExpr.evaluateObject(Map::of);
      assertThat(mathRes.isRight()).isTrue();
      assertThat(mathRes.get()).isEqualTo(4);

      // 危险语句（含注释-引号跨行绕过与 Java .getClass() 反射）在编译期即被拦截
      for (final String malicious :
          List.of(
              "import os\nresult = os.popen('id').read()",
              "import subprocess",
              "from java.lang import Runtime",
              "().__class__.__bases__[0].__subclasses__()",
              "result = list((lambda: 0).func_globals.keys())",
              "def g(): yield 1\nresult = g().gi_frame",
              "result = '{0.__class__.__bases__}'.format(())",
              "open('/etc/passwd').read()",
              "eval('1+1')",
              "# \"\n__import__('os')\n# \"",
              "# '\nimport os\n# '",
              "x.getClass()",
              "x.getClass().forName('java.lang.Runtime')")) {
        final ScriptExpression expr = python.parse(malicious);
        assertThat(expr.isValid()).as("should reject: %s", malicious).isFalse();
      }

      // 跨调用变量隔离
      final ScriptExpression readSecret = python.parse("secretToken");
      assertThat(readSecret.evaluateObject(() -> Map.of("secretToken", "s1")).get())
          .isEqualTo("s1");
      assertThat(readSecret.evaluateObject(Map::of).isLeft()).isTrue();
    } finally {
      restoreProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP, prev);
    }
  }

  @Test
  void concurrentJsAndPythonEvaluationsHaveZeroCrossTenantLeakageAndZeroContextErrors()
      throws Exception {
    final String prevPy = System.getProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP);
    System.setProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP, "true");
    final int threads = 8;
    final int iterationsPerThread = 1_250; // 合计 10,000 次 JS parse+evaluate
    try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
      final List<Callable<Void>> tasks = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final int tid = t;
        tasks.add(
            () -> {
              for (int i = 0; i < iterationsPerThread; i++) {
                final int expected = tid * 100_000 + i;
                final ScriptExpression expr = js.parse("tenantVal + 1");
                assertThat(expr.isValid()).isTrue();
                final Either<String, Object> res =
                    expr.evaluateObject(() -> Map.of("tenantVal", expected));
                assertThat(res.isRight()).as(() -> "JS error: " + res.getLeft()).isTrue();
                assertThat(res.get()).isEqualTo(expected + 1);
              }
              return null;
            });
      }
      for (final Future<Void> f : pool.invokeAll(tasks)) {
        f.get(60, TimeUnit.SECONDS);
      }

      // Python 并发隔离冒烟
      final List<Callable<Void>> pyTasks = new ArrayList<>();
      for (int t = 0; t < 4; t++) {
        final int tid = t;
        pyTasks.add(
            () -> {
              final ScriptExpression pyExpr = python.parse("val * 2");
              for (int i = 0; i < 50; i++) {
                final int expected = tid * 10_000 + i;
                final Either<String, Object> res =
                    pyExpr.evaluateObject(() -> Map.of("val", expected));
                assertThat(res.isRight()).as(() -> "Python error: " + res.getLeft()).isTrue();
                assertThat(res.get()).isEqualTo(expected * 2);
              }
              return null;
            });
      }
      for (final Future<Void> f : pool.invokeAll(pyTasks)) {
        f.get(60, TimeUnit.SECONDS);
      }
    } finally {
      restoreProperty(ScriptSandboxConfig.PYTHON_ENABLED_PROP, prevPy);
    }
  }

  private static void restoreTimeout(final String prev) {
    restoreProperty("orcheng.script.timeout-ms", prev);
  }

  private static void restoreProperty(final String key, final String prev) {
    if (prev == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, prev);
    }
  }
}
