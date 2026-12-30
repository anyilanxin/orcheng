/*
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
package com.anyilanxin.connector.script;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.connector.script.ScriptConnectorInput.Type.Embedded;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 脚本连接器沙箱隔离、并发执行、超时中断与资源加载安全测试（ENG-P0-37）。
 */
class ScriptOutboundSecurityTest {

  private final ScriptEvaluator evaluator = new ScriptEvaluator(true, true);
  private final ScriptEvaluator defaultEvaluator = new ScriptEvaluator();

  @Test
  void disablesGroovyAndJsr223ByDefaultWhileAllowingJavaScript() {
    assertThat(defaultEvaluator.evaluate(new Embedded("1 + 2", "javascript"), Map.of()))
        .isEqualTo(3);

    assertThatThrownBy(() -> defaultEvaluator.evaluate(new Embedded("1 + 2", "groovy"), Map.of()))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("orcheng.connector.script.allow-groovy");

    assertThatThrownBy(() -> defaultEvaluator.evaluate(new Embedded("1 + 2", "kotlin"), Map.of()))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("orcheng.connector.script.allow-jsr223");
  }

  @Test
  void isolatesVariablesAcrossCallsForJsGroovyAndKotlin() {
    assertThat(evaluator.evaluate(new Embedded("secretToken", "javascript"), Map.of("secretToken", "s1")))
        .isEqualTo("s1");
    assertThatThrownBy(() -> evaluator.evaluate(new Embedded("secretToken", "javascript"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThat(evaluator.evaluate(new Embedded("secretToken", "groovy"), Map.of("secretToken", "g1")))
        .isEqualTo("g1");
    assertThatThrownBy(() -> evaluator.evaluate(new Embedded("secretToken", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThat(evaluator.evaluate(new Embedded("secretToken", "kotlin"), Map.of("secretToken", "k1")))
        .isEqualTo("k1");
    assertThatThrownBy(() -> evaluator.evaluate(new Embedded("secretToken", "kotlin"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");
  }

  @Test
  void executesConcurrentScriptsInParallelWithoutGlobalLock() throws Exception {
    final String script = "const end = Date.now() + 200; while (Date.now() < end) {} id;";
    final long start = System.nanoTime();
    try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
      final List<Future<Object>> futures =
          pool.invokeAll(
              List.<Callable<Object>>of(
                  () -> evaluator.evaluate(new Embedded(script, "javascript"), Map.of("id", 1)),
                  () -> evaluator.evaluate(new Embedded(script, "javascript"), Map.of("id", 2))));
      assertThat(futures.get(0).get(5, TimeUnit.SECONDS)).isEqualTo(1);
      assertThat(futures.get(1).get(5, TimeUnit.SECONDS)).isEqualTo(2);
    }
    final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    // 串行耗时应 >= 400ms；并行应在 ~200ms 附近完成
    assertThat(elapsedMs).isLessThan(380L);
  }

  @Test
  void blocksDangerousCallsAndPolyglotBindings() {
    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("Java.type('java.lang.Runtime').getRuntime()", "javascript"),
                    Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("a + 1", "javascript"),
                    Map.of("polyglot.js.allowAllAccess", true, "a", 1)))
        .hasRootCauseInstanceOf(SecurityException.class);

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("Runtime.getRuntime().exec('id')", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("''.class.forName('java.lang.Runtime')", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded(
                        "@groovy.transform.ASTTest(value={ throw new RuntimeException('PWNED_ASTTEST') }) def x = 1; x",
                        "groovy"),
                    Map.of()))
        .hasStackTraceContaining("Annotations are not allowed in Groovy script sandbox")
        .satisfies(e -> assertThat(e.getCause().getMessage()).doesNotContain("PWNED_ASTTEST"));

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("def k = 'cla' + 'ss'; ''[k].name", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("''.properties.get('cla' + 'ss').name", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("def m = 'meta' + 'Class'; ''[m].toString()", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("Runtime.getRuntime().exec(\"id\")", "kotlin"), Map.of()))
        .hasRootCauseInstanceOf(SecurityException.class);

    // R2-P0-11: Groovy CastExpression, DeclarationExpression, class/interface declarations, and blocked methods
    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("'/etc/passwd' as java.io.File", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("['sh', '-c', 'id'] as ProcessBuilder", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("java.io.File f = null; f", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("class Evil { def x = 1 }; 1", "groovy"), Map.of()))
        .hasStackTraceContaining("Class and interface declarations are not allowed");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("interface EvilIface {}; 1", "groovy"), Map.of()))
        .hasStackTraceContaining("Class and interface declarations are not allowed");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("''.getAt('class')", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    assertThatThrownBy(
            () -> evaluator.evaluate(new Embedded("''.eval('1+1')", "groovy"), Map.of()))
        .hasMessageContaining("Failed to evaluate script");

    // R2-P0-12: Kotlin whitespace-around-dot, triple-quoted string, nested block comment & template bypasses
    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("java . lang . Runtime . getRuntime() . exec(\"id\")", "kotlin"),
                    Map.of()))
        .hasRootCauseInstanceOf(SecurityException.class);

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded("java . io . File(\"/etc/passwd\")", "kotlin"), Map.of()))
        .hasRootCauseInstanceOf(SecurityException.class);

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded(
                        "\"\"\"hello \"world\"\"\" + java.lang.Runtime.getRuntime().exec(\"id\")",
                        "kotlin"),
                    Map.of()))
        .hasRootCauseInstanceOf(SecurityException.class);

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded(
                        "/* outer /* \" */ inner */ java.lang.Runtime.getRuntime().exec(\"id\") // \"",
                        "kotlin"),
                    Map.of()))
        .hasRootCauseInstanceOf(SecurityException.class);

    assertThatThrownBy(
            () ->
                evaluator.evaluate(
                    new Embedded(
                        "\"\"\"${java.lang.Runtime.getRuntime().exec(\"id\")}\"\"\"", "kotlin"),
                    Map.of()))
        .hasRootCauseInstanceOf(SecurityException.class);
  }

  @Test
  void interruptsInfiniteLoopOnTimeout() {
    final String prev = System.getProperty("orcheng.connector.script.timeout-ms");
    System.setProperty("orcheng.connector.script.timeout-ms", "200");
    try {
      assertThatThrownBy(
              () -> evaluator.evaluate(new Embedded("while (true) {}", "javascript"), Map.of()))
          .hasCauseInstanceOf(RuntimeException.class)
          .hasStackTraceContaining("JavaScript execution timed out after 200 ms");
    } finally {
      if (prev == null) {
        System.clearProperty("orcheng.connector.script.timeout-ms");
      } else {
        System.setProperty("orcheng.connector.script.timeout-ms", prev);
      }
    }
  }

  @Test
  void resourceProviderDisablesFileAndExternalUrlsByDefaultAndEnforcesBoundaries(
      @TempDir Path tempDir) throws Exception {
    final ScriptResourceProvider defaultProvider = new ScriptResourceProvider();

    assertThatThrownBy(() -> defaultProvider.provideScript("file:/etc/passwd"))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("disabled by default");

    assertThatThrownBy(() -> defaultProvider.provideScript("http://169.254.169.254/latest/meta-data/"))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("disabled by default");

    assertThatThrownBy(() -> defaultProvider.provideScript("classpath:../secret.txt"))
        .isInstanceOf(SecurityException.class);

    // 显式开启 file: 时禁止越出 baseDir
    final Path allowedDir = tempDir.resolve("scripts");
    Files.createDirectories(allowedDir);
    final Path allowedScript = allowedDir.resolve("ok.js");
    Files.writeString(allowedScript, "1 + 1");
    final Path outsideScript = tempDir.resolve("escape.js");
    Files.writeString(outsideScript, "secret");

    final ScriptResourceProvider fileProvider = new ScriptResourceProvider(true, allowedDir, false);
    assertThat(fileProvider.provideScript("file:ok.js")).isEqualTo("1 + 1");
    assertThatThrownBy(() -> fileProvider.provideScript("file:../escape.js"))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("escapes allowed base directory");

    // 显式开启 URL 时拦截私网/元数据/回环地址与非 http(s) 协议
    final ScriptResourceProvider urlProvider = new ScriptResourceProvider(false, null, true);
    assertThatThrownBy(() -> urlProvider.provideScript("http://169.254.169.254/latest/meta-data/"))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("restricted address");
    assertThatThrownBy(() -> urlProvider.provideScript("http://127.0.0.1:8080/x.js"))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("restricted address");
    assertThatThrownBy(() -> urlProvider.provideScript("jar:file:/tmp/x.jar!/a.js"))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("Unsupported script URL scheme");
  }
}
