/*
 * Copyright © 2017 camunda services GmbH (info@camunda.com)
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

import com.anyilanxin.connector.script.ScriptConnectorInput.Type;
import com.anyilanxin.connector.script.spi.ScriptEvaluatorExtension;
import groovy.lang.Binding;
import groovy.lang.GroovyShell;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import javax.script.Bindings;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineFactory;
import javax.script.ScriptEngineManager;
import javax.script.SimpleBindings;
import org.codehaus.groovy.ast.AnnotatedNode;
import org.codehaus.groovy.ast.AnnotationNode;
import org.codehaus.groovy.ast.ClassCodeVisitorSupport;
import org.codehaus.groovy.ast.ClassHelper;
import org.codehaus.groovy.ast.ClassNode;
import org.codehaus.groovy.ast.ImportNode;
import org.codehaus.groovy.ast.ModuleNode;
import org.codehaus.groovy.ast.expr.BinaryExpression;
import org.codehaus.groovy.ast.expr.CastExpression;
import org.codehaus.groovy.ast.expr.ClassExpression;
import org.codehaus.groovy.ast.expr.ConstantExpression;
import org.codehaus.groovy.ast.expr.ConstructorCallExpression;
import org.codehaus.groovy.ast.expr.DeclarationExpression;
import org.codehaus.groovy.ast.expr.Expression;
import org.codehaus.groovy.ast.expr.MethodCallExpression;
import org.codehaus.groovy.ast.expr.MethodPointerExpression;
import org.codehaus.groovy.ast.expr.MethodReferenceExpression;
import org.codehaus.groovy.ast.expr.PropertyExpression;
import org.codehaus.groovy.ast.expr.StaticMethodCallExpression;
import org.codehaus.groovy.ast.expr.TupleExpression;
import org.codehaus.groovy.ast.expr.VariableExpression;
import org.codehaus.groovy.classgen.GeneratorContext;
import org.codehaus.groovy.control.CompilePhase;
import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.SourceUnit;
import org.codehaus.groovy.control.customizers.CompilationCustomizer;
import org.codehaus.groovy.control.customizers.SecureASTCustomizer;
import org.codehaus.groovy.syntax.Types;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.io.IOAccess;

/**
 * 脚本连接器求值器（ENG-P0-37 加固）。
 *
 * <p>隔离与并发策略：
 *
 * <ul>
 *   <li>完全移除全局 {@code synchronized} 与共享 {@code ENGINE_SCOPE} Bindings，每次调用使用独立变量上下文，并发零串扰、零变量泄漏；
 *   <li>JavaScript / ECMAScript 改为 GraalVM Polyglot 共享 {@link Engine} + 每调用新建全封闭 {@link Context}
 *       （禁止 Host/IO/Native/Thread/Process/Env/Polyglot 访问，拦截 {@code polyglot.*} 键，JSON 传参，watchdog
 *       强制超时关闭）；
 *   <li>Groovy 使用 {@link SecureASTCustomizer} + AST 表达式白/黑名单校验 + 独立 {@link Binding} + 有界超时执行；
 *   <li>Kotlin 及其他 JSR-223 引擎使用静态高危模式拦截 + 每调用独立 {@link SimpleBindings} + 有界超时执行。
 * </ul>
 *
 * <p><b>残余风险说明（A2 决策保留启用）：</b>Groovy 与 Kotlin 运行于宿主 JVM 进程内，其 AST/静态规则过滤属纵深防御，
 * 无法在密码学意义上替代操作系统或进程级隔离；若需执行完全不可信的第三方脚本，应通过外部沙箱服务或独立容器进程执行。
 */
public class ScriptEvaluator {

  private static final long DEFAULT_TIMEOUT_MS = 5_000L;
  private static final long DEFAULT_JSR223_TIMEOUT_MS = 30_000L;
  private static final Set<String> KOTLIN_LANGUAGES = Set.of("kotlin", "kts", "kt");
  private static final String TIMEOUT_PROP_CONNECTOR = "orcheng.connector.script.timeout-ms";
  private static final String TIMEOUT_PROP_ENGINE = "orcheng.script.timeout-ms";
  private static final String ALLOW_GROOVY_PROP = "orcheng.connector.script.allow-groovy";
  private static final String ALLOW_GROOVY_ENV = "ORCHENG_CONNECTOR_SCRIPT_ALLOW_GROOVY";
  private static final String ALLOW_JSR223_PROP = "orcheng.connector.script.allow-jsr223";
  private static final String ALLOW_JSR223_ENV = "ORCHENG_CONNECTOR_SCRIPT_ALLOW_JSR223";

  private static final Set<String> JS_LANGUAGES = Set.of("javascript", "js", "ecmascript");
  private static final Set<String> GROOVY_LANGUAGES = Set.of("groovy");

  private static final Set<String> BLOCKED_GROOVY_METHODS =
      Set.of(
          "getClass",
          "forName",
          "execute",
          "exec",
          "eval",
          "getEngineByName",
          "invoke",
          "invokeMethod",
          "evaluate",
          "parseClass",
          "newInstance",
          "loadClass",
          "defineClass",
          "exit",
          "halt",
          "getRuntime",
          "getenv",
          "getProperty",
          "getProperties",
          "setProperty",
          "openStream",
          "openConnection",
          "getResource",
          "getResourceAsStream",
          "getContextClassLoader",
          "getClassLoader",
          "getProtectionDomain",
          "getDeclaredMethod",
          "getDeclaredField",
          "getDeclaredConstructor",
          "getMethod",
          "getMethods",
          "getDeclaredMethods",
          "getField",
          "getFields",
          "getDeclaredFields",
          "getConstructor",
          "getConstructors",
          "getDeclaredConstructors",
          "getSuperclass",
          "getInterfaces",
          "getAnnotations",
          "getDeclaredAnnotations",
          "getPackage",
          "getModule",
          "getMetaClass",
          "setMetaClass",
          "getBinding",
          "setBinding",
          "getAt",
          "putAt",
          "asType",
          "with",
          "use",
          "invokeStaticMethod",
          "invokeConstructor",
          "respondsTo",
          "pickMethod",
          "delete",
          "deleteOnExit",
          "createNewFile",
          "mkdir",
          "mkdirs",
          "write",
          "append",
          "getText",
          "readBytes",
          "setBytes",
          "readLines",
          "eachLine",
          "newInputStream",
          "newOutputStream",
          "newReader",
          "newWriter",
          "newPrintWriter",
          "start");

  private static final Set<String> BLOCKED_GROOVY_PROPERTIES =
      Set.of(
          "class",
          "metaClass",
          "binding",
          "super",
          "properties",
          "classLoader",
          "methods",
          "declaredMethods",
          "fields",
          "declaredFields",
          "constructors",
          "protectionDomain",
          "superclass",
          "interfaces",
          "annotations",
          "declaredAnnotations",
          "package",
          "module");

  private static final Set<String> ALLOWED_GROOVY_CLASSES =
      Set.of(
          "java.lang.Math",
          "java.lang.String",
          "java.lang.Integer",
          "java.lang.Long",
          "java.lang.Double",
          "java.lang.Float",
          "java.lang.Boolean",
          "java.lang.Byte",
          "java.lang.Short",
          "java.lang.Character",
          "java.lang.Number",
          "java.lang.Object",
          "java.math.BigDecimal",
          "java.math.BigInteger",
          "java.util.List",
          "java.util.Map",
          "java.util.Set",
          "java.util.Collection",
          "java.util.Collections",
          "java.util.Arrays",
          "java.util.Objects",
          "java.util.Date",
          "java.time.Instant",
          "java.time.LocalDate",
          "java.time.LocalDateTime",
          "java.time.Duration");

  private static final Set<String> ALLOWED_GROOVY_CONSTRUCTORS =
      Set.of(
          "java.math.BigDecimal",
          "java.math.BigInteger",
          "java.util.ArrayList",
          "java.util.LinkedList",
          "java.util.HashMap",
          "java.util.LinkedHashMap",
          "java.util.HashSet",
          "java.util.LinkedHashSet",
          "java.util.Date",
          "java.lang.StringBuilder",
          "java.lang.String");

  private static final Pattern FORBIDDEN_JSR223_PATTERN =
      Pattern.compile(
          "\\b("
              + "Runtime|ProcessBuilder|Class|ClassLoader|ScriptEngineManager|Executors|"
              + "getMethod|getDeclaredMethod|invoke|"
              + "kotlin\\s*\\.\\s*reflect|"
              + "java\\s*\\.\\s*io|java\\s*\\.\\s*nio|java\\s*\\.\\s*net|java\\s*\\.\\s*sql|"
              + "java\\s*\\.\\s*lang\\s*\\.\\s*reflect|"
              + "javax\\s*\\.\\s*naming|javax\\s*\\.\\s*script|"
              + "Class\\s*\\.\\s*forName|"
              + "System\\s*\\.\\s*exit|System\\s*\\.\\s*getenv|"
              + "System\\s*\\.\\s*getProperty|System\\s*\\.\\s*setProperty|"
              + "loadLibrary|javaClass"
              + ")\\b|\\.\\s*(exec|eval|execute)\\b|::\\s*class\\s*\\.\\s*java");

  private static final Engine SHARED_JS_ENGINE =
      Engine.newBuilder("js").option("engine.WarnInterpreterOnly", "false").build();

  private static final ScheduledExecutorService TIMEOUT_WATCHDOG =
      Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "connector-script-timeout-watchdog");
        t.setDaemon(true);
        return t;
      });

  private static final AtomicInteger WORKER_SEQ = new AtomicInteger();

  private static final ExecutorService SCRIPT_EXECUTOR =
      Executors.newFixedThreadPool(
          Math.max(4, Runtime.getRuntime().availableProcessors()),
          r -> {
            final Thread t =
                new Thread(r, "connector-script-worker-" + WORKER_SEQ.incrementAndGet());
            t.setDaemon(true);
            return t;
          });

  private final ScriptEngineManager scriptEngineManager = new ScriptEngineManager();
  private final ThreadLocal<Map<String, ScriptEngine>> cachedScriptEngines =
      ThreadLocal.withInitial(HashMap::new);
  private final Map<String, ScriptEvaluatorExtension> scriptEvaluatorExtensions = new HashMap<>();
  private final CompilerConfiguration groovyCompilerConfig = createGroovyCompilerConfiguration();
  private final boolean allowGroovy;
  private final boolean allowJsr223;

  public ScriptEvaluator() {
    this(
        readBooleanFlag(ALLOW_GROOVY_PROP, ALLOW_GROOVY_ENV),
        readBooleanFlag(ALLOW_JSR223_PROP, ALLOW_JSR223_ENV));
  }

  public ScriptEvaluator(boolean allowGroovy, boolean allowJsr223) {
    this.allowGroovy = allowGroovy;
    this.allowJsr223 = allowJsr223;
    ScriptEvaluatorExtension.load()
        .forEach(e ->
            e.getEvaluatedLanguage()
                .forEach(language -> scriptEvaluatorExtensions.put(language, e)));
  }

  public ScriptEvaluator(Set<ScriptEvaluatorExtension> extensions) {
    this();
    extensions.forEach(e ->
        e.getEvaluatedLanguage().forEach(language -> scriptEvaluatorExtensions.put(language, e)));
  }

  public Object evaluate(Type script, Map<String, Object> variables) {
    String language = ScriptTypeUtil.extractLanguage(script);
    if (scriptEvaluatorExtensions.containsKey(language)) {
      final var scriptEvaluator = scriptEvaluatorExtensions.get(language);
      return scriptEvaluator.evaluateScript(script, variables);
    }

    return evalWithSandbox(language, ScriptTypeUtil.extractScript(script), variables);
  }

  private Object evalWithSandbox(String language, String script, Map<String, Object> variables) {
    final String normalized = language == null ? "" : language.trim().toLowerCase(Locale.ROOT);
    if (GROOVY_LANGUAGES.contains(normalized) && !allowGroovy) {
      throw new SecurityException(
          "Groovy script execution is disabled by default; set system property '"
              + ALLOW_GROOVY_PROP
              + "=true' or environment variable '"
              + ALLOW_GROOVY_ENV
              + "=true' to enable");
    }
    if (!JS_LANGUAGES.contains(normalized)
        && !GROOVY_LANGUAGES.contains(normalized)
        && !allowJsr223) {
      throw new SecurityException(
          "Non-GraalJS JSR-223 script execution ('"
              + language
              + "') is disabled by default; set system property '"
              + ALLOW_JSR223_PROP
              + "=true' or environment variable '"
              + ALLOW_JSR223_ENV
              + "=true' to enable");
    }

    try {
      final Map<String, Object> safeVars = variables == null ? Map.of() : new HashMap<>(variables);

      if (JS_LANGUAGES.contains(normalized)) {
        return evalJavaScript(script, safeVars);
      }
      if (GROOVY_LANGUAGES.contains(normalized)) {
        return evalGroovy(script, safeVars);
      }
      return evalWithIsolatedJsr223(language, script, safeVars);
    } catch (Exception e) {
      final String msg = String.format("Failed to evaluate script '%s' (%s)", script, language);
      throw new RuntimeException(msg, e);
    }
  }

  private Object evalJavaScript(String script, Map<String, Object> variables) {
    for (String key : variables.keySet()) {
      if (key != null && (key.startsWith("polyglot.") || key.contains("polyglot.js"))) {
        throw new SecurityException("Forbidden script variable key: " + key);
      }
    }

    final long timeoutMs = resolveTimeoutMillis();
    final Source source = Source.create("js", script);
    final Context context =
        Context.newBuilder("js")
            .engine(SHARED_JS_ENGINE)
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
            .build();

    final boolean[] timedOut = {false};
    final ScheduledFuture<?> cancelTask =
        TIMEOUT_WATCHDOG.schedule(
            () -> {
              timedOut[0] = true;
              try {
                context.close(true);
              } catch (Exception ignored) {
                // context may already be closing
              }
            },
            timeoutMs,
            TimeUnit.MILLISECONDS);

    try {
      final Value bindings = context.getBindings("js");
      final Value jsonParse = context.eval("js", "JSON.parse");
      for (Map.Entry<String, Object> entry : variables.entrySet()) {
        final String key = entry.getKey();
        if (key == null) {
          continue;
        }
        final Object raw = entry.getValue();
        final Value jsValue = raw == null ? context.asValue(null) : jsonParse.execute(toJson(raw));
        bindings.putMember(key, jsValue);
      }
      final Value result = context.eval(source);
      return toJavaValue(result);
    } catch (Exception e) {
      if (timedOut[0]) {
        throw new RuntimeException("JavaScript execution timed out after " + timeoutMs + " ms", e);
      }
      throw e;
    } finally {
      cancelTask.cancel(false);
      try {
        context.close(true);
      } catch (Exception ignored) {
        // ignore double-close after timeout
      }
    }
  }

  private Object evalGroovy(String script, Map<String, Object> variables) throws Exception {
    return runWithTimeout(
        "Groovy",
        resolveTimeoutMillis(DEFAULT_TIMEOUT_MS),
        () -> {
          final GroovyShell shell =
              new GroovyShell(new Binding(new HashMap<>(variables)), groovyCompilerConfig);
          return shell.evaluate(script);
        });
  }

  private Object evalWithIsolatedJsr223(
      String language, String script, Map<String, Object> variables) throws Exception {
    validateJsr223Script(script);
    if (!hasJsr223Engine(language)) {
      final String msg = String.format("No script engine found with name '%s'", language);
      throw new RuntimeException(msg);
    }
    final long timeoutMs = resolveTimeoutMillis(DEFAULT_JSR223_TIMEOUT_MS);
    final java.util.concurrent.CountDownLatch engineReady =
        new java.util.concurrent.CountDownLatch(1);
    final Future<Object> future =
        SCRIPT_EXECUTOR.submit(() -> {
          final ScriptEngine scriptEngine;
          try {
            final Map<String, ScriptEngine> engineMap = cachedScriptEngines.get();
            ScriptEngine cached = engineMap.get(language);
            if (cached == null) {
              cached = scriptEngineManager.getEngineByName(language);
              if (cached != null && isKotlinLanguage(language)) {
                // Kotlin JSR-223 编译器懒初始化：预热在超时计时开始前完成，避免冷启误触发脚本超时
                cached.eval("1");
              }
              if (cached != null) {
                engineMap.put(language, cached);
              }
            }
            scriptEngine = cached;
          } finally {
            // 引擎首次冷启（如 Kotlin 编译器初始化）不计入单次脚本执行超时预算
            engineReady.countDown();
          }
          if (scriptEngine == null) {
            throw new RuntimeException(
                String.format("No script engine found with name '%s'", language));
          }
          final Bindings isolatedBindings = new SimpleBindings(new HashMap<>(variables));
          return scriptEngine.eval(script, isolatedBindings);
        });
    try {
      engineReady.await();
      return future.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      future.cancel(true);
      throw new RuntimeException(language + " execution timed out after " + timeoutMs + " ms", e);
    } catch (ExecutionException e) {
      final Throwable cause = e.getCause();
      if (cause instanceof Exception ex) {
        throw ex;
      }
      throw new RuntimeException(cause);
    } catch (InterruptedException e) {
      future.cancel(true);
      Thread.currentThread().interrupt();
      throw new RuntimeException(language + " execution interrupted", e);
    }
  }

  private static boolean isKotlinLanguage(final String language) {
    return language != null && KOTLIN_LANGUAGES.contains(language.trim().toLowerCase(Locale.ROOT));
  }

  private boolean hasJsr223Engine(final String language) {
    if (language == null || language.isBlank()) {
      return false;
    }
    final String needle = language.trim().toLowerCase(Locale.ROOT);
    for (final ScriptEngineFactory factory : scriptEngineManager.getEngineFactories()) {
      for (final String name : factory.getNames()) {
        if (name != null && name.trim().toLowerCase(Locale.ROOT).equals(needle)) {
          return true;
        }
      }
    }
    return false;
  }

  private static Object runWithTimeout(String label, long timeoutMs, CheckedSupplier task)
      throws Exception {
    final Future<Object> future = SCRIPT_EXECUTOR.submit(task::get);
    try {
      return future.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      future.cancel(true);
      throw new RuntimeException(label + " execution timed out after " + timeoutMs + " ms", e);
    } catch (ExecutionException e) {
      final Throwable cause = e.getCause();
      if (cause instanceof Exception ex) {
        throw ex;
      }
      throw new RuntimeException(cause);
    } catch (InterruptedException e) {
      future.cancel(true);
      Thread.currentThread().interrupt();
      throw new RuntimeException(label + " execution interrupted", e);
    }
  }

  private static void validateJsr223Script(String script) {
    if (script == null) {
      return;
    }
    final String stripped = stripCommentsAndStrings(script);
    final var matcher = FORBIDDEN_JSR223_PATTERN.matcher(stripped);
    if (matcher.find()) {
      throw new SecurityException("Forbidden script token detected: " + matcher.group());
    }
  }

  private static String stripCommentsAndStrings(String source) {
    final StringBuilder out = new StringBuilder(source.length());
    stripRange(source, 0, source.length(), false, out);
    return out.toString();
  }

  private static int stripRange(
      String source, int start, int len, boolean stopAtClosingBrace, StringBuilder out) {
    int i = start;
    int braceDepth = stopAtClosingBrace ? 1 : 0;
    while (i < len) {
      final char c = source.charAt(i);
      if (stopAtClosingBrace) {
        if (c == '{') {
          braceDepth++;
          out.append(c);
          i++;
          continue;
        }
        if (c == '}') {
          braceDepth--;
          if (braceDepth == 0) {
            return i + 1;
          }
          out.append(c);
          i++;
          continue;
        }
      }
      if (c == '/' && i + 1 < len && source.charAt(i + 1) == '/') {
        while (i < len && source.charAt(i) != '\n') {
          i++;
        }
        out.append(' ');
      } else if (c == '/' && i + 1 < len && source.charAt(i + 1) == '*') {
        // Kotlin supports nested block comments (/* ... /* ... */ ... */)
        i += 2;
        int commentDepth = 1;
        while (i < len && commentDepth > 0) {
          if (source.charAt(i) == '/' && i + 1 < len && source.charAt(i + 1) == '*') {
            commentDepth++;
            i += 2;
          } else if (source.charAt(i) == '*' && i + 1 < len && source.charAt(i + 1) == '/') {
            commentDepth--;
            i += 2;
          } else {
            i++;
          }
        }
        out.append(' ');
      } else if (c == '"'
          && i + 2 < len
          && source.charAt(i + 1) == '"'
          && source.charAt(i + 2) == '"') {
        // Kotlin raw triple-quoted string ("""..."""), preserving ${...} template expressions
        i += 3;
        out.append(" \"\" ");
        while (i < len) {
          if (source.charAt(i) == '"'
              && i + 2 < len
              && source.charAt(i + 1) == '"'
              && source.charAt(i + 2) == '"') {
            while (i < len && source.charAt(i) == '"') {
              i++;
            }
            break;
          }
          if (source.charAt(i) == '$' && i + 1 < len && source.charAt(i + 1) == '{') {
            out.append(' ');
            i = stripRange(source, i + 2, len, true, out);
            out.append(' ');
          } else {
            i++;
          }
        }
      } else if (c == '"') {
        // Double-quoted string ("..."), preserving ${...} template expressions
        i++;
        out.append(" \"\" ");
        while (i < len) {
          final char sc = source.charAt(i);
          if (sc == '\\') {
            i += 2;
          } else if (sc == '$' && i + 1 < len && source.charAt(i + 1) == '{') {
            out.append(' ');
            i = stripRange(source, i + 2, len, true, out);
            out.append(' ');
          } else if (sc == '"') {
            i++;
            break;
          } else {
            i++;
          }
        }
      } else if (c == '\'') {
        i++;
        out.append(" '' ");
        while (i < len) {
          final char sc = source.charAt(i);
          if (sc == '\\') {
            i += 2;
          } else if (sc == '\'') {
            i++;
            break;
          } else {
            i++;
          }
        }
      } else {
        out.append(c);
        i++;
      }
    }
    return i;
  }

  private static CompilerConfiguration createGroovyCompilerConfiguration() {
    final SecureASTCustomizer ast = new SecureASTCustomizer();
    ast.setPackageAllowed(false);
    final List<String> safeImports = new ArrayList<>(ALLOWED_GROOVY_CLASSES);
    safeImports.add("groovy.lang.GString");
    ast.setImportsWhitelist(safeImports);
    ast.setStarImportsWhitelist(List.of());
    ast.setStaticImportsWhitelist(List.of());
    ast.setStaticStarImportsWhitelist(List.of());
    // 禁用 indirectImportCheck：Groovy 4 会将所有内置接收者方法（如 GString.toString）
    // 当作静态导入校验；实际安全边界由上方白名单导入 + 注解拦截 + 下方 AST 表达式校验器共同执行。
    ast.setIndirectImportCheckEnabled(false);
    ast.addExpressionCheckers(ScriptEvaluator::isGroovyExpressionAllowed);

    final CompilationCustomizer rejectAnnotations =
        new CompilationCustomizer(CompilePhase.CONVERSION) {
          @Override
          public void call(
              final SourceUnit source, final GeneratorContext context, final ClassNode classNode) {
            final ModuleNode astModule = source.getAST();
            if (astModule == null) {
              return;
            }
            // 在 CONVERSION 阶段（早于 SEMANTIC_ANALYSIS 的 @ASTTest/@Grab 执行）禁止所有注解
            if (astModule.getPackage() != null) {
              rejectIfAnnotated(astModule.getPackage());
            }
            for (final ImportNode imp : astModule.getImports()) {
              rejectIfAnnotated(imp);
            }
            for (final ImportNode imp : astModule.getStarImports()) {
              rejectIfAnnotated(imp);
            }
            for (final ImportNode imp : astModule.getStaticImports().values()) {
              rejectIfAnnotated(imp);
            }
            for (final ImportNode imp : astModule.getStaticStarImports().values()) {
              rejectIfAnnotated(imp);
            }
            final ClassCodeVisitorSupport visitor =
                new ClassCodeVisitorSupport() {
                  @Override
                  protected SourceUnit getSourceUnit() {
                    return source;
                  }

                  @Override
                  public void visitAnnotations(final AnnotatedNode node) {
                    rejectIfAnnotated(node);
                    super.visitAnnotations(node);
                  }

                  @Override
                  public void visitDeclarationExpression(final DeclarationExpression expression) {
                    rejectIfAnnotated(expression);
                    super.visitDeclarationExpression(expression);
                  }
                };
            for (final ClassNode cn : astModule.getClasses()) {
              if (!cn.isScript()) {
                throw new SecurityException(
                    "Class and interface declarations are not allowed in Groovy script sandbox: "
                        + cn.getName());
              }
              visitor.visitClass(cn);
            }
            if (astModule.getStatementBlock() != null) {
              astModule.getStatementBlock().visit(visitor);
            }
          }

          private void rejectIfAnnotated(final AnnotatedNode node) {
            final List<AnnotationNode> annotations = node.getAnnotations();
            if (annotations == null || annotations.isEmpty()) {
              return;
            }
            for (final AnnotationNode annotation : annotations) {
              final String name = annotation.getClassNode().getName();
              // 仅放行 Groovy 编译器为 Script.run()/main() 自动合成的 @Generated 标记
              if ("groovy.transform.Generated".equals(name) && annotation.getLineNumber() <= 0) {
                continue;
              }
              throw new SecurityException(
                  "Annotations are not allowed in Groovy script sandbox: @" + name);
            }
          }
        };

    final CompilerConfiguration config = new CompilerConfiguration();
    config.setDisabledGlobalASTTransformations(
        Set.of(
            "groovy.grape.GrabAnnotationTransformation",
            "org.codehaus.groovy.transform.ASTTestTransformation"));
    config.addCompilationCustomizers(rejectAnnotations, ast);
    return config;
  }

  private static boolean isGroovyExpressionAllowed(Expression expr) {
    if (expr instanceof MethodPointerExpression
        || expr instanceof MethodReferenceExpression
        || expr instanceof CastExpression) {
      return false;
    }
    if (expr instanceof DeclarationExpression declExpr
        && !isAllowedGroovyDeclarationTarget(declExpr.getLeftExpression())) {
      return false;
    }
    if (expr instanceof ClassExpression classExpr) {
      return ALLOWED_GROOVY_CLASSES.contains(classExpr.getType().getName());
    }
    if (expr instanceof ConstructorCallExpression ctorExpr) {
      if (ctorExpr.isUsingAnonymousInnerClass()) {
        return false;
      }
      return ALLOWED_GROOVY_CONSTRUCTORS.contains(ctorExpr.getType().getName());
    }
    if (expr instanceof StaticMethodCallExpression staticExpr) {
      return ALLOWED_GROOVY_CLASSES.contains(staticExpr.getOwnerType().getName())
          && !BLOCKED_GROOVY_METHODS.contains(staticExpr.getMethod());
    }
    if (expr instanceof MethodCallExpression callExpr) {
      if (!(callExpr.getMethod() instanceof ConstantExpression constMethod)) {
        return false;
      }
      final String methodName = String.valueOf(constMethod.getValue());
      if (BLOCKED_GROOVY_METHODS.contains(methodName)) {
        return false;
      }
    }
    if (expr instanceof PropertyExpression propExpr) {
      if (!(propExpr.getProperty() instanceof ConstantExpression constProp)) {
        return false;
      }
      final String propName = String.valueOf(constProp.getValue());
      if (BLOCKED_GROOVY_PROPERTIES.contains(propName)) {
        return false;
      }
    }
    if (expr instanceof BinaryExpression binExpr
        && binExpr.getOperation().getType() == Types.LEFT_SQUARE_BRACKET) {
      // 严禁动态下标访问（防 def k = 'cla'+'ss'; ''[k].name 绕过常量属性黑名单）
      if (!(binExpr.getRightExpression() instanceof ConstantExpression constIdx)) {
        return false;
      }
      final String idxName = String.valueOf(constIdx.getValue());
      if (BLOCKED_GROOVY_PROPERTIES.contains(idxName)) {
        return false;
      }
    }
    return true;
  }

  private static boolean isAllowedGroovyDeclarationTarget(Expression left) {
    if (left instanceof VariableExpression varExpr) {
      if (varExpr.isDynamicTyped()) {
        return true;
      }
      return isAllowedGroovyType(varExpr.getOriginType());
    }
    if (left instanceof TupleExpression tupleExpr) {
      for (Expression element : tupleExpr.getExpressions()) {
        if (!isAllowedGroovyDeclarationTarget(element)) {
          return false;
        }
      }
    }
    return true;
  }

  private static boolean isAllowedGroovyType(ClassNode type) {
    if (type == null) {
      return true;
    }
    ClassNode current = type;
    while (current.isArray()) {
      current = current.getComponentType();
    }
    if (ClassHelper.isPrimitiveType(current)) {
      return true;
    }
    return ALLOWED_GROOVY_CLASSES.contains(current.getName());
  }

  private static boolean readBooleanFlag(String prop, String env) {
    final String sys = System.getProperty(prop);
    if (sys != null && !sys.isBlank()) {
      return Boolean.parseBoolean(sys.trim());
    }
    final String envVal = System.getenv(env);
    return envVal != null && Boolean.parseBoolean(envVal.trim());
  }

  private static long resolveTimeoutMillis() {
    return resolveTimeoutMillis(DEFAULT_TIMEOUT_MS);
  }

  private static long resolveTimeoutMillis(long defaultTimeoutMs) {
    for (String prop : new String[] {TIMEOUT_PROP_CONNECTOR, TIMEOUT_PROP_ENGINE}) {
      final String val = System.getProperty(prop);
      if (val != null && !val.isBlank()) {
        try {
          final long parsed = Long.parseLong(val.trim());
          if (parsed > 0) {
            return parsed;
          }
        } catch (NumberFormatException ignored) {
          // fall through to default
        }
      }
    }
    return defaultTimeoutMs;
  }

  private static Object toJavaValue(Value value) {
    if (value == null || value.isNull()) {
      return null;
    }
    if (value.isBoolean()) {
      return value.asBoolean();
    }
    if (value.isString()) {
      return value.asString();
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
    if (value.hasArrayElements()) {
      final long size = value.getArraySize();
      final List<Object> list = new ArrayList<>((int) Math.min(size, Integer.MAX_VALUE));
      for (long i = 0; i < size; i++) {
        list.add(toJavaValue(value.getArrayElement(i)));
      }
      return list;
    }
    if (value.hasMembers()) {
      final Map<String, Object> map = new LinkedHashMap<>();
      for (String key : value.getMemberKeys()) {
        map.put(key, toJavaValue(value.getMember(key)));
      }
      return map;
    }
    return value.toString();
  }

  private static String toJson(Object value) {
    final StringBuilder sb = new StringBuilder();
    appendJson(sb, value);
    return sb.toString();
  }

  private static void appendJson(StringBuilder sb, Object value) {
    if (value == null) {
      sb.append("null");
    } else if (value instanceof Boolean || value instanceof Number) {
      if (value instanceof Double d && (d.isNaN() || d.isInfinite())) {
        sb.append("null");
      } else if (value instanceof Float f && (f.isNaN() || f.isInfinite())) {
        sb.append("null");
      } else {
        sb.append(value);
      }
    } else if (value instanceof CharSequence cs) {
      appendJsonString(sb, cs.toString());
    } else if (value instanceof Map<?, ?> map) {
      sb.append('{');
      boolean first = true;
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        if (!first) {
          sb.append(',');
        }
        first = false;
        appendJsonString(sb, String.valueOf(entry.getKey()));
        sb.append(':');
        appendJson(sb, entry.getValue());
      }
      sb.append('}');
    } else if (value instanceof Collection<?> col) {
      sb.append('[');
      boolean first = true;
      for (Object item : col) {
        if (!first) {
          sb.append(',');
        }
        first = false;
        appendJson(sb, item);
      }
      sb.append(']');
    } else if (value.getClass().isArray()) {
      final int len = Array.getLength(value);
      sb.append('[');
      for (int i = 0; i < len; i++) {
        if (i > 0) {
          sb.append(',');
        }
        appendJson(sb, Array.get(value, i));
      }
      sb.append(']');
    } else {
      appendJsonString(sb, value.toString());
    }
  }

  private static void appendJsonString(StringBuilder sb, String s) {
    sb.append('"');
    for (int i = 0; i < s.length(); i++) {
      final char c = s.charAt(i);
      switch (c) {
        case '"' -> sb.append("\\\"");
        case '\\' -> sb.append("\\\\");
        case '\b' -> sb.append("\\b");
        case '\f' -> sb.append("\\f");
        case '\n' -> sb.append("\\n");
        case '\r' -> sb.append("\\r");
        case '\t' -> sb.append("\\t");
        default -> {
          if (c < 0x20) {
            sb.append(String.format("\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
        }
      }
    }
    sb.append('"');
  }

  @FunctionalInterface
  private interface CheckedSupplier {
    Object get() throws Exception;
  }
}
