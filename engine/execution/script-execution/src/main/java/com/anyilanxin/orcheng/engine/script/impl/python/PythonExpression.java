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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.python.core.CompileMode;
import org.python.core.Py;
import org.python.core.PyBoolean;
import org.python.core.PyCode;
import org.python.core.PyDictionary;
import org.python.core.PyException;
import org.python.core.PyFloat;
import org.python.core.PyInteger;
import org.python.core.PyList;
import org.python.core.PyLong;
import org.python.core.PyNone;
import org.python.core.PyObject;
import org.python.core.PySequenceList;
import org.python.core.PyString;
import org.python.core.PyStringMap;
import org.python.core.PySystemState;
import org.python.core.PyTuple;

/**
 * 隔离沙箱化的 Python（Jython）表达式（按 A2 决策保留启用，ENG-P0-29 / ENG-P0-30）：
 *
 * <ul>
 *   <li>无共享单例 {@code PyScriptEngine}：每次求值创建独立的 {@link PyStringMap} locals/globals 与空 {@code path} 的
 *       {@link PySystemState}；
 *   <li>静态语法校验：拦截危险双下划线属性逃逸、反射/动态执行内建及白名单外模块导入；
 *   <li>受限 {@code __builtins__}：仅暴露纯数据计算函数与白名单校验的 {@code __import__}；
 *   <li>守护线程池超时中断：默认 5000ms（{@code orcheng.script.timeout-ms}）。
 * </ul>
 *
 * <p><b>残余风险声明</b>：Jython 运行于同进程 JVM，线程中断无法强制抢占不含协作检查点的纯计算死循环；对完全不可信的多租户代码仍建议选用 GraalJS 或
 * QLExpress。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class PythonExpression extends ScriptAbstractExpression {
  private static final Set<String> ALLOWED_MODULES =
      Set.of(
          "math",
          "json",
          "re",
          "datetime",
          "decimal",
          "collections",
          "itertools",
          "functools",
          "string",
          "statistics",
          "fractions");

  private static final Set<String> FORBIDDEN_IDENTIFIERS =
      Set.of(
          "__subclasses__",
          "__bases__",
          "__base__",
          "__mro__",
          "__class__",
          "__globals__",
          "__builtins__",
          "__builtin__",
          "__code__",
          "__closure__",
          "__dict__",
          "__import__",
          "__loader__",
          "__spec__",
          "__init__",
          "__new__",
          "__getattribute__",
          "__getattr__",
          "__setattr__",
          "__delattr__",
          "__reduce__",
          "__reduce_ex__",
          "func_globals",
          "func_code",
          "func_closure",
          "func_defaults",
          "func_dict",
          "im_func",
          "im_self",
          "im_class",
          "gi_frame",
          "gi_code",
          "f_globals",
          "f_locals",
          "f_builtins",
          "f_back",
          "f_code",
          "tb_frame",
          "tb_next",
          "format",
          "format_map",
          "eval",
          "exec",
          "execfile",
          "compile",
          "open",
          "file",
          "input",
          "raw_input",
          "reload",
          "getattr",
          "setattr",
          "delattr",
          "globals",
          "locals",
          "vars",
          "dir",
          "type",
          "object",
          "breakpoint",
          "help",
          "exit",
          "quit");

  private static final Set<String> FORBIDDEN_ROOTS =
      Set.of(
          "os",
          "sys",
          "subprocess",
          "socket",
          "urllib",
          "urllib2",
          "http",
          "httplib",
          "io",
          "shutil",
          "pathlib",
          "ctypes",
          "pickle",
          "cPickle",
          "tempfile",
          "gc",
          "inspect",
          "java",
          "javax",
          "com",
          "org",
          "sun",
          "jdk",
          "jarray");

  private static final Set<String> SAFE_BUILTIN_NAMES =
      Set.of(
          "abs",
          "all",
          "any",
          "bool",
          "dict",
          "enumerate",
          "filter",
          "float",
          "frozenset",
          "int",
          "isinstance",
          "len",
          "list",
          "long",
          "map",
          "max",
          "min",
          "pow",
          "range",
          "reversed",
          "round",
          "set",
          "sorted",
          "str",
          "sum",
          "tuple",
          "unicode",
          "xrange",
          "zip",
          "True",
          "False",
          "None");

  private static final Pattern STRING_LITERAL_PATTERN =
      Pattern.compile(
          "(\"\"\"[\\s\\S]*?\"\"\"|'''[\\s\\S]*?'''|\"(?:\\\\.|[^\"\\\\])*\"|'(?:\\\\.|[^'\\\\])*')");
  private static final Pattern COMMENT_PATTERN = Pattern.compile("#[^\\n]*");
  private static final Pattern IMPORT_PATTERN =
      Pattern.compile(
          "\\b(?:import\\s+([A-Za-z0-9_.,\\s]+)|from\\s+([A-Za-z0-9_.]+)\\s+import\\b)");
  private static final Pattern IDENTIFIER_PATTERN =
      Pattern.compile("\\b([A-Za-z_][A-Za-z0-9_]*)\\b");

  private final String sourceText;
  private final PyCode compiled;
  private final CompileMode compileMode;
  private final String failureMessage;
  private final boolean isValid;

  public PythonExpression(final String expression) {
    this.sourceText = expression;
    PyCode code = null;
    CompileMode mode = CompileMode.eval;
    String failure = null;
    try {
      validateSafety(expression);
      try {
        code = Py.compile_flags(expression, "<expr>", CompileMode.eval, Py.getCompilerFlags());
        mode = CompileMode.eval;
      } catch (final PyException evalError) {
        code = Py.compile_flags(expression, "<expr>", CompileMode.exec, Py.getCompilerFlags());
        mode = CompileMode.exec;
      }
    } catch (final Exception e) {
      failure = e.getMessage();
      code = null;
    }
    this.compiled = code;
    this.compileMode = mode;
    this.failureMessage = failure;
    this.isValid = code != null;
  }

  private static void validateSafety(final String source) {
    if (source == null || source.isBlank()) {
      throw new IllegalArgumentException("Python expression must not be blank");
    }
    final String withoutStrings = STRING_LITERAL_PATTERN.matcher(source).replaceAll(" ");
    final String codeOnly = COMMENT_PATTERN.matcher(withoutStrings).replaceAll(" ");

    final Matcher importMatcher = IMPORT_PATTERN.matcher(codeOnly);
    while (importMatcher.find()) {
      final String importList = importMatcher.group(1);
      final String fromModule = importMatcher.group(2);
      if (importList != null) {
        for (final String raw : importList.split(",")) {
          final String module = raw.trim().split("\\s+")[0];
          validateAllowedModule(module);
        }
      }
      if (fromModule != null) {
        validateAllowedModule(fromModule.trim());
      }
    }

    final Matcher idMatcher = IDENTIFIER_PATTERN.matcher(codeOnly);
    while (idMatcher.find()) {
      final String id = idMatcher.group(1);
      if ((id.startsWith("__") && id.endsWith("__") && id.length() >= 4)
          || FORBIDDEN_IDENTIFIERS.contains(id)) {
        throw new SecurityException("Forbidden Python identifier: " + id);
      }
      if (FORBIDDEN_ROOTS.contains(id)) {
        throw new SecurityException("Forbidden Python module/package reference: " + id);
      }
    }
  }

  private static void validateAllowedModule(final String module) {
    final String root = module.contains(".") ? module.substring(0, module.indexOf('.')) : module;
    if (!ALLOWED_MODULES.contains(root)) {
      throw new SecurityException("Python module not allowed in sandbox: " + module);
    }
  }

  private static PyStringMap createRestrictedBuiltins(final PyObject safeImport) {
    final PyStringMap sourceBuiltins = (PyStringMap) Py.getSystemState().getBuiltins();
    final PyStringMap restricted = new PyStringMap();
    for (final String name : SAFE_BUILTIN_NAMES) {
      final PyObject item = sourceBuiltins.__finditem__(name);
      if (item != null) {
        restricted.__setitem__(name, item);
      }
    }
    restricted.__setitem__("__import__", safeImport);
    return restricted;
  }

  private static PyObject createSafeImport(final PyObject originalImport) {
    return new PyObject() {
      @Override
      public PyObject __call__(final PyObject[] args, final String[] keywords) {
        if (args.length == 0) {
          throw Py.ImportError("Empty module name");
        }
        final String name = args[0].asString();
        validateAllowedModule(name);
        return originalImport.__call__(args, keywords);
      }
    };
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
    return Language.PYTHON;
  }

  @Override
  protected EvaluationResult evaluate(final ScriptContext scriptContext) {
    final EvaluationResultImpl evaluationResult = new EvaluationResultImpl(sourceText);
    if (!isValid) {
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage(failureMessage);
      return evaluationResult;
    }

    final Map<String, Object> varsSnapshot =
        scriptContext != null && scriptContext.getVariable() != null
            ? new LinkedHashMap<>(scriptContext.getVariable())
            : Map.of();

    final long timeoutMs = ScriptSandboxConfig.timeoutMillis();
    final Future<Object> future =
        ScriptSandboxConfig.PYTHON_EXECUTOR.submit(() -> executeIsolated(varsSnapshot));
    try {
      final Object result = future.get(timeoutMs, TimeUnit.MILLISECONDS);
      evaluationResult.setFailure(false);
      evaluationResult.setResult(result);
    } catch (final TimeoutException e) {
      future.cancel(true);
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage("Python evaluation timed out after " + timeoutMs + " ms");
    } catch (final InterruptedException e) {
      future.cancel(true);
      Thread.currentThread().interrupt();
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage("Python evaluation interrupted");
    } catch (final ExecutionException e) {
      final Throwable cause = e.getCause() != null ? e.getCause() : e;
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage(cause.getMessage());
    }
    return evaluationResult;
  }

  private Object executeIsolated(final Map<String, Object> variables) {
    final PySystemState prevState = Py.getSystemState();
    final PySystemState isolatedState = new PySystemState();
    isolatedState.path.clear();
    final PyObject originalImport = prevState.getBuiltins().__finditem__("__import__");
    final PyStringMap restrictedBuiltins =
        createRestrictedBuiltins(createSafeImport(originalImport));
    final PyStringMap locals = new PyStringMap();
    locals.__setitem__("__builtins__", restrictedBuiltins);
    // 预注入常用白名单模块（如 DMN 中直接写 math.sqrt(x)）
    for (final Map.Entry<String, Object> entry : variables.entrySet()) {
      final String key = entry.getKey();
      if (key == null || FORBIDDEN_IDENTIFIERS.contains(key)) {
        throw new SecurityException("Disallowed Python variable name: " + key);
      }
      locals.__setitem__(key, Py.java2py(entry.getValue()));
    }
    Py.setSystemState(isolatedState);
    try {
      final PyObject raw = Py.runCode(compiled, locals, locals);
      if (compileMode == CompileMode.exec) {
        final PyObject explicitResult = locals.__finditem__("result");
        return explicitResult == null ? toJavaValue(raw) : toJavaValue(explicitResult);
      }
      return toJavaValue(raw);
    } finally {
      Py.setSystemState(prevState);
    }
  }

  private static Object toJavaValue(final PyObject obj) {
    if (obj == null || obj instanceof PyNone) {
      return null;
    }
    if (obj instanceof PyBoolean b) {
      return b.getBooleanValue();
    }
    if (obj instanceof PyInteger i) {
      return i.getValue();
    }
    if (obj instanceof PyLong l) {
      return l.getValue();
    }
    if (obj instanceof PyFloat f) {
      return f.getValue();
    }
    if (obj instanceof PyString s) {
      return s.getString();
    }
    if (obj instanceof PyList || obj instanceof PyTuple || obj instanceof PySequenceList) {
      final List<Object> list = new ArrayList<>();
      for (final PyObject item : obj.asIterable()) {
        list.add(toJavaValue(item));
      }
      return list;
    }
    if (obj instanceof PyDictionary dict) {
      final Map<String, Object> map = new LinkedHashMap<>();
      for (final PyObject key : dict.keys().asIterable()) {
        map.put(key.toString(), toJavaValue(dict.__finditem__(key)));
      }
      return map;
    }
    return Py.tojava(obj, Object.class);
  }
}
