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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 隔离沙箱化的 Python（Jython）表达式（默认禁用，需显式开启；启用时实施多层沙箱加固，R2-P0-08）：
 *
 * <ul>
 *   <li>默认关闭：未设置 {@code orcheng.script.python.enabled=true} / {@code
 *       ORCHENG_SCRIPT_PYTHON_ENABLED=true} 时编译与求值均直接拒绝；
 *   <li>单遍词法扫描：按 Python 词法剥离注释与字符串字面量后校验禁止标识符/双下划线/反射调用及白名单外模块导入；
 *   <li>纯 JSON 原始值注入：变量经 JSON 往返转为纯 Python 基础类型（dict/list/str/number/bool/None），禁止暴露 Java
 *       宿主对象与反射入口；
 *   <li>隔离 {@link PySystemState}：清空 {@code path} 并将 {@code isolatedState.builtins} 锁定为受限内建表；
 *   <li>守护线程池超时中断：默认 5000ms（{@code orcheng.script.timeout-ms}）。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class PythonExpression extends ScriptAbstractExpression {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String PYTHON_DISABLED_MESSAGE =
      "Python (Jython) script execution is disabled by default for security. Enable explicitly via -D"
          + ScriptSandboxConfig.PYTHON_ENABLED_PROP
          + "=true or "
          + ScriptSandboxConfig.PYTHON_ENABLED_ENV
          + "=true";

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
          "hasattr",
          "callable",
          "globals",
          "locals",
          "vars",
          "dir",
          "type",
          "object",
          "super",
          "memoryview",
          "bytearray",
          "breakpoint",
          "help",
          "exit",
          "quit",
          "getClass",
          "forName",
          "getMethod",
          "getDeclaredMethod",
          "getMethods",
          "getDeclaredMethods",
          "getField",
          "getDeclaredField",
          "getFields",
          "getDeclaredFields",
          "getConstructor",
          "getDeclaredConstructor",
          "getConstructors",
          "getDeclaredConstructors",
          "getClassLoader",
          "loadClass",
          "newInstance",
          "invoke",
          "setAccessible",
          "getRuntime",
          "Class",
          "Runtime",
          "ProcessBuilder",
          "System",
          "Thread");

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
    if (!ScriptSandboxConfig.isPythonEnabled()) {
      failure = PYTHON_DISABLED_MESSAGE;
    } else {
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
    final String codeOnly = stripCommentsAndStringLiterals(source);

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
      if (id.contains("__") || FORBIDDEN_IDENTIFIERS.contains(id)) {
        throw new SecurityException("Forbidden Python identifier: " + id);
      }
      if (FORBIDDEN_ROOTS.contains(id)) {
        throw new SecurityException("Forbidden Python module/package reference: " + id);
      }
    }
  }

  /** 单遍词法扫描：按 Python 词法剥离 {@code #} 行注释、单/双引号单行字符串（遇未转义换行终止）及三引号字符串，避免正则顺序缺陷导致跨行注释引号绕过。 */
  static String stripCommentsAndStringLiterals(final String source) {
    final int len = source.length();
    final StringBuilder out = new StringBuilder(len);
    int i = 0;
    while (i < len) {
      final char c = source.charAt(i);
      if (c == '#') {
        out.append(' ');
        i++;
        while (i < len && source.charAt(i) != '\n') {
          i++;
        }
        continue;
      }
      if (c == '\'' || c == '"') {
        final boolean triple =
            i + 2 < len && source.charAt(i + 1) == c && source.charAt(i + 2) == c;
        out.append(' ');
        if (triple) {
          i += 3;
          while (i < len) {
            final char ch = source.charAt(i);
            if (ch == '\\' && i + 1 < len) {
              i += 2;
              continue;
            }
            if (ch == c && i + 2 < len && source.charAt(i + 1) == c && source.charAt(i + 2) == c) {
              i += 3;
              break;
            }
            i++;
          }
        } else {
          i++;
          while (i < len) {
            final char ch = source.charAt(i);
            if (ch == '\\' && i + 1 < len) {
              i += 2;
              continue;
            }
            if (ch == c) {
              i++;
              break;
            }
            if (ch == '\n' || ch == '\r') {
              out.append(ch);
              i++;
              break;
            }
            i++;
          }
        }
        continue;
      }
      out.append(c);
      i++;
    }
    return out.toString();
  }

  private static void validateAllowedModule(final String module) {
    final String root = module.contains(".") ? module.substring(0, module.indexOf('.')) : module;
    if (!ALLOWED_MODULES.contains(root)) {
      throw new SecurityException("Python module not allowed in sandbox: " + module);
    }
  }

  private static PyStringMap createRestrictedBuiltins(final PyObject safeImport) {
    final PyStringMap sourceBuiltins = (PyStringMap) PySystemState.getDefaultBuiltins();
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
    if (!ScriptSandboxConfig.isPythonEnabled()) {
      evaluationResult.setFailure(true);
      evaluationResult.setFailureMessage(PYTHON_DISABLED_MESSAGE);
      return evaluationResult;
    }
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
    final PyObject originalImport = PySystemState.getDefaultBuiltins().__finditem__("__import__");
    final PyStringMap restrictedBuiltins =
        createRestrictedBuiltins(createSafeImport(originalImport));
    // 锁定 PySystemState 内建表，防止通过运行态回退到未受限 __builtin__
    isolatedState.setBuiltins(restrictedBuiltins);
    final PyStringMap locals = new PyStringMap();
    locals.__setitem__("__builtins__", restrictedBuiltins);
    bindVariablesAsPurePython(locals, variables);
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

  /**
   * 经 JSON 往返将变量转换为纯 Python 原始值（dict/list/str/number/bool/None），彻底阻断向沙箱暴露 Java 宿主对象及 {@code
   * .getClass()} 反射逃逸路径（R2-P0-08）。
   */
  private static void bindVariablesAsPurePython(
      final PyStringMap locals, final Map<String, Object> variables) {
    if (variables == null || variables.isEmpty()) {
      return;
    }
    for (final String key : variables.keySet()) {
      if (key == null || key.contains("__") || FORBIDDEN_IDENTIFIERS.contains(key)) {
        throw new SecurityException("Disallowed Python variable name: " + key);
      }
    }
    final String json = JSON.writeValueAsString(variables);
    final JsonNode root = JSON.readTree(json);
    for (final Map.Entry<String, JsonNode> entry : root.properties()) {
      locals.__setitem__(entry.getKey(), toPurePyObject(entry.getValue()));
    }
  }

  private static PyObject toPurePyObject(final JsonNode node) {
    if (node == null || node.isNull()) {
      return Py.None;
    }
    if (node.isBoolean()) {
      return Py.newBoolean(node.booleanValue());
    }
    if (node.isIntegralNumber()) {
      if (node.canConvertToInt()) {
        return Py.newInteger(node.intValue());
      }
      if (node.canConvertToLong()) {
        return Py.newLong(node.longValue());
      }
      return Py.newLong(node.bigIntegerValue());
    }
    if (node.isFloatingPointNumber()) {
      return Py.newFloat(node.doubleValue());
    }
    if (node.isString()) {
      return Py.newStringOrUnicode(node.asString());
    }
    if (node.isArray()) {
      final PyList list = new PyList();
      for (final JsonNode elem : node) {
        list.append(toPurePyObject(elem));
      }
      return list;
    }
    if (node.isObject()) {
      final PyDictionary dict = new PyDictionary();
      for (final Map.Entry<String, JsonNode> entry : node.properties()) {
        dict.__setitem__(Py.newStringOrUnicode(entry.getKey()), toPurePyObject(entry.getValue()));
      }
      return dict;
    }
    return Py.newStringOrUnicode(node.asString());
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
