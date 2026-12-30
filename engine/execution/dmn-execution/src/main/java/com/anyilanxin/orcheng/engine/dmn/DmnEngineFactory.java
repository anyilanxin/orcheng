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
package com.anyilanxin.orcheng.engine.dmn;

import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DefaultHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * DMN 引擎工厂。直接 {@code new DmnEngineFactory().build()} 或 {@code getInstance().build()} 创建独立工厂与引擎实例。
 */
public final class DmnEngineFactory {
  public static final int DEFAULT_MAX_DRG_DEPTH = 64;
  public static final int DEFAULT_MAX_EVALUATED_DECISIONS = 256;
  public static final int DEFAULT_MAX_MATCHED_RULES = 10_000;
  public static final int DEFAULT_MAX_TRACED_RULES = 200;

  private boolean returnBlankTableOutputAsNull = false;
  private int maxDrgDepth = DEFAULT_MAX_DRG_DEPTH;
  private int maxEvaluatedDecisions = DEFAULT_MAX_EVALUATED_DECISIONS;
  private int maxMatchedRules = DEFAULT_MAX_MATCHED_RULES;
  private int maxTracedRules = DEFAULT_MAX_TRACED_RULES;
  private ScriptEngine feelEngine;
  private DmnHitPolicyHandlerRegistry handlerRegistry;
  private MeterRegistry meterRegistry;

  public static DmnEngineFactory getInstance() {
    return new DmnEngineFactory();
  }

  public DmnEngineFactory returnBlankTableOutputAsNull(final boolean returnBlankTableOutputAsNull) {
    this.returnBlankTableOutputAsNull = returnBlankTableOutputAsNull;
    return this;
  }

  public DmnEngineFactory meterRegistry(final MeterRegistry meterRegistry) {
    this.meterRegistry = meterRegistry;
    return this;
  }

  public DmnEngineFactory feelEngine(final ScriptEngine feelEngine) {
    this.feelEngine = feelEngine;
    return this;
  }

  public DmnEngineFactory maxDrgDepth(final int maxDrgDepth) {
    if (maxDrgDepth <= 0) {
      throw new IllegalArgumentException("maxDrgDepth must be > 0");
    }
    this.maxDrgDepth = maxDrgDepth;
    return this;
  }

  public DmnEngineFactory maxEvaluatedDecisions(final int maxEvaluatedDecisions) {
    if (maxEvaluatedDecisions <= 0) {
      throw new IllegalArgumentException("maxEvaluatedDecisions must be > 0");
    }
    this.maxEvaluatedDecisions = maxEvaluatedDecisions;
    return this;
  }

  public DmnEngineFactory maxMatchedRules(final int maxMatchedRules) {
    if (maxMatchedRules <= 0) {
      throw new IllegalArgumentException("maxMatchedRules must be > 0");
    }
    this.maxMatchedRules = maxMatchedRules;
    return this;
  }

  public DmnEngineFactory maxTracedRules(final int maxTracedRules) {
    if (maxTracedRules <= 0) {
      throw new IllegalArgumentException("maxTracedRules must be > 0");
    }
    this.maxTracedRules = maxTracedRules;
    return this;
  }

  private void initFeelEngine() {
    if (feelEngine == null) {
      feelEngine = ScriptEngineFactory.createScriptEngine();
    }
  }

  private void initHitPolicyHandler() {
    if (handlerRegistry == null) {
      handlerRegistry = new DefaultHitPolicyHandlerRegistry();
    }
  }

  /** 创建并初始化 DMN 引擎。 */
  public DmnEngine build() {
    initFeelEngine();
    initHitPolicyHandler();
    return new DefaultDmnEngine(
        feelEngine,
        handlerRegistry,
        meterRegistry,
        returnBlankTableOutputAsNull,
        maxDrgDepth,
        maxEvaluatedDecisions,
        maxMatchedRules,
        maxTracedRules);
  }
}
