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
package com.anyilanxin.orcheng.bpm.parse.dmn.transformation;

import com.anyilanxin.orcheng.bpm.model.xml.instance.ModelElementInstance;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.*;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * DMN 转换上下文：在分阶段转换器之间共享，缓存已转换的运行时元素、决策与业务知识注册表，并携带决策需求图与表达式语言等全局信息。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class TransformContext {
  private final Map<String, DmnBusinessKnowledge> businessKnowledgeMap = new HashMap<>();
  private final Map<String, DmnDecision> dmnDecisionMap = new HashMap<>();

  /** 按 XML 模型元素实例身份映射的运行时元素注册表（避免可选 id 缺失时的冲突） */
  private final Map<ModelElementInstance, DmnElement> modelElementMap = new IdentityHashMap<>();

  /** 已转换的通用运行时元素注册表（以 (ElementType, id) 复合键索引，仅收非空 id） */
  private final Map<ElementKey, DmnElement> elementMap = new HashMap<>();

  private DmnDecisionRequirementsGraphImpl requirementsGraph;

  /** 用于把 DMN 表达式编译为可执行脚本的表达式引擎 */
  private ScriptEngine expressionLanguage;

  /** Definitions 上声明的全局表达式语言 */
  private String language;

  /** 获取正在构建的决策需求图。 */
  public DmnDecisionRequirementsGraphImpl getRequirementsGraph() {
    return requirementsGraph;
  }

  /**
   * 设置决策需求图。
   *
   * @param requirementsGraph 决策需求图
   */
  public void setRequirementsGraph(final DmnDecisionRequirementsGraphImpl requirementsGraph) {
    this.requirementsGraph = requirementsGraph;
  }

  /**
   * 按源 XML 模型元素实例身份注册已转换的运行时元素；若元素携带非空 id 则同步写入按 (类型, id) 索引的注册表。
   *
   * @param source 源 XML 模型元素实例
   * @param element 已转换的运行时元素
   */
  public <T extends DmnElement> void addElement(
      final ModelElementInstance source, final T element) {
    if (source != null) {
      modelElementMap.put(source, element);
    }
    addElement(element);
  }

  /**
   * 按源 XML 模型元素实例身份获取已转换的运行时元素。
   *
   * @param source 源 XML 模型元素实例
   * @return 对应的运行时元素，不存在时返回 null
   */
  @SuppressWarnings("unchecked")
  public <T extends DmnElement> T getElement(final ModelElementInstance source) {
    return source == null ? null : (T) modelElementMap.get(source);
  }

  /**
   * 注册已转换的运行时元素（以 (ElementType, id) 为复合键；id 为 null 时跳过避免相互覆盖）。
   *
   * @param element 已转换的运行时元素
   */
  public <T extends DmnElement> void addElement(final T element) {
    final String key = element.getKey();
    if (key != null) {
      elementMap.put(new ElementKey(element.getType(), key), element);
    }
  }

  /**
   * 按元素类型与 id 获取已转换的运行时元素。
   *
   * @param elementType 元素类型
   * @param key 元素 id
   * @return 对应的运行时元素，不存在或 key 为 null 时返回 null
   */
  @SuppressWarnings("unchecked")
  public <T extends DmnElement> T getElement(final ElementType elementType, final String key) {
    if (key == null) {
      return null;
    }
    return (T) elementMap.get(new ElementKey(elementType, key));
  }

  private record ElementKey(ElementType type, String id) {}

  /**
   * 注册已转换的决策（以决策 key 为键）。
   *
   * @param decision 已转换的决策
   */
  public void addDecision(final DmnDecision decision) {
    dmnDecisionMap.put(decision.getKey(), decision);
  }

  /** 按决策 key 获取已转换的决策。 */
  public DmnDecision getDecision(final String key) {
    return dmnDecisionMap.get(key);
  }

  /** 获取全部已转换的决策。 */
  public List<DmnDecision> getDecisions() {
    return new ArrayList<>(dmnDecisionMap.values());
  }

  /**
   * 注册已转换的业务知识（以其 key 为键）。
   *
   * @param businessKnowledge 已转换的业务知识
   */
  public void addBusinessKnowledge(final DmnBusinessKnowledge businessKnowledge) {
    businessKnowledgeMap.put(businessKnowledge.getKey(), businessKnowledge);
  }

  /** 按业务知识 key 获取已转换的业务知识。 */
  public DmnBusinessKnowledge getBusinessKnowledge(final String key) {
    return businessKnowledgeMap.get(key);
  }

  /** 获取表达式编译引擎。 */
  public ScriptEngine getExpressionLanguage() {
    return expressionLanguage;
  }

  /**
   * 设置表达式编译引擎。
   *
   * @param expressionLanguage 表达式编译引擎
   */
  public void setExpressionLanguage(final ScriptEngine expressionLanguage) {
    this.expressionLanguage = expressionLanguage;
  }

  /**
   * 设置全局表达式语言（来自 Definitions 的声明）。
   *
   * @param language 全局表达式语言
   */
  public void setLanguage(final String language) {
    this.language = language;
  }

  /** 获取全局表达式语言。 */
  public String getLanguage() {
    return language;
  }
}
