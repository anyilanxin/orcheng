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
package com.anyilanxin.orcheng.bpm.parse.bpmn.element;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.exception.BpmnParseException;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * 流程定义的运行时模型：持有全流程元素注册表（以元素 id 索引）与流程级配置。
 *
 * <p>注册表同时覆盖嵌套子流程中的元素与多实例活动体（多实例体与内部活动共用同一 id，查询时可按期望类型解包）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BpmnProcess extends BpmnContainer {
  private static final int FLAG_COMPENSATION = 1;
  private static final int FLAG_INCLUSIVE_GATEWAY = 1 << 1;
  private static final int FLAG_CONDITIONAL_EVENT = 1 << 2;

  /** 全流程元素注册表（id -> 元素），初始容量取常见流程规模减少扩容拷贝 */
  private final Map<String, BpmnFlowElement> flowElements = new HashMap<>(64);

  /** 延迟计算的静态能力位掩码（-1 表示未计算，新增元素时置回 -1）；供热路径 O(1) 短路补偿/包容网关/条件事件检查 */
  private volatile int featureFlags = -1;

  /** 历史数据存活时长（天），未声明为 null */
  private Integer historyTimeToLive;

  /** 历史数据存活时长的原始表达式，未声明为 null */
  private ScriptExpression historyTimeToLiveExpression;

  /** 是否可执行流程 */
  private boolean executable;

  /**
   * 以流程 id 构造流程定义（流程自身也登记进元素注册表）。
   *
   * @param id 流程 id
   */
  public BpmnProcess(final String id) {
    super(id);
    setElementType(BpmnElementType.PROCESS);
    flowElements.put(id, this);
  }

  /**
   * 登记流程元素（同 id 元素后写覆盖，用于多实例体替换内部活动等场景）。
   *
   * @param element 流程元素
   */
  public void addFlowElement(final BpmnFlowElement element) {
    flowElements.put(element.getId(), element);
    featureFlags = -1;
  }

  /** 流程模型是否包含补偿边界/补偿事件子流程/事务子流程（O(1) 缓存判定，供执行引擎跳过无谓 RocksDB 查询）。 */
  public boolean hasCompensation() {
    return (resolveFeatureFlags() & FLAG_COMPENSATION) != 0;
  }

  /** 流程模型是否包含包容网关（O(1) 缓存判定，供活动结束路径跳过无谓子活动前缀扫描）。 */
  public boolean hasInclusiveGateway() {
    return (resolveFeatureFlags() & FLAG_INCLUSIVE_GATEWAY) != 0;
  }

  /** 流程模型是否包含条件捕获事件（O(1) 缓存判定，供变量写入路径跳过无谓条件订阅前缀扫描）。 */
  public boolean hasConditionalEvent() {
    return (resolveFeatureFlags() & FLAG_CONDITIONAL_EVENT) != 0;
  }

  private int resolveFeatureFlags() {
    int flags = featureFlags;
    if (flags >= 0) {
      return flags;
    }
    flags = 0;
    for (final BpmnFlowElement element : flowElements.values()) {
      final BpmnElementType type = element.getElementType();
      if (type == BpmnElementType.INCLUSIVE_GATEWAY) {
        flags |= FLAG_INCLUSIVE_GATEWAY;
      } else if (type == BpmnElementType.TRANSACTION) {
        flags |= FLAG_COMPENSATION;
      }
      if (element instanceof final BpmnCatchEventElement catchEvent) {
        if (catchEvent.isCompensation()
            || catchEvent.getEventType() == BpmnEventType.COMPENSATION
            || catchEvent.isCancel()) {
          flags |= FLAG_COMPENSATION;
        }
        if (hasConditionalDefinition(catchEvent)) {
          flags |= FLAG_CONDITIONAL_EVENT;
        }
      }
      if (element instanceof final BpmnActivity activity) {
        for (final BpmnBoundaryEvent boundary : activity.getBoundaryEvents()) {
          if (boundary.isCompensation()
              || boundary.getEventType() == BpmnEventType.COMPENSATION
              || boundary.isCancel()) {
            flags |= FLAG_COMPENSATION;
          }
          if (hasConditionalDefinition(boundary)) {
            flags |= FLAG_CONDITIONAL_EVENT;
          }
        }
      }
      if (element instanceof final BpmnContainer container) {
        for (final BpmnContainer esp : container.getEventSubprocesses()) {
          for (final BpmnStartEvent start : esp.getStartEvents()) {
            if (start.isCompensation() || start.getEventType() == BpmnEventType.COMPENSATION) {
              flags |= FLAG_COMPENSATION;
            }
            if (hasConditionalDefinition(start)) {
              flags |= FLAG_CONDITIONAL_EVENT;
            }
          }
        }
      }
    }
    featureFlags = flags;
    return flags;
  }

  private static boolean hasConditionalDefinition(final BpmnCatchEventElement catchEvent) {
    if (catchEvent.isConditional() || catchEvent.getEventType() == BpmnEventType.CONDITIONAL) {
      return true;
    }
    for (final BpmnCatchEventDefinition def : catchEvent.getEventDefinitions()) {
      if (def.getEventType() == BpmnEventType.CONDITIONAL || def.getCondition() != null) {
        return true;
      }
    }
    return false;
  }

  /**
   * 按元素 id 与期望类型查询流程元素。
   *
   * <p>当命中多实例活动体而期望类型是内部活动类型时，自动解包为内部活动。
   *
   * @param id 元素 id
   * @param expectedClass 期望的元素类型
   * @param <T> 期望元素类型
   * @return 对应元素，不存在或类型不符时抛出 {@link BpmnParseException}
   */
  public <T extends BpmnFlowElement> T getElementById(
      final String id, final Class<T> expectedClass) {
    BpmnFlowElement element = flowElements.get(id);
    if (element == null) {
      throw new BpmnParseException("No element with id '" + id + "' found in process");
    }
    if (element instanceof final BpmnMultiInstanceBody multiInstanceBody
        && !BpmnMultiInstanceBody.class.isAssignableFrom(expectedClass)) {
      element = multiInstanceBody.getInnerActivity();
    }
    if (!expectedClass.isAssignableFrom(element.getClass())) {
      throw new BpmnParseException(
          String.format(
              "Element with id '%s' is of type '%s' but expected '%s'",
              id, expectedClass.getSimpleName(), element.getClass().getSimpleName()));
    }
    return expectedClass.cast(element);
  }

  /** 获取全部流程元素（含流程自身）。 */
  public Collection<BpmnFlowElement> getFlowElements() {
    return flowElements.values();
  }

  /** 获取历史数据存活时长（天），未声明时返回 null。 */
  public Integer getHistoryTimeToLive() {
    return historyTimeToLive;
  }

  /**
   * 设置历史数据存活时长。
   *
   * @param historyTimeToLive 存活时长（天）
   */
  public void setHistoryTimeToLive(final int historyTimeToLive) {
    this.historyTimeToLive = historyTimeToLive;
  }

  /** 获取历史数据存活时长原始表达式，未声明时返回 null。 */
  public ScriptExpression getHistoryTimeToLiveExpression() {
    return historyTimeToLiveExpression;
  }

  /**
   * 设置历史数据存活时长原始表达式。
   *
   * @param historyTimeToLiveExpression 存活时长表达式
   */
  public void setHistoryTimeToLiveExpression(final ScriptExpression historyTimeToLiveExpression) {
    this.historyTimeToLiveExpression = historyTimeToLiveExpression;
  }

  /** 是否可执行流程。 */
  public boolean isExecutable() {
    return executable;
  }

  /**
   * 设置是否可执行流程。
   *
   * @param executable 是否可执行
   */
  public void setExecutable(final boolean executable) {
    this.executable = executable;
  }
}
