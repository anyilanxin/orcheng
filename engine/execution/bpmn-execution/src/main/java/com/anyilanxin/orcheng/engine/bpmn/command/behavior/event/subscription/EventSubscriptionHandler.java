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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription;

import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.PreparedSubscription;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 捕获事件订阅策略接口（Strategy + 两阶段预检模板）：
 *
 * <p>{@link #prepare} 阶段仅执行动态表达式求值与校验，绝不发射任何日志事件；仅当全部待订阅定义通过校验后，由调用方统一执行发射闭包。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public interface EventSubscriptionHandler {

  /** 本策略是否处理给定事件定义。 */
  boolean supports(EventSubscriptionSpec spec);

  /** 第一阶段：求值校验并返回可延迟执行的发射闭包。 */
  Either<String, PreparedSubscription> prepare(
      EventSubscriptionContext context, EventSubscriptionSpec spec);
}
