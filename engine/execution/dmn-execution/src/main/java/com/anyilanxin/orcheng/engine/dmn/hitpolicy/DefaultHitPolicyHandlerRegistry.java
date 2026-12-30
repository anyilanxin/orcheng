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

package com.anyilanxin.orcheng.engine.dmn.hitpolicy;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler.*;
import java.util.EnumMap;
import java.util.Map;

public class DefaultHitPolicyHandlerRegistry implements DmnHitPolicyHandlerRegistry {
  protected final Map<HitPolicyType, DmnHitPolicyHandler> handlers =
      new EnumMap<>(HitPolicyType.class);

  public DefaultHitPolicyHandlerRegistry() {
    registerDefaultHandlers();
  }

  protected void registerDefaultHandlers() {
    register(new UniqueHitPolicyHandler());
    register(new FirstHitPolicyHandler());
    register(new PriorityHitPolicyHandler());
    register(new AnyHitPolicyHandler());
    register(new RuleOrderHitPolicyHandler());
    register(new OutputOrderHitPolicyHandler());
    register(new CollectHitPolicyHandler());
    register(new CollectCountHitPolicyHandler());
    register(new CollectSumHitPolicyHandler());
    register(new CollectMinHitPolicyHandler());
    register(new CollectMaxHitPolicyHandler());
  }

  private void register(final DmnHitPolicyHandler policyHandler) {
    handlers.put(policyHandler.getHitPolicy(), policyHandler);
  }

  @Override
  public DmnHitPolicyHandler getHandler(final HitPolicyType hitPolicy) {
    return hitPolicy == null ? null : handlers.get(hitPolicy);
  }

  @Override
  public DefaultHitPolicyHandlerRegistry addHandler(final DmnHitPolicyHandler hitPolicyHandler) {
    handlers.put(hitPolicyHandler.getHitPolicy(), hitPolicyHandler);
    return this;
  }
}
