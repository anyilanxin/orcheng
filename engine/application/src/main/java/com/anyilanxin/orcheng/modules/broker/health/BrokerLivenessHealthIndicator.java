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
package com.anyilanxin.orcheng.modules.broker.health;

import static com.anyilanxin.orcheng.modules.broker.health.BrokerHealthConfigurationInitializer.INDICATOR_BROKER_LIVENESS;

import com.anyilanxin.orcheng.broker.Broker;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.AvailabilityState;
import org.springframework.boot.availability.LivenessState;
import org.springframework.boot.health.application.LivenessStateHealthIndicator;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * 存活探针
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@Component(value = INDICATOR_BROKER_LIVENESS)
@Profile(value = {"broker", "restore"})
public final class BrokerLivenessHealthIndicator extends LivenessStateHealthIndicator {

  private final ObjectProvider<Broker> brokerProvider;

  @Autowired
  public BrokerLivenessHealthIndicator(
      final ApplicationAvailability availability, final ObjectProvider<Broker> brokerProvider) {
    super(availability);
    this.brokerProvider = brokerProvider;
  }

  @Override
  protected AvailabilityState getState(final ApplicationAvailability applicationAvailability) {
    if (applicationAvailability.getLivenessState() != LivenessState.CORRECT) {
      return LivenessState.BROKEN;
    }
    final Broker broker = brokerProvider.getIfAvailable();
    return broker != null && broker.isClosed() ? LivenessState.BROKEN : LivenessState.CORRECT;
  }
}
