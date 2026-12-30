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
package com.anyilanxin.orcheng.gateway.webapp.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.engine.query.business.distribution.DistributionWatermarkVo;
import com.anyilanxin.orcheng.engine.query.business.distribution.DistributionWatermarkVo.PartitionWatermarkRow;
import com.anyilanxin.orcheng.engine.query.business.message.MessageSubscriptionPageVo;
import com.anyilanxin.orcheng.engine.query.business.message.MessageSubscriptionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.signal.SignalSubscriptionPageVo;
import com.anyilanxin.orcheng.engine.query.business.signal.SignalSubscriptionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.timer.TimerPageVo;
import com.anyilanxin.orcheng.engine.query.business.timer.TimerQueryVo;
import com.anyilanxin.orcheng.gateway.webapp.service.WebappBusinessQueryService;
import com.anyilanxin.orcheng.protocol.common.LanguageType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@link WebappBusinessQueryController} 消息订阅 / 信号订阅 / 定时器三端点校验与路由测试。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class WebappBusinessQueryControllerTest {

  @Test
  void messageSubscriptionsShouldRouteStartToDeploymentPartitionAndValidateActivityPartition() {
    final RecordingQueryService service = new RecordingQueryService();
    final WebappBusinessQueryController controller = new WebappBusinessQueryController(service);

    final var startRes =
        controller
            .messageSubscriptions(true, null, 10L, 50, "msg-a", "k1", "proc-a", "t1", "zh-CN")
            .block();
    assertNotNull(startRes);
    assertTrue(startRes.success());
    assertEquals(Protocol.DEPLOYMENT_PARTITION, service.lastMessageQuery.partitionId());
    assertEquals(10L, service.lastMessageQuery.afterId());
    assertEquals(50, service.lastMessageQuery.limit());
    assertEquals("msg-a", service.lastMessageQuery.messageName());
    assertEquals("k1", service.lastMessageQuery.correlationKey());
    assertEquals("proc-a", service.lastMessageQuery.definitionKey());
    assertEquals("t1", service.lastMessageQuery.tenantId());
    assertEquals(LanguageType.ZH_CN, service.lastLanguage);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            controller
                .messageSubscriptions(false, null, 0L, 50, null, null, null, null, null)
                .block());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            controller
                .messageSubscriptions(false, 0, 0L, 50, null, null, null, null, null)
                .block());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            controller
                .messageSubscriptions(true, null, 0L, 50, null, null, null, null, "invalid-lang")
                .block());

    controller
        .messageSubscriptions(false, 3, 20L, 25, "msg-b", "k2", "proc-b", "t2", "en")
        .block();
    assertEquals(3, service.lastMessageQuery.partitionId());
    assertEquals(LanguageType.EN, service.lastLanguage);
  }

  @Test
  void signalSubscriptionsShouldRouteStartToDeploymentPartitionAndValidateActivityPartition() {
    final RecordingQueryService service = new RecordingQueryService();
    final WebappBusinessQueryController controller = new WebappBusinessQueryController(service);

    final var startRes =
        controller.signalSubscriptions(true, null, 0L, 50, "sig-a", "proc-a", "t1", "zh-TW").block();
    assertNotNull(startRes);
    assertTrue(startRes.success());
    assertEquals(Protocol.DEPLOYMENT_PARTITION, service.lastSignalQuery.partitionId());
    assertEquals("sig-a", service.lastSignalQuery.signalName());
    assertEquals("proc-a", service.lastSignalQuery.definitionKey());
    assertEquals("t1", service.lastSignalQuery.tenantId());
    assertEquals(LanguageType.ZH_TW, service.lastLanguage);

    assertThrows(
        IllegalArgumentException.class,
        () -> controller.signalSubscriptions(false, null, 0L, 50, null, null, null, null).block());
    assertThrows(
        IllegalArgumentException.class,
        () -> controller.signalSubscriptions(false, -2, 0L, 50, null, null, null, null).block());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            controller.signalSubscriptions(true, null, 0L, 50, null, null, null, "bad-lang").block());

    controller.signalSubscriptions(false, 4, 9L, 30, "sig-b", "proc-b", "t2", null).block();
    assertEquals(4, service.lastSignalQuery.partitionId());
    assertEquals(LanguageType.UNSET, service.lastLanguage);
  }

  @Test
  void timersShouldRequirePositivePartitionForBothTabsAndForwardFilters() {
    final RecordingQueryService service = new RecordingQueryService();
    final WebappBusinessQueryController controller = new WebappBusinessQueryController(service);

    assertThrows(
        IllegalArgumentException.class,
        () -> controller.timers(null, true, 0L, 50, null, null, null, null, null, null).block());
    assertThrows(
        IllegalArgumentException.class,
        () -> controller.timers(0, true, 0L, 50, null, null, null, null, null, null).block());
    assertThrows(
        IllegalArgumentException.class,
        () -> controller.timers(null, false, 0L, 50, null, null, null, null, null, null).block());
    assertThrows(
        IllegalArgumentException.class,
        () -> controller.timers(-1, false, 0L, 50, null, null, null, null, null, null).block());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            controller
                .timers(2, true, 0L, 50, null, null, null, null, null, "unknown-lang")
                .block());

    final var res =
        controller
            .timers(
                2, false, 15L, 40, "CREATED", "CYCLE", "BOUNDARY_EVENT", "proc-a", "t1", "zh-CN")
            .block();
    assertNotNull(res);
    assertTrue(res.success());
    assertEquals(2, service.lastTimerQuery.partitionId());
    assertEquals(false, service.lastTimerQuery.startEvent());
    assertEquals(15L, service.lastTimerQuery.afterId());
    assertEquals(40, service.lastTimerQuery.limit());
    assertEquals("CREATED", service.lastTimerQuery.state());
    assertEquals("CYCLE", service.lastTimerQuery.timerType());
    assertEquals("BOUNDARY_EVENT", service.lastTimerQuery.elementType());
    assertEquals("proc-a", service.lastTimerQuery.definitionKey());
    assertEquals("t1", service.lastTimerQuery.tenantId());
    assertEquals(LanguageType.ZH_CN, service.lastLanguage);
  }

  @Test
  void distributionWatermarksShouldForwardLanguageAndReturnVo() {
    final RecordingQueryService service = new RecordingQueryService();
    final WebappBusinessQueryController controller = new WebappBusinessQueryController(service);

    final var res = controller.distributionWatermarks("zh-CN").block();
    assertNotNull(res);
    assertTrue(res.success());
    assertEquals(LanguageType.ZH_CN, service.lastLanguage);
    assertEquals(8L, res.data().latestDistSeq());
    assertEquals(2, res.data().partitions().size());

    assertThrows(
        IllegalArgumentException.class,
        () -> controller.distributionWatermarks("invalid-lang").block());
  }

  private static final class RecordingQueryService extends WebappBusinessQueryService {
    private MessageSubscriptionQueryVo lastMessageQuery;
    private SignalSubscriptionQueryVo lastSignalQuery;
    private TimerQueryVo lastTimerQuery;
    private LanguageType lastLanguage;

    RecordingQueryService() {
      super(null, null, null);
    }

    @Override
    public reactor.core.publisher.Mono<MessageSubscriptionPageVo> messageSubscriptions(
        final MessageSubscriptionQueryVo query, final LanguageType language) {
      this.lastMessageQuery = query;
      this.lastLanguage = language;
      return reactor.core.publisher.Mono.just(new MessageSubscriptionPageVo(List.of(), null));
    }

    @Override
    public reactor.core.publisher.Mono<SignalSubscriptionPageVo> signalSubscriptions(
        final SignalSubscriptionQueryVo query, final LanguageType language) {
      this.lastSignalQuery = query;
      this.lastLanguage = language;
      return reactor.core.publisher.Mono.just(new SignalSubscriptionPageVo(List.of(), null));
    }

    @Override
    public reactor.core.publisher.Mono<TimerPageVo> timers(
        final TimerQueryVo query, final LanguageType language) {
      this.lastTimerQuery = query;
      this.lastLanguage = language;
      return reactor.core.publisher.Mono.just(new TimerPageVo(List.of(), null));
    }

    @Override
    public reactor.core.publisher.Mono<DistributionWatermarkVo> distributionWatermarks(
        final LanguageType language) {
      this.lastLanguage = language;
      return reactor.core.publisher.Mono.just(
          new DistributionWatermarkVo(
              8L,
              List.of(
                  new PartitionWatermarkRow(1, 8L, false, 0, -1L),
                  new PartitionWatermarkRow(2, 6L, false, 2, 7L))));
    }
  }
}
