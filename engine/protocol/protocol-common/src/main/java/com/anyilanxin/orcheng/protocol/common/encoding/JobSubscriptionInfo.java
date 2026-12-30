/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.protocol.common.encoding;

import com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant;
import com.anyilanxin.orcheng.protocol.common.member.JobSubscriptionInfoDecoder;
import com.anyilanxin.orcheng.protocol.common.member.JobSubscriptionInfoEncoder;
import com.anyilanxin.orcheng.protocol.common.member.MessageHeaderDecoder;
import com.anyilanxin.orcheng.protocol.common.member.MessageHeaderEncoder;
import com.anyilanxin.orcheng.structpack.buffer.BufferReader;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * job 订阅信息实体：网关侧的 job 流订阅快照（generation 代次 + 按 jobType 聚合的稳定会话集合），一个实体一个属性键， 存放于网关成员属性（值为 Base64(SBE
 * 帧)，满足成员属性只能是字符串的约束）。
 *
 * <p>管理侧（网关）原地改实体后 {@link #writeIntoProperties(Properties)}，收集侧（broker）{@link
 * #fromProperties(Properties)}；实体只管把数据放进 properties——是否传播、何时传播由 SWIM 底层自行决定。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class JobSubscriptionInfo implements BufferReader, BufferWriter {
  /** 成员属性键（统一定义于 {@link ClusterCommonConstant}）。 */
  public static final String PROPERTY_NAME = ClusterCommonConstant.JOB_SUBSCRIPTION_INFO_PROPERTY;

  private static final Base64.Encoder BASE_64_ENCODER = Base64.getEncoder();
  private static final Base64.Decoder BASE_64_DECODER = Base64.getDecoder();

  private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
  private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();

  private long epoch;
  private long generation;
  private final List<Aggregate> aggregates = new ArrayList<>();

  /** 单个 jobType 的聚合注册。 */
  public static final class Aggregate {
    public String jobType = "";
    public final List<Session> sessions = new ArrayList<>();
  }

  /** 单条流会话：稳定会话 ID + 归属 worker + 处理超时 + 租户范围 + 期望水合变量。 */
  public static final class Session {
    public long sessionId;
    public String worker = "";
    public long timeoutMillis;
    public List<String> tenantIds = new ArrayList<>();
    public List<String> fetchVariables = new ArrayList<>();

    public Session() {}

    public Session(final long sessionId, final String worker, final long timeoutMillis) {
      this(sessionId, worker, timeoutMillis, List.of(), List.of());
    }

    public Session(
        final long sessionId,
        final String worker,
        final long timeoutMillis,
        final List<String> tenantIds,
        final List<String> fetchVariables) {
      this.sessionId = sessionId;
      this.worker = worker == null ? "" : worker;
      this.timeoutMillis = timeoutMillis;
      this.tenantIds = tenantIds == null ? new ArrayList<>() : new ArrayList<>(tenantIds);
      this.fetchVariables =
          fetchVariables == null ? new ArrayList<>() : new ArrayList<>(fetchVariables);
    }
  }

  public long getEpoch() {
    return epoch;
  }

  public JobSubscriptionInfo setEpoch(final long epoch) {
    this.epoch = epoch;
    return this;
  }

  public long getGeneration() {
    return generation;
  }

  public JobSubscriptionInfo setGeneration(final long generation) {
    this.generation = generation;
    return this;
  }

  public List<Aggregate> getAggregates() {
    return aggregates;
  }

  public JobSubscriptionInfo addAggregate(final Aggregate aggregate) {
    aggregates.add(aggregate);
    return this;
  }

  public JobSubscriptionInfo reset() {
    epoch = 0L;
    generation = 0L;
    aggregates.clear();
    return this;
  }

  /** 读取成员属性中的实体；缺属性或非法帧返回 {@code null}。 */
  public static JobSubscriptionInfo fromProperties(final Properties properties) {
    final String encoded = properties.getProperty(PROPERTY_NAME);
    if (encoded == null || encoded.isEmpty()) {
      return null;
    }
    try {
      final byte[] bytes = BASE_64_DECODER.decode(encoded);
      final JobSubscriptionInfo info = new JobSubscriptionInfo();
      info.wrap(new UnsafeBuffer(bytes), 0, bytes.length);
      return info;
    } catch (final RuntimeException e) {
      return null;
    }
  }

  public void writeIntoProperties(final Properties properties) {
    properties.setProperty(PROPERTY_NAME, BASE_64_ENCODER.encodeToString(encodeFrame()));
  }

  @Override
  public void wrap(final DirectBuffer buffer, int offset, final int length) {
    reset();
    headerDecoder.wrap(buffer, offset);
    offset += headerDecoder.encodedLength();
    final JobSubscriptionInfoDecoder bodyDecoder = new JobSubscriptionInfoDecoder();
    bodyDecoder.wrap(buffer, offset, headerDecoder.blockLength(), headerDecoder.version());
    epoch = bodyDecoder.epoch();
    generation = bodyDecoder.generation();

    final JobSubscriptionInfoDecoder.AggregatesDecoder aggregatesDecoder = bodyDecoder.aggregates();
    while (aggregatesDecoder.hasNext()) {
      aggregatesDecoder.next();
      final Aggregate aggregate = new Aggregate();
      final JobSubscriptionInfoDecoder.AggregatesDecoder.SessionsDecoder sessionsDecoder =
          aggregatesDecoder.sessions();
      while (sessionsDecoder.hasNext()) {
        sessionsDecoder.next();
        final long sessionId = sessionsDecoder.sessionId();
        final long timeoutMillis = sessionsDecoder.timeoutMillis();
        final List<String> tenantIds = new ArrayList<>();
        final var tenantsDecoder = sessionsDecoder.tenantIds();
        while (tenantsDecoder.hasNext()) {
          tenantsDecoder.next();
          tenantIds.add(tenantsDecoder.tenantId());
        }
        final List<String> fetchVariables = new ArrayList<>();
        final var variablesDecoder = sessionsDecoder.fetchVariables();
        while (variablesDecoder.hasNext()) {
          variablesDecoder.next();
          fetchVariables.add(variablesDecoder.variableName());
        }
        aggregate.sessions.add(
            new Session(
                sessionId, sessionsDecoder.worker(), timeoutMillis, tenantIds, fetchVariables));
      }
      aggregate.jobType = aggregatesDecoder.jobType();
      aggregates.add(aggregate);
    }
  }

  @Override
  public int getLength() {
    return encodeFrame().length;
  }

  @Override
  public void write(final MutableDirectBuffer buffer, final int offset) {
    buffer.putBytes(offset, encodeFrame());
  }

  /** 编码为自扩展缓冲后拷出（对齐 wire codec 的确定性写法，免手工长度预算）。 */
  private byte[] encodeFrame() {
    final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(256);
    final JobSubscriptionInfoEncoder encoder = new JobSubscriptionInfoEncoder();
    encoder.wrapAndApplyHeader(buffer, 0, headerEncoder);
    encoder.epoch(epoch).generation(generation);
    final JobSubscriptionInfoEncoder.AggregatesEncoder aggregatesEncoder =
        encoder.aggregatesCount(aggregates.size());
    for (final Aggregate aggregate : aggregates) {
      final JobSubscriptionInfoEncoder.AggregatesEncoder.SessionsEncoder sessionsEncoder =
          aggregatesEncoder.sessionsCount(aggregate.sessions.size());
      for (final Session session : aggregate.sessions) {
        sessionsEncoder.next().sessionId(session.sessionId).timeoutMillis(session.timeoutMillis);
        final var tenantsEncoder = sessionsEncoder.tenantIdsCount(session.tenantIds.size());
        for (final String tenantId : session.tenantIds) {
          tenantsEncoder.next().tenantId(tenantId);
        }
        final var variablesEncoder =
            sessionsEncoder.fetchVariablesCount(session.fetchVariables.size());
        for (final String variableName : session.fetchVariables) {
          variablesEncoder.next().variableName(variableName);
        }
        sessionsEncoder.worker(session.worker);
      }
      aggregatesEncoder.jobType(aggregate.jobType);
      aggregatesEncoder.next();
    }
    // encodedLength 为 body 长（相对消息体偏移），帧长需补上消息头
    final int frameLength = MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength();
    final byte[] bytes = new byte[frameLength];
    buffer.getBytes(0, bytes);
    return bytes;
  }
}
