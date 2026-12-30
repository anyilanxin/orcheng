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
package com.anyilanxin.orcheng.cluster.config;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.PARTITION_SHARD_KEY;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

/**
 * {@link PartitionShardMeta} 与 {@link BusinessShardMetaUtils} 的 JSON wire 兼容性测试：
 * 验证存量 raft 持久元数据中的旧键名（sourceId / agentSourceIds）可正常反序列化，且写出仍保持旧键名。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class PartitionShardMetaTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void shouldDeserializeLegacyJsonKeysIntoRenamedComponents() {
    final String legacyJson = "{\"sourceId\":7,\"agentSourceIds\":[1,2,3]}";

    final PartitionShardMeta meta =
        BusinessShardMetaUtils.getShardMeta(Map.of(PARTITION_SHARD_KEY, legacyJson));

    assertThat(meta.shardId()).isEqualTo(7);
    assertThat(meta.proxiedShardIds()).containsExactlyInAnyOrder(1, 2, 3);
  }

  @Test
  void shouldSerializeUsingLegacyJsonKeysForWireCompatibility() {
    final PartitionShardMeta meta = new PartitionShardMeta(9, Set.of(4, 5));

    final String json = MAPPER.writeValueAsString(meta);

    assertThat(json).contains("\"sourceId\":9");
    assertThat(json).contains("\"agentSourceIds\"");
    assertThat(json).doesNotContain("\"shardId\"");
    assertThat(json).doesNotContain("\"proxiedShardIds\"");

    final PartitionShardMeta roundTrip = MAPPER.readValue(json, PartitionShardMeta.class);
    assertThat(roundTrip).isEqualTo(meta);
  }
}
