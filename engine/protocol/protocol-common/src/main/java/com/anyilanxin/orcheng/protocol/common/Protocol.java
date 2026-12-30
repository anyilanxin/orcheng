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
package com.anyilanxin.orcheng.protocol.common;

import java.nio.ByteOrder;

/**
 * 协议常量：帧协议魔数与字节序定义。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class Protocol {

  public static final int PROTOCOL_VERSION = 6;

  /** 协议中多字节值编码所使用的字节序。必须与 SBE XML schema 中默认的字节序保持一致。 */
  public static final ByteOrder ENDIANNESS = ByteOrder.LITTLE_ENDIAN;

  /** 按约定，部署命令写入的目标分区 */
  public static final int DEPLOYMENT_PARTITION = 1;

  /** 首个分区的 id。分区 id 的范围为 (START_PARTITION_ID, START_PARTITION_ID + partitionCount) */
  public static final int START_PARTITION_ID = 1;

  /**
   * 分片 id 的位宽（业务数据 key 高位编码的发号空间标识）。
   *
   * <p>shardSpace = 2^64 - KEYSPACE
   */
  public static final int SHARD_BITS = 14;

  /**
   * 分片 id 的取值上限（2^14 = 16384 个理论值）。正键不变量把可用范围压到 0..8191（8192 个）—— 8192 及以上 的 id 左移后会置符号位产生负 long
   * 键，运行期不可用，校验侧以 8191 为界。
   */
  public static final long MAXIMUM_SHARDS = 1L << SHARD_BITS;

  /**
   * 每个分片定义一个键空间（keyspace）。要确定键空间大小，需要先计算 dispatcher 实现最多可写入的事件数。
   *
   * <p><b>如果我们变更或替换 dispatcher 实现，应检查当前定义的键空间大小是否仍然有效。</b>
   *
   * <p>计算方式如下：
   *
   * <p>每个 segment 可写入 2^32 字节，最多可有 2^32 个 segment，即可写入的总字节数为 2*32 * 2^32 =
   * 18446744073709551616。假设事件平均大小为 15_000 字节（由于变量等开销）， 可计算 dispatcher 最多可写入的事件数：`maximumEvents =
   * maximumBytes / eventAvgSize = 1229782938247303.5`。再计算达到该值所需的 2 的最小幂：log(2, 1229782938247303.5)。
   * 即需要一个 2^50 的键空间（与 {@link #KEY_BITS} 对齐），才能保证键的数量多于可能写入的事件数。
   */
  public static final int KEY_BITS = 50;

  private static final long KEY_MASK = (1L << KEY_BITS) - 1L;

  public static long encodeShardId(final int shardId, final long key) {
    return ((long) shardId << KEY_BITS) + key;
  }

  public static int decodeShardId(final long key) {
    return (int) (key >> KEY_BITS);
  }

  public static long decodeKey(final long key) {
    // 为了便于理解，计算过程为：key - ((long) shardId << KEY_BITS);

    // 为了效率，实际以位运算实现（掩码由 KEY_BITS 派生，避免位宽错配）
    return key & KEY_MASK;
  }
}
