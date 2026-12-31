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

import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 统一 Record 值基类：所有 Record 的 structpack 序列化基座。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@SuppressWarnings("rawtypes")
public class UnifiedRecordValue<T extends UnifiedRecordValue> extends UnpackedObject
    implements RecordValue {

  public UnifiedRecordValue(final int capacity) {
    super(capacity);
  }

  public UnifiedRecordValue() {}

  @Override
  @JsonIgnore
  public int getLength() {
    return super.getLength();
  }

  @Override
  @JsonIgnore
  public int getEncodedLength() {
    return super.getEncodedLength();
  }

  @Override
  @JsonIgnore
  public boolean isEmpty() {
    return super.isEmpty();
  }

  @Override
  public String toJson() {
    final StringBuilder sb = new StringBuilder();
    writeJSON(sb);
    return sb.toString();
  }

  /** 纯内存安全深度克隆（不走序列化/反序列化，100% 脱离源 buffer）。 */
  public T copy() {
    return copyTo(newRecord());
  }

  /**
   * 仅克隆并序列化为裸透传载体（零反序列化、不分配具体类型 Record）：
   * 适用于跨分区发送/延迟投递等下游只直接写出字节、不再按字段读取的场景。
   */
  public static UnifiedRecordValue<?> rawSnapshot(final UnifiedRecordValue<?> source) {
    final UnifiedRecordValue<?> bare = new UnifiedRecordValue<>();
    bare.wrapOwned(source.toSnapshotBytes());
    return bare;
  }

  protected T newRecord() {
    throw new IllegalArgumentException("未实现创建新对象");
  }
}
