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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.structpack.value;

import com.anyilanxin.orcheng.structpack.PackerReader;
import com.anyilanxin.orcheng.structpack.PackerWriter;
import com.anyilanxin.orcheng.structpack.StructPackException;
import com.anyilanxin.orcheng.structpack.buffer.BufferGuard;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import com.anyilanxin.orcheng.structpack.property.BaseProperty;
import com.anyilanxin.orcheng.structpack.property.UndeclaredProperty;
import java.util.ArrayList;
import java.util.List;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 对象值（嵌套对象容器），也是所有 Record/Entity 的基类载体。
 *
 * <p>wire 格式（structpack v1，key-id 紧凑自界定帧，兼顾最小帧体积、顺序缓存友好与规范头快路径）：
 *
 * <pre>
 * Record := MAGIC(0x4B 0x50) VER(0x01)
 *           FIELD_COUNT varint
 *           [FIELD_ID varint 严格升序 ...]        // id 定义于 Property 构造首参, 1B/字段
 *           [VALUE_LEN varint VALUE]*             // 值自界定: 已知按类型解析, 未知按长度跳过
 *           UNDECLARED_COUNT varint
 *           { KEY_LEN varint KEY bytes 带 tag VALUE }*
 * </pre>
 *
 * <p>核心所有权与零拷贝安全原语：
 *
 * <ul>
 *   <li>{@link #toSnapshotBytes()} / {@link #toSnapshotWriter()}：克隆并序列化为独立字节快照（用于直接提交 Raft / 应答写出，
 *       免去中间 Record 分配与二次编解码）；
 *   <li>{@link #detach()}：就地脱离外部复用 buffer（单块紧凑私有 {@code byte[]} 重绑定，避免后续复用静默覆盖）；
 *   <li>{@link #validateFrame(DirectBuffer, int, int)}：零分配帧结构校验（供 Broker 入口免反序列化透传使用）。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class ObjectValue extends BaseValue {

  public static final int MAGIC_1 = 0x4B;
  public static final int MAGIC_2 = 0x50;
  public static final int WIRE_VERSION = 0x01;

  private static final int[] NO_IDS = new int[0];
  private static final byte[] NO_BYTES = new byte[0];

  @SuppressWarnings("rawtypes")
  private static final BaseProperty[] NO_PROPS = new BaseProperty[0];

  private final List<BaseProperty<? extends BaseValue>> declaredProperties;
  private final List<UndeclaredProperty> undeclaredProperties = new ArrayList<>();
  private final List<UndeclaredProperty> recycledProperties = new ArrayList<>();

  private int[] ids = NO_IDS;

  @SuppressWarnings("unchecked")
  private BaseProperty<? extends BaseValue>[] declaredArray = NO_PROPS;

  @SuppressWarnings("unchecked")
  private BaseProperty<? extends BaseValue>[] sortedProps = NO_PROPS;

  @SuppressWarnings("unchecked")
  private BaseProperty<? extends BaseValue>[] requiredProps = NO_PROPS;

  private byte[] canonicalHeader = NO_BYTES;
  private int[] sortedById = NO_IDS;
  private int[] slotById = NO_IDS;
  private int[] readIds = NO_IDS;
  private boolean layoutFrozen;

  /** 纯容器模式（零声明槽位，如泛型 {@code UnifiedRecordValue} 载体）下保留的完整 structpack 帧（自有拷贝）。 */
  private byte[] passthroughFrame;

  /** 测试期零拷贝代数守卫（生产默认关闭，JIT 零开销）。 */
  private BufferGuard.EpochTracker sourceEpochTracker;

  private long sourceEpoch;

  public ObjectValue(final int initialCapacity) {
    if (initialCapacity < 0) {
      throw new IllegalArgumentException("非法初始容量: " + initialCapacity);
    }
    declaredProperties = new ArrayList<>(initialCapacity);
  }

  public ObjectValue() {
    declaredProperties = new ArrayList<>();
  }

  /**
   * 声明一个字段槽位。id 从 {@link BaseProperty#getId()} 读取（构造首参定义）。
   *
   * <p>新增字段无需任何仪式——构建任务自动向初始化器分配 id。
   */
  public ObjectValue declareProperty(final BaseProperty<? extends BaseValue> prop) {
    final int id = prop.getId();
    if (id < 1 || id > 127) {
      throw new StructPackException(
          prop.getKey(), "字段 id 非法（必须 1..127, 单字节 varint 保持 id 块规范形态）: " + id);
    }
    for (int i = 0; i < declaredProperties.size(); i++) {
      final BaseProperty<? extends BaseValue> existing = declaredProperties.get(i);
      if (ids[i] == id) {
        throw new StructPackException(
            prop.getKey(), "字段 id 重复: " + id + " 已被 '" + existing.getKey() + "' 占用（id 严禁重复）");
      }
      if (existing.getKey().equals(prop.getKey())) {
        throw new StructPackException(
            prop.getKey(), "同一实体内 key 严禁重复, 与字段 '" + existing.getKey() + "' 冲突");
      }
    }
    final int count = declaredProperties.size();
    declaredProperties.add(prop);
    ids = grow(ids, count);
    ids[count] = id;
    layoutFrozen = false;
    return this;
  }

  private static int[] grow(final int[] array, final int requiredIndex) {
    if (requiredIndex < array.length) {
      return array;
    }
    final int newLength = Math.max(requiredIndex + 1, Math.max(4, array.length * 2));
    final int[] grown = new int[newLength];
    System.arraycopy(array, 0, grown, 0, array.length);
    return grown;
  }

  /** 仅反映结构容器是否无任何声明/未声明属性及透传帧，不可用于判断业务子 Record 是否未赋值。 */
  public boolean isEmpty() {
    return declaredProperties.isEmpty()
        && undeclaredProperties.isEmpty()
        && passthroughFrame == null;
  }

  public int undeclaredCount() {
    return undeclaredProperties.size();
  }

  public UndeclaredProperty getUndeclaredProperty(final int index) {
    return undeclaredProperties.get(index);
  }

  /** 复用复位：declared 槽位清标志，未声明条目归还池 */
  @Override
  public void reset() {
    passthroughFrame = null;
    sourceEpochTracker = null;
    sourceEpoch = 0L;
    if (layoutFrozen) {
      final BaseProperty<? extends BaseValue>[] props = declaredArray;
      for (int i = 0, len = props.length; i < len; i++) {
        props[i].reset();
      }
    } else {
      for (int i = 0, len = declaredProperties.size(); i < len; i++) {
        declaredProperties.get(i).reset();
      }
    }
    if (!undeclaredProperties.isEmpty()) {
      for (int i = undeclaredProperties.size() - 1; i >= 0; --i) {
        final UndeclaredProperty undeclaredProperty = undeclaredProperties.remove(i);
        undeclaredProperty.reset();
        recycledProperties.add(undeclaredProperty);
      }
    }
  }

  private UndeclaredProperty newUndeclaredProperty() {
    final int recycledSize = recycledProperties.size();
    return recycledSize > 0
        ? recycledProperties.remove(recycledSize - 1)
        : new UndeclaredProperty();
  }

  // ===== 布局: id 升序规范写出序 =====

  @SuppressWarnings("unchecked")
  private void ensureLayout() {
    if (layoutFrozen) {
      return;
    }
    final int count = declaredProperties.size();
    if (count == 0) {
      declaredArray = NO_PROPS;
      sortedProps = NO_PROPS;
      requiredProps = NO_PROPS;
      canonicalHeader = new byte[] {(byte) MAGIC_1, (byte) MAGIC_2, (byte) WIRE_VERSION, 0};
      sortedById = NO_IDS;
      slotById = NO_IDS;
      layoutFrozen = true;
      return;
    }
    final BaseProperty<? extends BaseValue>[] array = new BaseProperty[count];
    int reqCount = 0;
    for (int i = 0; i < count; i++) {
      final BaseProperty<? extends BaseValue> prop = declaredProperties.get(i);
      array[i] = prop;
      if (!prop.isOptional()) {
        reqCount++;
      }
    }
    declaredArray = array;
    if (reqCount == 0) {
      requiredProps = NO_PROPS;
    } else {
      final BaseProperty<? extends BaseValue>[] req = new BaseProperty[reqCount];
      int idx = 0;
      for (int i = 0; i < count; i++) {
        if (!array[i].isOptional()) {
          req[idx++] = array[i];
        }
      }
      requiredProps = req;
    }
    sortedById = new int[count];
    for (int i = 0; i < count; i++) {
      sortedById[i] = i;
    }
    for (int i = 1; i < count; i++) {
      final int slot = sortedById[i];
      final int id = ids[slot];
      int j = i - 1;
      while (j >= 0 && ids[sortedById[j]] > id) {
        sortedById[j + 1] = sortedById[j];
        j--;
      }
      sortedById[j + 1] = slot;
    }

    final BaseProperty<? extends BaseValue>[] sorted = new BaseProperty[count];
    final int countVarIntLen = PackerWriter.varIntLength(count);
    final byte[] header = new byte[3 + countVarIntLen + count];
    header[0] = (byte) MAGIC_1;
    header[1] = (byte) MAGIC_2;
    header[2] = (byte) WIRE_VERSION;
    int hPos = 3;
    int c = count;
    while ((c & ~0x7F) != 0) {
      header[hPos++] = (byte) ((c & 0x7F) | 0x80);
      c >>>= 7;
    }
    header[hPos++] = (byte) c;
    for (int i = 0; i < count; i++) {
      final int slot = sortedById[i];
      sorted[i] = array[slot];
      header[hPos++] = (byte) ids[slot];
    }
    sortedProps = sorted;
    canonicalHeader = header;

    int maxId = 0;
    for (final int id : ids) {
      maxId = Math.max(maxId, id);
    }
    slotById = new int[maxId + 1];
    for (int i = 0; i < count; i++) {
      final int slot = slotById[ids[i]];
      if (slot != 0) {
        throw new StructPackException("字段 id " + ids[i] + " 被多个槽位占用（id 严禁重复）");
      }
      slotById[ids[i]] = i + 1;
    }
    layoutFrozen = true;
  }

  // ===== 读 =====

  @Override
  public void read(final PackerReader reader) {
    reset();
    if (declaredProperties.isEmpty()) {
      readPassthroughFrame(reader);
      return;
    }
    ensureLayout();

    // 同版本规范帧快速路径：一次比对 magic+ver+count+升序 id 块，省去全部 id varint 解码与 slotById 查表
    if (reader.matchesAndAdvance(canonicalHeader)) {
      final BaseProperty<? extends BaseValue>[] props = sortedProps;
      for (int i = 0, len = props.length; i < len; i++) {
        final int length = reader.readBoundedVarInt("字段值长度");
        final int valueStart = reader.getOffset();
        props[i].read(reader);
        final int consumed = reader.getOffset() - valueStart;
        if (consumed != length) {
          throw new StructPackException(
              getClass().getSimpleName()
                  + ": 字段 id "
                  + props[i].getId()
                  + " 长度前缀 "
                  + length
                  + " 与实际消费 "
                  + consumed
                  + " 字节不一致 —— 数据损坏");
        }
      }
      final int undeclaredCount = reader.readBoundedVarInt("未声明字段数");
      for (int i = 0; i < undeclaredCount; i++) {
        final UndeclaredProperty prop = newUndeclaredProperty();
        prop.read(reader);
        undeclaredProperties.add(prop);
      }
      return;
    }

    final int magic1 = reader.readByte();
    final int magic2 = reader.readByte();
    if (magic1 != MAGIC_1 || magic2 != MAGIC_2) {
      throw new StructPackException(
          "非法 structpack 数据: magic=0x"
              + Integer.toHexString(magic1)
              + Integer.toHexString(magic2));
    }
    final int version = reader.readByte();
    if (version != WIRE_VERSION) {
      throw new StructPackException("不支持的 structpack 版本: " + version);
    }

    final int fieldCount = reader.readBoundedVarInt("字段数");
    if (readIds.length < fieldCount) {
      readIds = new int[Math.max(fieldCount, readIds.length * 2)];
    }
    int previousId = 0;
    for (int i = 0; i < fieldCount; i++) {
      final long rawId = reader.readVarInt();
      if (rawId <= previousId || rawId > Integer.MAX_VALUE) {
        throw new StructPackException(
            getClass().getSimpleName()
                + ": 字段 id 必须严格升序且为有效正整数, 实际 "
                + previousId
                + " 后出现 "
                + rawId
                + " —— 数据损坏或非规范写出");
      }
      final int id = (int) rawId;
      readIds[i] = id;
      previousId = id;
    }
    final BaseProperty<? extends BaseValue>[] props = declaredArray;
    for (int i = 0; i < fieldCount; i++) {
      final int id = readIds[i];
      final int slot = id < slotById.length ? slotById[id] : 0;
      final int length = reader.readBoundedVarInt("字段值长度");
      if (slot > 0) {
        final int valueStart = reader.getOffset();
        props[slot - 1].read(reader);
        final int consumed = reader.getOffset() - valueStart;
        if (consumed != length) {
          throw new StructPackException(
              getClass().getSimpleName()
                  + ": 字段 id "
                  + id
                  + " 长度前缀 "
                  + length
                  + " 与实际消费 "
                  + consumed
                  + " 字节不一致 —— 数据损坏");
        }
      } else {
        reader.skipBytes(length);
      }
    }

    final int undeclaredCount = reader.readBoundedVarInt("未声明字段数");
    for (int i = 0; i < undeclaredCount; i++) {
      final UndeclaredProperty prop = newUndeclaredProperty();
      prop.read(reader);
      undeclaredProperties.add(prop);
    }

    final BaseProperty<? extends BaseValue>[] req = requiredProps;
    for (int i = 0, len = req.length; i < len; i++) {
      if (!req[i].hasValue()) {
        throw new StructPackException(String.format("属性 '%s' 没有有效值", req[i].getKey()));
      }
    }
  }

  /**
   * 零分配帧结构校验（供 Broker 命令入口免反序列化透传使用）：
   * 走查校验 magic / 版本 / 字段数 / 严格升序 id / 自界定值长度 / 可选 undeclared 段，并要求恰好消费完 {@code length} 字节。
   */
  public static void validateFrame(
      final DirectBuffer buffer, final int offset, final int length) {
    validateFrame(buffer, offset, length, new PackerReader());
  }

  /** 复用调用方 {@link PackerReader} 的零分配帧结构校验（稳态零对象分配）。 */
  public static void validateFrame(
      final DirectBuffer buffer,
      final int offset,
      final int length,
      final PackerReader reader) {
    if (offset < 0 || length < 0 || offset + length > buffer.capacity()) {
      throw new StructPackException(
          "buffer 越界: offset=" + offset + ", length=" + length + ", capacity=" + buffer.capacity());
    }
    reader.wrap(buffer, offset, length);
    final int magic1 = reader.readByte();
    final int magic2 = reader.readByte();
    if (magic1 != MAGIC_1 || magic2 != MAGIC_2) {
      throw new StructPackException(
          "非法 structpack 数据: magic=0x"
              + Integer.toHexString(magic1)
              + Integer.toHexString(magic2));
    }
    final int version = reader.readByte();
    if (version != WIRE_VERSION) {
      throw new StructPackException("不支持的 structpack 版本: " + version);
    }
    final int fieldCount = reader.readBoundedVarInt("字段数");
    int previousId = 0;
    for (int i = 0; i < fieldCount; i++) {
      final long rawId = reader.readVarInt();
      if (rawId <= previousId || rawId > Integer.MAX_VALUE) {
        throw new StructPackException(
            "字段 id 必须严格升序且为有效正整数, 实际 " + previousId + " 后出现 " + rawId + " —— 数据损坏或非规范写出");
      }
      previousId = (int) rawId;
    }
    for (int i = 0; i < fieldCount; i++) {
      reader.skipBytes(reader.readBoundedVarInt("字段值长度"));
    }
    final int undeclaredCount = reader.readBoundedVarInt("未声明字段数");
    for (int i = 0; i < undeclaredCount; i++) {
      reader.skipBytes(reader.readBoundedVarInt("未声明字段 key 长度"));
      reader.skipTyped();
    }
    if (reader.remaining() != 0) {
      throw new StructPackException(
          "structpack 帧长与预期不一致: 帧结束于 " + (reader.getOffset() - offset) + ", 传入长度 " + length);
    }
  }

  /** 纯容器透传读：走查校验帧结构后整帧自有拷贝保留。 */
  private void readPassthroughFrame(final PackerReader reader) {
    reset();
    final int start = reader.getOffset();
    final int magic1 = reader.readByte();
    final int magic2 = reader.readByte();
    if (magic1 != MAGIC_1 || magic2 != MAGIC_2) {
      throw new StructPackException(
          "非法 structpack 数据: magic=0x"
              + Integer.toHexString(magic1)
              + Integer.toHexString(magic2));
    }
    final int version = reader.readByte();
    if (version != WIRE_VERSION) {
      throw new StructPackException("不支持的 structpack 版本: " + version);
    }
    final int fieldCount = reader.readBoundedVarInt("字段数");
    int previousId = 0;
    for (int i = 0; i < fieldCount; i++) {
      final long rawId = reader.readVarInt();
      if (rawId <= previousId || rawId > Integer.MAX_VALUE) {
        throw new StructPackException(
            getClass().getSimpleName()
                + ": 字段 id 必须严格升序且为有效正整数, 实际 "
                + previousId
                + " 后出现 "
                + rawId
                + " —— 数据损坏或非规范写出");
      }
      previousId = (int) rawId;
    }
    for (int i = 0; i < fieldCount; i++) {
      reader.skipBytes(reader.readBoundedVarInt("字段值长度"));
    }
    final int undeclaredCount = reader.readBoundedVarInt("未声明字段数");
    for (int i = 0; i < undeclaredCount; i++) {
      final UndeclaredProperty prop = newUndeclaredProperty();
      prop.read(reader);
      undeclaredProperties.add(prop);
    }
    if (fieldCount == 0 && undeclaredCount == 0) {
      return;
    }
    final int length = reader.getOffset() - start;
    passthroughFrame = new byte[length];
    reader.getBuffer().getBytes(start, passthroughFrame, 0, length);
  }

  // ===== 写 =====

  @Override
  public int getEncodedLength() {
    verifySourceEpoch();
    if (passthroughFrame != null) {
      return passthroughFrame.length;
    }
    ensureLayout();
    ensureWritable();
    final BaseProperty<? extends BaseValue>[] props = sortedProps;
    int length = canonicalHeader.length;
    for (int i = 0, len = props.length; i < len; i++) {
      final int valueLength = props[i].valueEncodedLength();
      length += (valueLength < 128 ? 1 : PackerWriter.varIntLength(valueLength)) + valueLength;
    }
    final int undeclaredSize = undeclaredProperties.size();
    if (undeclaredSize == 0) {
      return length + 1;
    }
    length += PackerWriter.varIntLength(undeclaredSize);
    for (int i = 0; i < undeclaredSize; i++) {
      length += undeclaredProperties.get(i).getEncodedLength();
    }
    return length;
  }

  @Override
  public void write(final PackerWriter writer) {
    verifySourceEpoch();
    if (passthroughFrame != null) {
      writer.writeBytes(passthroughFrame, 0, passthroughFrame.length);
      return;
    }
    ensureLayout();
    ensureWritable();
    final BaseProperty<? extends BaseValue>[] props = sortedProps;
    writer.writeBytes(canonicalHeader, 0, canonicalHeader.length);
    for (int i = 0, len = props.length; i < len; i++) {
      final int prefixOffset = writer.getOffset();
      writer.advance(1);
      props[i].writeValue(writer);
      final int valueLength = writer.getOffset() - prefixOffset - 1;
      if (valueLength < 128) {
        writer.patchByte(prefixOffset, valueLength);
      } else {
        final int prefixLength = PackerWriter.varIntLength(valueLength);
        writer.shiftRight(prefixOffset + 1, valueLength, prefixLength - 1);
        writer.backfillVarInt(prefixOffset, valueLength, prefixLength);
        writer.advance(prefixLength - 1);
      }
    }
    final int undeclaredSize = undeclaredProperties.size();
    if (undeclaredSize == 0) {
      writer.writeByte(0);
      return;
    }
    writer.writeVarInt(undeclaredSize);
    for (int i = 0; i < undeclaredSize; i++) {
      undeclaredProperties.get(i).write(writer);
    }
  }

  private void ensureWritable() {
    final BaseProperty<? extends BaseValue>[] req = requiredProps;
    if (req.length == 0) {
      return;
    }
    for (int i = 0, len = req.length; i < len; i++) {
      if (!req[i].hasValue()) {
        throw new StructPackException(String.format("属性 '%s' 没有可写入的有效值", req[i].getKey()));
      }
    }
  }

  // ===== 所有权与快照原语（解决 0 拷贝状态保存问题） =====

  /**
   * 克隆并序列化为独立的紧凑 {@code byte[]} 快照（不创建新 Record、零反序列化）。
   *
   * <p>返回的数组与当前对象及外部源 buffer 完全解耦，可直接提交 Raft/EventLog、写入应答通道或跨线程传递。
   */
  public byte[] toSnapshotBytes() {
    verifySourceEpoch();
    if (passthroughFrame != null) {
      return passthroughFrame.clone();
    }
    final int len = getEncodedLength();
    final byte[] bytes = new byte[len];
    write(new PackerWriter().wrap(new UnsafeBuffer(bytes), 0));
    return bytes;
  }

  /**
   * 克隆并序列化为只读 {@link DirectBufferWriter} 快照（用于直接写入 EventLog 或应答写出， 免去 {@code copyValue} 的对象分配与二次编解码）。
   */
  public DirectBufferWriter toSnapshotWriter() {
    final byte[] bytes = toSnapshotBytes();
    return new DirectBufferWriter().wrap(new UnsafeBuffer(bytes), 0, bytes.length);
  }

  /**
   * 就地脱离外部复用 buffer（纯内存操作，零序列化/反序列化）：
   * 仅将所有非空零拷贝字节视图（字符串/二进制/文档/嵌套对象）一次性拷入单块私有 {@link CopySlab}，
   * 若全为基本类型或空视图则零分配直接清除守卫。
   */
  public ObjectValue detach() {
    verifySourceEpoch();
    if (!declaredProperties.isEmpty()) {
      ensureLayout();
      final int totalBytes = copiedBytesSize();
      if (totalBytes > 0) {
        final CopySlab slab = new CopySlab(totalBytes);
        detachInto(slab);
      }
    }
    sourceEpochTracker = null;
    sourceEpoch = 0L;
    return this;
  }

  @Override
  public int copiedBytesSize() {
    if (passthroughFrame != null || declaredProperties.isEmpty()) {
      return 0;
    }
    ensureLayout();
    int total = 0;
    final BaseProperty<? extends BaseValue>[] props = declaredArray;
    for (int i = 0, len = props.length; i < len; i++) {
      total += props[i].copiedBytesSize();
    }
    return total;
  }

  /**
   * 纯内存深度克隆（不走任何序列化/反序列化）：
   * 标量字段直接值赋值，所有变长字节视图一次性拷入单块紧凑私有 {@link CopySlab}，100% 脱离源对象与源 buffer。
   */
  @Override
  public void copyFrom(final BaseValue source, final CopySlab slab) {
    final ObjectValue src = (ObjectValue) source;
    src.verifySourceEpoch();
    reset();
    if (src.passthroughFrame != null) {
      this.passthroughFrame = src.passthroughFrame.clone();
    } else if (!src.declaredProperties.isEmpty()) {
      ensureLayout();
      src.ensureLayout();
      CopySlab activeSlab = slab;
      if (activeSlab == null) {
        final int totalBytes = src.copiedBytesSize();
        if (totalBytes > 0) {
          activeSlab = new CopySlab(totalBytes);
        }
      }
      final BaseProperty<? extends BaseValue>[] dstProps = declaredArray;
      final BaseProperty<? extends BaseValue>[] srcProps = src.declaredArray;
      for (int i = 0, len = dstProps.length; i < len; i++) {
        dstProps[i].copyFrom(srcProps[i], activeSlab);
      }
    }
    if (!src.undeclaredProperties.isEmpty()) {
      for (int i = 0, len = src.undeclaredProperties.size(); i < len; i++) {
        final UndeclaredProperty copy = newUndeclaredProperty();
        copy.copyFrom(src.undeclaredProperties.get(i));
        undeclaredProperties.add(copy);
      }
    }
  }

  @Override
  public void detachInto(final CopySlab slab) {
    if (declaredProperties.isEmpty()) {
      return;
    }
    ensureLayout();
    final BaseProperty<? extends BaseValue>[] props = declaredArray;
    for (int i = 0, len = props.length; i < len; i++) {
      props[i].detachInto(slab);
    }
    sourceEpochTracker = null;
    sourceEpoch = 0L;
  }

  protected final void wrapOwnedBytes(final byte[] ownedBytes) {
    final PackerReader r = new PackerReader().wrap(new UnsafeBuffer(ownedBytes), 0, ownedBytes.length);
    read(r);
    sourceEpochTracker = null;
    sourceEpoch = 0L;
  }

  protected final void bindEpochTracker(final BufferGuard.EpochTracker tracker) {
    this.sourceEpochTracker = tracker;
    this.sourceEpoch = tracker != null ? tracker.epoch() : 0L;
  }

  protected final void verifySourceEpoch() {
    if (BufferGuard.ENABLED && sourceEpochTracker != null) {
      sourceEpochTracker.verify(sourceEpoch);
    }
  }

  @Override
  public void writeJSON(final StringBuilder builder) {
    verifySourceEpoch();
    builder.append('{');
    boolean first = true;
    for (final BaseProperty<? extends BaseValue> prop : declaredProperties) {
      if (prop.hasValue()) {
        if (!first) {
          builder.append(',');
        }
        first = false;
        prop.writeJSON(builder);
      }
    }
    for (final UndeclaredProperty prop : undeclaredProperties) {
      if (!first) {
        builder.append(',');
      }
      first = false;
      prop.writeJSON(builder);
    }
    builder.append('}');
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof final ObjectValue that)) {
      return false;
    }
    verifySourceEpoch();
    that.verifySourceEpoch();
    if (declaredProperties.size() != that.declaredProperties.size()
        || undeclaredProperties.size() != that.undeclaredProperties.size()) {
      return false;
    }
    if (!java.util.Arrays.equals(passthroughFrame, that.passthroughFrame)) {
      return false;
    }
    ensureLayout();
    that.ensureLayout();
    for (int i = 0; i < sortedById.length; i++) {
      final int selfSlot = sortedById[i];
      final int thatSlot = that.sortedById[i];
      if (ids[selfSlot] != that.ids[thatSlot]
          || !java.util.Objects.equals(
              declaredProperties.get(selfSlot), that.declaredProperties.get(thatSlot))) {
        return false;
      }
    }
    return undeclaredProperties.equals(that.undeclaredProperties);
  }

  @Override
  public int hashCode() {
    verifySourceEpoch();
    ensureLayout();
    int h = java.util.Arrays.hashCode(passthroughFrame);
    for (int i = 0; i < sortedById.length; i++) {
      final int slot = sortedById[i];
      h = 31 * h + ids[slot];
      h = 31 * h + java.util.Objects.hashCode(declaredProperties.get(slot));
    }
    return 31 * h + undeclaredProperties.hashCode();
  }
}
