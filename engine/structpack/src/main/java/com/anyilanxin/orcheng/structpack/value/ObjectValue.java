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
import com.anyilanxin.orcheng.structpack.property.BaseProperty;
import com.anyilanxin.orcheng.structpack.property.UndeclaredProperty;
import java.util.ArrayList;
import java.util.List;

/**
 * 对象值（嵌套对象容器），也是所有 Record/Entity 的基类载体。
 *
 * <p>wire 格式（structpack v1，key-id 帧布局，protobuf 式）：
 *
 * <pre>
 * Record := MAGIC(0x4B 0x50) VER(0x01)
 *           FIELD_COUNT varint
 *           [FIELD_ID varint 严格升序 ...]        // id 定义于 Property 构造首参, ~1B/字段
 *           [VALUE_LEN varint VALUE]*             // 值自界定: 已知按类型解析, 未知按长度跳过
 *           UNDECLARED_COUNT varint
 *           { KEY_LEN varint KEY bytes 带 tag VALUE }*
 * </pre>
 *
 * <p>字段身份规则（id 定义在 Property 构造首参，由构建任务自动分配冻结）：
 *
 * <ul>
 *   <li>{@code new LongProperty(1, "ORDER_ID", -1)} —— id/key/类型/默认值同在一行； {@code
 *       declareProperty(prop)} 链保持干净（与 msgpack 模块同形态）
 *   <li>同一实体内 id 与 key 均严禁重复（构造期校验）；id 由构建任务分配，<b>永不复用</b>
 *   <li>任意位置新增字段 = 任务自动分配最小未用 id，与声明顺序无关
 *   <li><b>删除字段 = 直接删那一行，零额外动作</b>——历史 id 由类内标记注释自动退休； 旧数据中的已删字段被读方按值长度直接跳过，新旧版本双向互读互不失败
 *   <li>key 改名 = 新字段（同删除+新增）；字段类型不可变更；id ≤ 127（1 字节保证，构建守卫）
 * </ul>
 *
 * <p>读入按 id 数组直读——零字符串比较；id 严格升序（规范写出序），违例视为数据损坏。 每个值带长度前缀（自界定）：<b>未知 id（新版本字段或已删字段）读长度后直接跳过</b>，
 * 新旧版本双向互读互不失败，无需任何 ghost/载体声明。<b>已知 id 永不错读</b>—— id 永不复用保证同 id 必为同字段同类型。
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

  private int[] ids = NO_IDS; // 与 declaredProperties 同下标, 声明期由 prop.getId() 填充

  @SuppressWarnings("unchecked")
  private BaseProperty<? extends BaseValue>[] declaredArray = NO_PROPS; // 声明槽位数组缓存（布局期构建, 写路径零分配）

  @SuppressWarnings("unchecked")
  private BaseProperty<? extends BaseValue>[] sortedProps =
      NO_PROPS; // 按 id 升序排列的属性数组（消除 sortedById 二次寻址）

  @SuppressWarnings("unchecked")
  private BaseProperty<? extends BaseValue>[] requiredProps =
      NO_PROPS; // 无默认值的必填槽位（大多数 Record 为空数组，ensureWritable O(1) 短路）

  private byte[] canonicalHeader =
      NO_BYTES; // 预编码的 [MAGIC1, MAGIC2, VER, varInt(count), id0..idN-1]
  private int[] sortedById = NO_IDS; // 声明槽位索引, 按 id 升序（规范写出序）
  private int[] slotById = NO_IDS; // id → 槽位+1, 0 = 未声明
  private int[] readIds = NO_IDS; // 读入 id 块的复用暂存
  private boolean layoutFrozen;

  /**
   * 纯容器模式（零声明槽位，如泛型 {@code UnifiedRecordValue} 载体）下保留的完整 structpack 帧（自有拷贝）。
   *
   * <p>裸容器没有槽位可派发，按声明路径解析会静默丢弃全部字段；透传模式走查校验帧结构后整帧保留、write 原样回写 （字节级一致，保持规范写出序）。具体类型的还原由上层按
   * valueType/lifeCycle 走 RecordValueMapper 桥接。
   */
  private byte[] passthroughFrame;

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
    // 按 id 升序的槽位序（插入排序, n 小且近乎有序）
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

    // 预构建按 id 升序的紧凑属性数组与规范帧头字节（id ∈ 1..127，每 id 恒为 1 字节 varint）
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
          "非法 structpack 数据: magic=0x" + Integer.toHexString(magic1) + Integer.toHexString(magic2));
    }
    final int version = reader.readByte();
    if (version != WIRE_VERSION) {
      throw new StructPackException("不支持的 structpack 版本: " + version);
    }

    final int fieldCount = reader.readBoundedVarInt("字段数");
    if (readIds.length < fieldCount) {
      readIds = new int[Math.max(fieldCount, readIds.length * 2)];
    }
    // id 块（严格升序 = 规范写出序, 违例视为损坏）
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
    // 值块（与 id 一一对应, 每值带长度前缀）
    // 未知 id（新版本字段/已删字段）: 读长度直接跳过 —— 新旧版本双向互读互不失败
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
          // id 不复用 + 类型不可变 ⇒ 合法数据必然一致; 不一致说明帧中段损坏, 早失败免得错位传播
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

    // 校验: 无默认值且缺失的字段直接失败
    final BaseProperty<? extends BaseValue>[] req = requiredProps;
    for (int i = 0, len = req.length; i < len; i++) {
      if (!req[i].hasValue()) {
        throw new StructPackException(String.format("属性 '%s' 没有有效值", req[i].getKey()));
      }
    }
  }

  /**
   * 纯容器透传读：走查校验帧结构（magic/版本/id 升序/自界定长度）后整帧自有拷贝保留； undeclared 段与声明路径同构解析保留（裸容器本就是泛型吸收者）。
   * 校验失败的坏帧同样早失败，与具体类型解析的损坏检测一致。
   */
  private void readPassthroughFrame(final PackerReader reader) {
    reset();
    final int start = reader.getOffset();
    final int magic1 = reader.readByte();
    final int magic2 = reader.readByte();
    if (magic1 != MAGIC_1 || magic2 != MAGIC_2) {
      throw new StructPackException(
          "非法 structpack 数据: magic=0x" + Integer.toHexString(magic1) + Integer.toHexString(magic2));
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
      // 空帧不保留：保持空容器语义（isEmpty=true、可再写空帧）
      return;
    }
    final int length = reader.getOffset() - start;
    passthroughFrame = new byte[length];
    reader.getBuffer().getBytes(start, passthroughFrame, 0, length);
  }

  // ===== 写 =====

  @Override
  public int getEncodedLength() {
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
    if (passthroughFrame != null) {
      // 透传模式整帧原样回写：字节级一致（保持原帧的规范写出序），不重新编码
      writer.writeBytes(passthroughFrame, 0, passthroughFrame.length);
      return;
    }
    ensureLayout();
    ensureWritable();
    final BaseProperty<? extends BaseValue>[] props = sortedProps;
    // 一次性块拷贝预编码帧头（magic+version+count+升序 id 块），免去 40+ 次 writeVarInt 调用
    writer.writeBytes(canonicalHeader, 0, canonicalHeader.length);
    // 值自界定: 预留 1 字节 + 写值 + 回填长度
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

  @Override
  public void writeJSON(final StringBuilder builder) {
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

  /** 语义等值：按规范 id 排序比较已声明属性、未声明属性与透传帧字节。 */
  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof final ObjectValue that)) {
      return false;
    }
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
