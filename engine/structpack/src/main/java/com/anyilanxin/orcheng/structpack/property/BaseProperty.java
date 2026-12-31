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
package com.anyilanxin.orcheng.structpack.property;

import com.anyilanxin.orcheng.structpack.PackerReader;
import com.anyilanxin.orcheng.structpack.PackerWriter;
import com.anyilanxin.orcheng.structpack.StructPackException;
import com.anyilanxin.orcheng.structpack.value.BaseValue;
import com.anyilanxin.orcheng.structpack.value.CopySlab;
import com.anyilanxin.orcheng.structpack.value.StringValue;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 属性槽位基类：管理 key + 值载体 + 默认值 + isSet；编解码委托给 {@link BaseValue}。
 *
 * <p>字段名 {@code key} 为编译期常量，通过只读驻留表共享 {@link StringValue}，避免每次构造新 Record 时重复 {@code
 * String.getBytes(UTF_8)} 编码与分配。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public abstract class BaseProperty<T extends BaseValue> {

  private static final ConcurrentHashMap<String, StringValue> INTERNED_KEYS =
      new ConcurrentHashMap<>(256);

  protected final int id;
  protected final StringValue key;
  protected final T value;
  protected final T defaultValue;
  protected boolean isSet;

  public BaseProperty(
      final int id, final StringValue keyString, final T value, final T defaultValue) {
    this.id = id;
    this.key = keyString;
    this.value = value;
    this.defaultValue = defaultValue;
  }

  public BaseProperty(final int id, final String keyString, final T value) {
    this(id, internKey(keyString), value, null);
  }

  public BaseProperty(final int id, final StringValue keyString, final T value) {
    this(id, keyString, value, null);
  }

  public BaseProperty(final int id, final String keyString, final T value, final T defaultValue) {
    this(id, internKey(keyString), value, defaultValue);
  }

  private static StringValue internKey(final String keyString) {
    if (keyString == null || keyString.isEmpty()) {
      return new StringValue();
    }
    return INTERNED_KEYS.computeIfAbsent(keyString, StringValue::new);
  }

  /** 字段 id（wire 身份；由构建任务分配冻结，手写场景直接给值） */
  public int getId() {
    return id;
  }

  public void set() {
    this.isSet = true;
  }

  public boolean isSet() {
    return isSet;
  }

  public void reset() {
    if (this.isSet) {
      this.isSet = false;
      this.value.reset();
    }
  }

  /** 纯内存深拷贝 / detach 所需的变长字节数（未赋值字段直接返回 0）。 */
  public int copiedBytesSize() {
    return isSet ? value.copiedBytesSize() : 0;
  }

  /** 纯内存深拷贝：未赋值字段 O(1) 跳过，已赋值字段标量直赋、变长视图拷入私有 {@link CopySlab}。 */
  public void copyFrom(final BaseProperty<?> source, final CopySlab slab) {
    if (source.isSet) {
      this.value.copyFrom(source.value, slab);
      this.isSet = true;
    } else if (this.isSet) {
      this.isSet = false;
      this.value.reset();
    }
  }

  /** 就地脱离外部复用 buffer（仅处理已赋值且含外部视图的属性）。 */
  public void detachInto(final CopySlab slab) {
    if (this.isSet) {
      this.value.detachInto(slab);
    }
  }

  public boolean hasValue() {
    return isSet || defaultValue != null;
  }

  /** 是否无需显式赋值即满足可写校验（有默认值或容器类属性）；供 ObjectValue 布局期预构建必填槽位集。 */
  public boolean isOptional() {
    return defaultValue != null;
  }

  public StringValue getKey() {
    return key;
  }

  protected T resolveValue() {
    if (isSet) {
      return value;
    } else if (defaultValue != null) {
      return defaultValue;
    } else {
      throw new StructPackException(key, "期望指定值或默认值，但两者皆未设置");
    }
  }

  /** 读 value（key 由宿主帧处理） */
  public void read(final PackerReader reader) {
    value.read(reader);
    set();
  }

  /** 只写 value（structpack 帧 declared 路径, 无 key 无 tag） */
  public void writeValue(final PackerWriter writer) {
    resolveValue().write(writer);
  }

  /** key + value 完整写出（undeclared/独立场景） */
  public void write(final PackerWriter writer) {
    T valueToWrite = value;
    if (!isSet) {
      valueToWrite = defaultValue;
    }
    if (valueToWrite == null) {
      throw new StructPackException(key, "写入前期望已设置值或默认值，但两者皆未设置");
    }
    key.write(writer);
    valueToWrite.write(writer);
  }

  /** 只算 value 长度（structpack 帧 declared 路径） */
  public int valueEncodedLength() {
    return resolveValue().getEncodedLength();
  }

  /** key + value 长度（undeclared/独立场景） */
  public int getEncodedLength() {
    return key.getEncodedLength() + resolveValue().getEncodedLength();
  }

  public void writeJSON(final StringBuilder builder) {
    key.writeJSON(builder);
    builder.append(':');
    if (hasValue()) {
      resolveValue().writeJSON(builder);
    } else {
      builder.append("\"NO VALID WRITEABLE VALUE\"");
    }
  }

  /** id 是 wire 身份: 同 id + 同 key + 同值才等值 */
  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof final BaseProperty<?> that)) {
      return false;
    }
    return id == that.id
        && Objects.equals(getKey(), that.getKey())
        && Objects.equals(resolveValueOrNull(), that.resolveValueOrNull());
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, getKey(), resolveValueOrNull());
  }

  private BaseValue resolveValueOrNull() {
    return isSet ? value : defaultValue;
  }

  @Override
  public String toString() {
    final StringBuilder builder = new StringBuilder();
    builder.append(key).append(" => ");
    if (isSet) {
      builder.append(value);
    } else if (defaultValue != null) {
      builder.append(defaultValue);
    } else {
      builder.append("<unset>");
    }
    return builder.toString();
  }
}
