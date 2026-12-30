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
package com.anyilanxin.orcheng.utils;

/**
 * 关闭时不抛出受检异常的资源接口。
 *
 * <p>继承 {@link AutoCloseable} 并将 {@link #close()} 声明为不抛出任何受检异常， 资源可直接用于 try-with-resources
 * 语句而无需强制捕获关闭异常。 实现类应在内部消化关闭过程中出现的错误(如记录日志)，保证关闭操作对外始终安全。
 *
 * @author zxuanhong
 */
public interface CloseableSilently extends AutoCloseable {
  @Override
  void close();
}
