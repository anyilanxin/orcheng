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
package com.anyilanxin.orcheng.actor.runtime.core;

/**
 * 平台载体专用线程（借鉴 Netty {@code FastThreadLocalThread} / JDK {@code ForkJoinWorkerThread}）： 直接在线程对象上挂载
 * {@link CarrierContext} 字段，消除热路径 {@link ThreadLocal#get()} 哈希表查找。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
final class CarrierThread extends Thread {

  CarrierContext carrierContext;

  CarrierThread(final Runnable target) {
    super(target);
  }
}
