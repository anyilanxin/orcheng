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
package com.anyilanxin.orcheng.eventlog;

/**
 * 提交位置等待句柄：注册于 {@link EventLog#awaitCommit(long, Runnable)}，目标位置提交到位后触发注册动作；触发前可取消。
 *
 * <p>触发恰好一次或零次：目标位置已提交（注册时或提交水位推进时）触发一次；取消成功或日志关闭则永不触发。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface CommitAwaitable {

  /** 取消等待。目标位置尚未提交时取消成功并保证注册动作永不触发；已触发或已取消返回 false */
  boolean cancel();
}
