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
package com.anyilanxin.orcheng.sink.rdbms.mapper;

import com.anyilanxin.orcheng.sink.rdbms.model.SinkPositionDbModel;
import org.apache.ibatis.annotations.Param;

/** sink 位置表语句（XML：mapper/SinkPositionMapper.xml）。 */
public interface SinkPositionMapper {

  SinkPositionDbModel findOne(@Param("partitionId") int partitionId);

  int insert(SinkPositionDbModel model);

  int update(SinkPositionDbModel model);

  int removePartition(@Param("partitionId") int partitionId);

  int clearAll();
}
