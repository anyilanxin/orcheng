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
package com.anyilanxin.connector.runtime.core;

import com.anyilanxin.connector.api.error.ConnectorInputException;

public final class InlineSizeGuard {

  // Zeebe safe limit for commands that include variables (e.g. complete-job):
  // https://docs.camunda.io/docs/components/concepts/variables/#variable-size-limitation
  public static final long MAX_INLINE_BYTES = 3L * 1024 * 1024 / 2; // 1.5 MB

  private InlineSizeGuard() {}

  public static void check(long sizeBytes) {
    if (sizeBytes > MAX_INLINE_BYTES) {
      throw new ConnectorInputException(
          ("Output variables payload (%d bytes) exceeds the 1.5 MB safe variable size limit for"
                  + " Zeebe job completion. Reduce the size of the connector output variables.")
              .formatted(sizeBytes));
    }
  }
}
