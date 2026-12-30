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
package com.anyilanxin.connector.dingtalk;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Golden-vector test of the robot sign algorithm (HmacSHA256 + Base64 + URL encoding). */
class DingTalkSignerTest {

  // openssl/python cross-computed: ts=1700000000000, secret=SECTEST123
  private static final long GOLDEN_TIMESTAMP = 1_700_000_000_000L;
  private static final String GOLDEN_SECRET = "SECTEST123";
  private static final String GOLDEN_SIGN = "%2F63YIeSg2ZjHWZuWrYJuAWWZB9d8Vsv%2BYTwqZ7HdX0A%3D";

  @Test
  void matchesGoldenVector() {
    assertThat(DingTalkSigner.sign(GOLDEN_TIMESTAMP, GOLDEN_SECRET)).isEqualTo(GOLDEN_SIGN);
  }

  @Test
  void isDeterministicAndSecretSensitive() {
    assertThat(DingTalkSigner.sign(GOLDEN_TIMESTAMP, GOLDEN_SECRET))
        .isEqualTo(DingTalkSigner.sign(GOLDEN_TIMESTAMP, GOLDEN_SECRET));
    assertThat(DingTalkSigner.sign(GOLDEN_TIMESTAMP, "another-secret"))
        .isNotEqualTo(DingTalkSigner.sign(GOLDEN_TIMESTAMP, GOLDEN_SECRET));
    assertThat(DingTalkSigner.sign(GOLDEN_TIMESTAMP + 1, GOLDEN_SECRET))
        .isNotEqualTo(DingTalkSigner.sign(GOLDEN_TIMESTAMP, GOLDEN_SECRET));
  }
}
