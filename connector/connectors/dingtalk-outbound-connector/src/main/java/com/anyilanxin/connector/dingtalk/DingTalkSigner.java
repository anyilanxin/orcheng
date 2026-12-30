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

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Computes the sign parameter of group robots using sign-based security. */
public final class DingTalkSigner {

  private DingTalkSigner() {}

  /**
   * Signs the webhook call for the given timestamp: HmacSHA256 of "{@code timestamp\nsecret}" keyed
   * with the secret, Base64-encoded and URL-encoded, as required by the robot sign algorithm.
   *
   * @param timestamp the current epoch millisecond timestamp sent alongside the sign
   * @param secret the signing secret of the robot
   * @return the URL-encoded sign value to append as {@code &sign=...}
   */
  public static String sign(long timestamp, String secret) {
    try {
      final Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      final byte[] signData =
          mac.doFinal((timestamp + "\n" + secret).getBytes(StandardCharsets.UTF_8));
      return URLEncoder.encode(
          Base64.getEncoder().encodeToString(signData), StandardCharsets.UTF_8);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Unable to compute the DingTalk webhook signature", e);
    }
  }
}
