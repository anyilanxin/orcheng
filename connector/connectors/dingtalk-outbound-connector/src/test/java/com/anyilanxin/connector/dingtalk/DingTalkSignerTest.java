/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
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
