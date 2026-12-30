/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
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
package com.anyilanxin.connector.http.client.client.apache.builder.parts;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * URL 编码工具：把请求 URL 规范化为合法 URI——已百分号编码的序列解码回字符后按 RFC 3986
 * 各段的合法字符集重新判定（合法字符直出、非法字符重新编码），未编码字符同理；query 段 的裸 {@code +} 按空格语义编码为 {@code %20}，path 段的 {@code +}
 * 编码为 {@code %2B}。 skipEncoding 时原样透传。
 */
public class UrlEncoder {
  private static final Logger LOG = LoggerFactory.getLogger(UrlEncoder.class);

  private static final String SUB_DELIMS = "!$&'()*+,;=";
  private static final String UNRESERVED =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";

  /** pchar = unreserved / sub-delims / ":" / "@"，path 段另加 "/" */
  private static final String PATH_ALLOWED = UNRESERVED + SUB_DELIMS + ":@/";

  /** query 与 fragment 段 = pchar 加 "/" 与 "?" */
  private static final String QUERY_ALLOWED = UNRESERVED + SUB_DELIMS + ":@/?";

  public static URI toEncodedUri(String requestUrl, Boolean skipEncoding) {
    try {
      if (Boolean.TRUE.equals(skipEncoding)) {
        return URI.create(requestUrl);
      }
      return URI.create(normalize(requestUrl));
    } catch (Exception e) {
      LOG.error("Failed to parse URL, defaulting to requestUrl", e);
      return URI.create(requestUrl);
    }
  }

  /** authority 原样，path / query / fragment 分段规范化 */
  private static String normalize(String url) {
    final int schemeSep = url.indexOf("://");
    final int afterScheme = schemeSep < 0 ? 0 : schemeSep + 3;
    final int authorityEnd = indexOfAny(url, afterScheme, "/?#");
    final StringBuilder result =
        new StringBuilder(url.substring(0, authorityEnd < 0 ? url.length() : authorityEnd));
    if (authorityEnd < 0) {
      return result.toString();
    }
    int cursor = authorityEnd;
    // path：到 ? 或 # 为止
    int segEnd = indexOfAny(url, cursor, "?#");
    result.append(
        encodeSegment(
            url.substring(cursor, segEnd < 0 ? url.length() : segEnd), PATH_ALLOWED, false));
    if (segEnd < 0) {
      return result.toString();
    }
    // query：到 # 为止（仅当当前字符是 ?）
    cursor = segEnd + 1;
    if (url.charAt(segEnd) == '?') {
      int queryEnd = url.indexOf('#', cursor);
      result.append('?');
      result.append(
          encodeSegment(
              url.substring(cursor, queryEnd < 0 ? url.length() : queryEnd), QUERY_ALLOWED, true));
      cursor = queryEnd < 0 ? url.length() : queryEnd + 1;
      if (queryEnd < 0) {
        return result.toString();
      }
    }
    // fragment：余下全部
    result.append('#');
    result.append(encodeSegment(url.substring(cursor), QUERY_ALLOWED, false));
    return result.toString();
  }

  private static int indexOfAny(String s, int from, String chars) {
    for (int i = from; i < s.length(); i++) {
      if (chars.indexOf(s.charAt(i)) >= 0) {
        return i;
      }
    }
    return -1;
  }

  /** 解码-重判：合法字符直出，非法字符（含非 ASCII）按 UTF-8 百分号编码 */
  private static String encodeSegment(String segment, String allowed, boolean queryPlusAsSpace) {
    final StringBuilder out = new StringBuilder(segment.length());
    for (int i = 0; i < segment.length(); i++) {
      final char c = segment.charAt(i);
      if (c == '%'
          && i + 2 < segment.length()
          && isHex(segment.charAt(i + 1))
          && isHex(segment.charAt(i + 2))) {
        final char decoded = (char) Integer.parseInt(segment.substring(i + 1, i + 3), 16);
        i += 2;
        appendChar(out, decoded, allowed, queryPlusAsSpace);
      } else {
        appendChar(out, c, allowed, queryPlusAsSpace);
      }
    }
    return out.toString();
  }

  private static void appendChar(
      StringBuilder out, char c, String allowed, boolean queryPlusAsSpace) {
    if (c == '+') {
      // query 段的 + 是空格语义（%20），path 段编码为 %2B——裸 + 恒不直通
      out.append(queryPlusAsSpace ? "%20" : "%2B");
    } else if (c == '%') {
      out.append("%25");
    } else if (c < 128 && allowed.indexOf(c) >= 0) {
      out.append(c);
    } else {
      encodeUtf8(out, c);
    }
  }

  private static void encodeUtf8(StringBuilder out, char c) {
    final byte[] bytes = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
    for (byte b : bytes) {
      out.append('%').append(String.format("%02X", b & 0xFF));
    }
  }

  private static boolean isHex(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
  }
}
