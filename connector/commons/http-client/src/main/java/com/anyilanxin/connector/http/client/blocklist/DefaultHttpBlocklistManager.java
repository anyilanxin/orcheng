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
package com.anyilanxin.connector.http.client.blocklist;

import com.anyilanxin.connector.http.client.blocklist.block.Block;
import com.anyilanxin.connector.http.client.blocklist.factory.BlockFactory;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DefaultHttpBlocklistManager implements HttpBlockListManager {
  private static final Logger logger = LoggerFactory.getLogger(DefaultHttpBlocklistManager.class);

  private static final List<String> BLOCK_PREFIXES =
      List.of("ORCHENG_CONNECTOR_HTTP_BLOCK_", "CAMUNDA_CONNECTOR_HTTP_BLOCK_");

  private final List<Block> blockList;

  public DefaultHttpBlocklistManager() {
    this(System.getenv());
  }

  //  Constructor that accepts a custom environment map, primarily for testing
  public DefaultHttpBlocklistManager(Map<String, String> environment) {
    this.blockList = loadBlocklistFromEnv(environment);
  }

  private List<Block> loadBlocklistFromEnv(final Map<String, String> environment) {
    return environment.entrySet().stream()
        .filter(entry -> matchingPrefix(entry.getKey()) != null)
        .map(this::createBlockFromEnvEntry)
        .filter(Objects::nonNull)
        .collect(Collectors.toList());
  }

  private static String matchingPrefix(final String key) {
    if (key == null) {
      return null;
    }
    for (String prefix : BLOCK_PREFIXES) {
      if (key.startsWith(prefix)) {
        return prefix;
      }
    }
    return null;
  }

  private Block createBlockFromEnvEntry(Map.Entry<String, String> entry) {
    var prefix = matchingPrefix(entry.getKey());
    if (prefix == null) {
      return null;
    }
    var remaining = entry.getKey().substring(prefix.length());
    // Splits 'remaining' into blockType and optional blockName
    // Example: "TYPE_NAME" splits into parts[0] = "TYPE", parts[1] = "NAME"
    var parts = remaining.split("_", 2);
    var blockType = parts[0]; // The block type.
    var blockName = parts.length > 1 ? parts[1] : ""; // The block name, if specified.
    try {
      return BlockFactory.createBlock(blockType, entry.getValue(), blockName);
    } catch (Exception e) {
      logger.warn("Failed to create block of type {}: {}", blockType, e.getMessage());
    }
    return null;
  }

  @Override
  public void validateUrlAgainstBlocklist(String url) {
    for (Block block : blockList) {
      block.validate(url);
    }
  }

  public List<Block> getBlockList() {
    return blockList;
  }
}
