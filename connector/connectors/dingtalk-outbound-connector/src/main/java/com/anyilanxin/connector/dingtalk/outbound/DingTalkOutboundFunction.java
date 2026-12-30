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
package com.anyilanxin.connector.dingtalk.outbound;

import com.anyilanxin.connector.api.annotation.OutboundConnector;
import com.anyilanxin.connector.api.outbound.OutboundConnectorContext;
import com.anyilanxin.connector.api.outbound.OutboundConnectorFunction;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput;
import com.anyilanxin.connector.dingtalk.DingTalkMessageSender;
import com.anyilanxin.connector.generator.java.annotation.ElementTemplate;

@OutboundConnector(
    type = DingTalkOutboundFunction.DINGTALK_CONNECTOR_TYPE,
    name = "dingtalk-message-connector",
    inputVariables = {"authentication", "message", "at"})
@ElementTemplate(
    id = DingTalkOutboundFunction.DINGTALK_CONNECTOR_ID,
    name = "DingTalk Message Connector",
    version = 1,
    inputDataClass = DingTalkConnectorInput.class,
    description = "Send a text, markdown or link message to a DingTalk group chat robot",
    icon = "dingtalk.svg")
public class DingTalkOutboundFunction implements OutboundConnectorFunction {
  public static final String DINGTALK_CONNECTOR_ID = "com.anyilanxin.connector:dingtalk-message";
  public static final int DINGTALK_CONNECTOR_VERSION = 1;
  public static final String DINGTALK_CONNECTOR_TYPE =
      DINGTALK_CONNECTOR_ID + ":" + DINGTALK_CONNECTOR_VERSION;

  private final DingTalkMessageSender sender;

  public DingTalkOutboundFunction() {
    this(new DingTalkMessageSender());
  }

  public DingTalkOutboundFunction(DingTalkMessageSender sender) {
    this.sender = sender;
  }

  @Override
  public Object execute(OutboundConnectorContext outboundConnectorContext) {
    DingTalkConnectorInput input =
        outboundConnectorContext.bindVariables(DingTalkConnectorInput.class);
    return sender.send(input);
  }
}
