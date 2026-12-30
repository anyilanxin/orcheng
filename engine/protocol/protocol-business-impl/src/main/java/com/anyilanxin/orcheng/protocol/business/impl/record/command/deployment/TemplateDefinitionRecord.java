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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.*;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.*;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMap;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.BinaryProperty;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.util.BufferUtil;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.Map;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 模板定义记录：与流程/决策定义同构的部署定义层。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class TemplateDefinitionRecord extends UnifiedRecordValue<TemplateDefinitionRecord>
    implements TemplateDefinitionRecordValue {
  private final LongProperty templateDefinitionIdProp =
      new LongProperty(1, "TEMPLATE_DEFINITION_ID", -1);
  private final StringProperty templateDefinitionKeyProp =
      new StringProperty(2, "TEMPLATE_DEFINITION_KEY", "");
  private final StringProperty templateDefinitionNameProp =
      new StringProperty(3, "TEMPLATE_DEFINITION_NAME", "");
  private final IntegerProperty templateDefinitionVersionProp =
      new IntegerProperty(4, "TEMPLATE_DEFINITION_VERSION", 0);
  private final StringProperty versionTagProp = new StringProperty(5, VERSION_TAG, "");
  private final LongProperty deploymentIdProp = new LongProperty(6, DEPLOYMENT_ID, -1);
  private final LongProperty resourceDefinitionIdProp =
      new LongProperty(7, "RESOURCE_DEFINITION_ID", -1);
  private final StringProperty resourceDefinitionNameProp =
      new StringProperty(8, "RESOURCE_DEFINITION_NAME", "");
  private final BinaryProperty checksumProp = new BinaryProperty(9, "CHECKSUM", new UnsafeBuffer());
  private final BinaryProperty resourceProp =
      new BinaryProperty(10, "RESOURCE", new UnsafeBuffer());
  private final StringProperty tenantIdProp =
      new StringProperty(11, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final DocumentProperty extendedDataProp = new DocumentProperty(12, "EXTENDED_DATA");

  public TemplateDefinitionRecord() {
    super(12);
    declareProperty(templateDefinitionIdProp)
        .declareProperty(templateDefinitionKeyProp)
        .declareProperty(templateDefinitionNameProp)
        .declareProperty(templateDefinitionVersionProp)
        .declareProperty(versionTagProp)
        .declareProperty(deploymentIdProp)
        .declareProperty(resourceDefinitionIdProp)
        .declareProperty(resourceDefinitionNameProp)
        .declareProperty(checksumProp)
        .declareProperty(resourceProp)
        .declareProperty(tenantIdProp)
        .declareProperty(extendedDataProp);
  }

  @Override
  public long getTemplateDefinitionId() {
    return templateDefinitionIdProp.getValue();
  }

  public TemplateDefinitionRecord setTemplateDefinitionId(final long templateDefinitionId) {
    templateDefinitionIdProp.setValue(templateDefinitionId);
    return this;
  }

  @Override
  public String getTemplateDefinitionKey() {
    return bufferAsString(templateDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTemplateDefinitionKeyBuffer() {
    return templateDefinitionKeyProp.getValue();
  }

  public TemplateDefinitionRecord setTemplateDefinitionKey(final String templateDefinitionKey) {
    if (templateDefinitionKey != null) {
      templateDefinitionKeyProp.setValue(wrapString(templateDefinitionKey));
    }
    return this;
  }

  public TemplateDefinitionRecord setTemplateDefinitionKey(
      final DirectBuffer templateDefinitionKey) {
    templateDefinitionKeyProp.setValue(templateDefinitionKey);
    return this;
  }

  @Override
  public String getTemplateDefinitionName() {
    return bufferAsString(templateDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTemplateDefinitionNameBuffer() {
    return templateDefinitionNameProp.getValue();
  }

  public TemplateDefinitionRecord setTemplateDefinitionName(final String templateDefinitionName) {
    if (templateDefinitionName != null) {
      templateDefinitionNameProp.setValue(wrapString(templateDefinitionName));
    }
    return this;
  }

  public TemplateDefinitionRecord setTemplateDefinitionName(
      final DirectBuffer templateDefinitionName) {
    templateDefinitionNameProp.setValue(templateDefinitionName);
    return this;
  }

  @Override
  public int getTemplateDefinitionVersion() {
    return templateDefinitionVersionProp.getValue();
  }

  public TemplateDefinitionRecord setTemplateDefinitionVersion(
      final int templateDefinitionVersion) {
    templateDefinitionVersionProp.setValue(templateDefinitionVersion);
    return this;
  }

  @Override
  public String getVersionTag() {
    return bufferAsString(versionTagProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVersionTagBuffer() {
    return versionTagProp.getValue();
  }

  public TemplateDefinitionRecord setVersionTag(final String versionTag) {
    if (versionTag != null) {
      versionTagProp.setValue(wrapString(versionTag));
    }
    return this;
  }

  public TemplateDefinitionRecord setVersionTag(final DirectBuffer versionTag) {
    versionTagProp.setValue(versionTag);
    return this;
  }

  @Override
  public long getDeploymentId() {
    return deploymentIdProp.getValue();
  }

  public TemplateDefinitionRecord setDeploymentId(final long deploymentId) {
    deploymentIdProp.setValue(deploymentId);
    return this;
  }

  @Override
  public long getResourceDefinitionId() {
    return resourceDefinitionIdProp.getValue();
  }

  public TemplateDefinitionRecord setResourceDefinitionId(final long resourceDefinitionId) {
    resourceDefinitionIdProp.setValue(resourceDefinitionId);
    return this;
  }

  @Override
  public String getResourceDefinitionName() {
    return bufferAsString(resourceDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getResourceDefinitionNameBuffer() {
    return resourceDefinitionNameProp.getValue();
  }

  public TemplateDefinitionRecord setResourceDefinitionName(final String resourceName) {
    if (resourceName != null) {
      resourceDefinitionNameProp.setValue(wrapString(resourceName));
    }
    return this;
  }

  public TemplateDefinitionRecord setResourceDefinitionName(final DirectBuffer resourceName) {
    resourceDefinitionNameProp.setValue(resourceName);
    return this;
  }

  @Override
  public byte[] getChecksum() {
    return bufferAsArray(checksumProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getChecksumBuffer() {
    return checksumProp.getValue();
  }

  public TemplateDefinitionRecord setChecksum(
      final DirectBuffer checksum, final int offset, final int length) {
    checksumProp.setValue(checksum, offset, length);
    return this;
  }

  public TemplateDefinitionRecord setChecksum(final byte[] checksum) {
    checksumProp.setValue(BufferUtil.wrapArray(checksum));
    return this;
  }

  @Override
  public byte[] getResource() {
    return bufferAsArray(resourceProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getResourceBuffer() {
    return resourceProp.getValue();
  }

  public TemplateDefinitionRecord setResource(
      final DirectBuffer resource, final int offset, final int length) {
    resourceProp.setValue(resource, offset, length);
    return this;
  }

  public TemplateDefinitionRecord setResource(final byte[] resource) {
    resourceProp.setValue(BufferUtil.wrapArray(resource));
    return this;
  }

  @Override
  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public TemplateDefinitionRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public TemplateDefinitionRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  public Map<String, Object> getExtendedData() {
    return convertToMap(extendedDataProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getExtendedDataBuffer() {
    return extendedDataProp.getValue();
  }

  public TemplateDefinitionRecord setExtendedData(final Map<String, Object> extendedData) {
    extendedDataProp.setValue(wrapArray(convertToMsgPack(extendedData)));
    return this;
  }

  public TemplateDefinitionRecord setExtendedData(final DirectBuffer extendedData) {
    extendedDataProp.setValue(extendedData);
    return this;
  }

  @Override
  protected TemplateDefinitionRecord newRecord() {
    return new TemplateDefinitionRecord();
  }
}
