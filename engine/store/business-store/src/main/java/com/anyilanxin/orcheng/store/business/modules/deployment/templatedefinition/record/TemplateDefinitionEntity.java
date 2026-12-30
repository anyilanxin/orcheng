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
package com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.record;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.*;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.store.business.core.types.StoreValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.BinaryProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 模板定义实体（模板 JSON 字节由资源定义列族承载，此处只落定义元数据）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class TemplateDefinitionEntity extends UnpackedObject implements StoreValue {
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
  private final StringProperty tenantIdProp =
      new StringProperty(10, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final BinaryProperty extendedDataProp =
      new BinaryProperty(11, "EXTENDED_DATA", new UnsafeBuffer());

  public TemplateDefinitionEntity() {
    super(11);
    // formatting:off
    declareProperty(templateDefinitionIdProp)
        .declareProperty(templateDefinitionKeyProp)
        .declareProperty(templateDefinitionNameProp)
        .declareProperty(templateDefinitionVersionProp)
        .declareProperty(versionTagProp)
        .declareProperty(deploymentIdProp)
        .declareProperty(resourceDefinitionIdProp)
        .declareProperty(resourceDefinitionNameProp)
        .declareProperty(checksumProp)
        .declareProperty(tenantIdProp)
        .declareProperty(extendedDataProp);
    // formatting:on
  }

  public void wrap(final TemplateDefinitionRecord record) {
    reset();
    setTemplateDefinitionId(record.getTemplateDefinitionId())
        .setTemplateDefinitionKey(record.getTemplateDefinitionKeyBuffer())
        .setTemplateDefinitionName(record.getTemplateDefinitionNameBuffer())
        .setTemplateDefinitionVersion(record.getTemplateDefinitionVersion())
        .setVersionTag(record.getVersionTagBuffer())
        .setDeploymentId(record.getDeploymentId())
        .setResourceDefinitionId(record.getResourceDefinitionId())
        .setResourceDefinitionName(record.getResourceDefinitionNameBuffer())
        .setChecksum(record.getChecksumBuffer())
        .setTenantId(record.getTenantIdBuffer())
        .setExtendedData(record.getExtendedDataBuffer());
  }

  public TemplateDefinitionRecord unwrap(final TemplateDefinitionRecord record) {
    record.reset();
    return record
        .setTemplateDefinitionId(getTemplateDefinitionId())
        .setTemplateDefinitionKey(getTemplateDefinitionKeyBuffer())
        .setTemplateDefinitionName(getTemplateDefinitionNameBuffer())
        .setTemplateDefinitionVersion(getTemplateDefinitionVersion())
        .setVersionTag(getVersionTagBuffer())
        .setDeploymentId(getDeploymentId())
        .setResourceDefinitionId(getResourceDefinitionId())
        .setResourceDefinitionName(getResourceDefinitionNameBuffer())
        .setChecksum(getChecksumBuffer(), 0, getChecksumBuffer().capacity())
        .setTenantId(getTenantIdBuffer())
        .setExtendedData(getExtendedDataBuffer());
  }

  public long getTemplateDefinitionId() {
    return templateDefinitionIdProp.getValue();
  }

  public TemplateDefinitionEntity setTemplateDefinitionId(final long templateDefinitionId) {
    templateDefinitionIdProp.setValue(templateDefinitionId);
    return this;
  }

  public String getTemplateDefinitionKey() {
    return bufferAsString(templateDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTemplateDefinitionKeyBuffer() {
    return templateDefinitionKeyProp.getValue();
  }

  public TemplateDefinitionEntity setTemplateDefinitionKey(final DirectBuffer key) {
    templateDefinitionKeyProp.setValue(key);
    return this;
  }

  public String getTemplateDefinitionName() {
    return bufferAsString(templateDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTemplateDefinitionNameBuffer() {
    return templateDefinitionNameProp.getValue();
  }

  public TemplateDefinitionEntity setTemplateDefinitionName(final DirectBuffer name) {
    templateDefinitionNameProp.setValue(name);
    return this;
  }

  public int getTemplateDefinitionVersion() {
    return templateDefinitionVersionProp.getValue();
  }

  public TemplateDefinitionEntity setTemplateDefinitionVersion(final int version) {
    templateDefinitionVersionProp.setValue(version);
    return this;
  }

  public String getVersionTag() {
    return bufferAsString(versionTagProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVersionTagBuffer() {
    return versionTagProp.getValue();
  }

  public TemplateDefinitionEntity setVersionTag(final DirectBuffer versionTag) {
    versionTagProp.setValue(versionTag);
    return this;
  }

  public long getDeploymentId() {
    return deploymentIdProp.getValue();
  }

  public TemplateDefinitionEntity setDeploymentId(final long deploymentId) {
    deploymentIdProp.setValue(deploymentId);
    return this;
  }

  public long getResourceDefinitionId() {
    return resourceDefinitionIdProp.getValue();
  }

  public TemplateDefinitionEntity setResourceDefinitionId(final long resourceDefinitionId) {
    resourceDefinitionIdProp.setValue(resourceDefinitionId);
    return this;
  }

  public String getResourceDefinitionName() {
    return bufferAsString(resourceDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getResourceDefinitionNameBuffer() {
    return resourceDefinitionNameProp.getValue();
  }

  public TemplateDefinitionEntity setResourceDefinitionName(final DirectBuffer resourceName) {
    resourceDefinitionNameProp.setValue(resourceName);
    return this;
  }

  @JsonIgnore
  public DirectBuffer getChecksumBuffer() {
    return checksumProp.getValue();
  }

  public TemplateDefinitionEntity setChecksum(final DirectBuffer checksum) {
    checksumProp.setValue(checksum);
    return this;
  }

  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public TemplateDefinitionEntity setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  public TemplateDefinitionEntity setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  @JsonIgnore
  public DirectBuffer getExtendedDataBuffer() {
    return extendedDataProp.getValue();
  }

  public TemplateDefinitionEntity setExtendedData(final DirectBuffer extendedData) {
    if (extendedData != null) {
      extendedDataProp.setValue(extendedData, 0, extendedData.capacity());
    }
    return this;
  }
}
