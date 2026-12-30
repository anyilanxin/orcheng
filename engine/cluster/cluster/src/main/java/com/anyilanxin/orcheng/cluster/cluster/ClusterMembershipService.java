/*
 * Copyright 2014-present Open Networking Foundation
 * Copyright © 2020 camunda services GmbH (info@camunda.com)
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.cluster.cluster;

import com.anyilanxin.orcheng.cluster.utils.event.ListenerService;
import com.anyilanxin.orcheng.cluster.utils.net.Address;
import java.util.Set;

/** Service for obtaining information about the individual members within the cluster. */
public interface ClusterMembershipService
    extends ListenerService<ClusterMembershipEvent, ClusterMembershipEventListener> {

  /**
   * Returns the local member.
   *
   * @return local member
   */
  Member getLocalMember();

  /**
   * Returns the set of current cluster members.
   *
   * @return set of cluster members
   */
  Set<Member> getMembers();

  /**
   * Returns the members that take on the given role (local member included).
   *
   * <p>Roles travel with the SWIM member record, so every node sees remote members' roles. Role
   * names are plain strings: the cluster layer binds to no enum, callers pass the names of their
   * own role vocabulary.
   *
   * @param role the role name
   * @return the members taking on the role
   */
  Set<Member> getMembers(String role);

  /**
   * Returns the ids of the members that take on the given role.
   *
   * @param role the role name
   * @return the ids of the members taking on the role
   */
  Set<MemberId> getMemberIds(String role);

  /**
   * Returns the specified member.
   *
   * @param memberId the member identifier
   * @return the member or {@code null} if no node with the given identifier exists
   */
  Member getMember(MemberId memberId);

  /**
   * Returns a member by address.
   *
   * @param address the member address
   * @return the member or {@code null} if no member with the given address could be found
   */
  default Member getMember(final Address address) {
    return getMembers().stream()
        .filter(member -> member.address().equals(address))
        .findFirst()
        .orElse(null);
  }
}
