/*
 * Copyright 2025, AutoMQ HK Limited.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kafka.clients.admin;

import java.util.Objects;

public class UpdateGroupSpec {
    private String linkId;
    private boolean promoted;
    private boolean force;

    public UpdateGroupSpec linkId(String linkId) {
        this.linkId = linkId;
        return this;
    }

    public UpdateGroupSpec promoted(boolean promoted) {
        this.promoted = promoted;
        return this;
    }

    /** Requests forced promotion when {@link #promoted()} is true. Requires broker support. */
    public UpdateGroupSpec force(boolean force) {
        this.force = force;
        return this;
    }

    public String linkId() {
        return linkId;
    }

    public boolean promoted() {
        return promoted;
    }

    /** Returns whether forced promotion was requested. Defaults to false. */
    public boolean force() {
        return force;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        UpdateGroupSpec spec = (UpdateGroupSpec) o;
        return promoted == spec.promoted && force == spec.force && Objects.equals(linkId, spec.linkId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(linkId, promoted, force);
    }

    @Override
    public String toString() {
        return "UpdateGroupsSpec{" +
            "linkId='" + linkId + '\'' +
            ", promoted=" + promoted +
            ", force=" + force +
            '}';
    }
}
