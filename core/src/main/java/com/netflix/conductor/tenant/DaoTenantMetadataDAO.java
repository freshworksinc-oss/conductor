/*
 * Copyright 2026 Conductor Authors.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.netflix.conductor.tenant;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import com.netflix.conductor.common.metadata.Auditable;
import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDefSummary;
import com.netflix.conductor.common.run.SearchResult;
import com.netflix.conductor.core.exception.NotFoundException;
import com.netflix.conductor.dao.MetadataDAO;
import com.netflix.conductor.dao.OwnerScopedMetadataDAO;
import com.netflix.conductor.dao.WorkflowDefIndexDAO;

/**
 * Tenant-scoped definitions on top of the persistence's own {@link MetadataDAO}, so it works with
 * any database (Scylla) and needs no Postgres. A definition is the tenant's when its {@code
 * ownerApp} equals the tenant id exactly, the same rule as {@link PostgresTenantMetadataDAO}. Used
 * when {@code conductor.db.type} is not {@code postgres}.
 *
 * <p>When the persistence implements {@link OwnerScopedMetadataDAO} (Scylla), the workflow listings
 * come from its per-owner view: a lookup, and a page reads nothing beyond it. Otherwise definitions
 * are read through {@link MetadataDAO} on each call and filtered in memory, the same cost as the
 * unfiltered {@code /api/metadata} listing.
 *
 * <p>Ownership of a name follows its latest version. The all-versions listing returns the tenant's
 * own versions of those names, so a tenant's old version of a name whose latest belongs to someone
 * else is not listed (as {@link #getWorkflowVersionsByTenant} already did).
 */
public class DaoTenantMetadataDAO implements TenantMetadataDAO {

    private static final Comparator<WorkflowDef> BY_NAME_THEN_VERSION =
            Comparator.comparing(WorkflowDef::getName).thenComparingInt(WorkflowDef::getVersion);

    private final MetadataDAO metadataDAO;

    /** The persistence's per-owner listing when it has one (Scylla), else null. */
    private final OwnerScopedMetadataDAO ownerScoped;

    public DaoTenantMetadataDAO(MetadataDAO metadataDAO) {
        this.metadataDAO = metadataDAO;
        this.ownerScoped =
                metadataDAO instanceof OwnerScopedMetadataDAO
                        ? (OwnerScopedMetadataDAO) metadataDAO
                        : null;
    }

    @Override
    public List<WorkflowDef> getWorkflowDefsByTenant(String tenantId) {
        if (ownerScoped != null) {
            // only the tenant's names are read, not every version of every tenant
            return tenantId == null ? List.of() : ownerScoped.getWorkflowDefsByOwner(tenantId);
        }
        return owned(tenantId, metadataDAO.getAllWorkflowDefs()).stream()
                .sorted(BY_NAME_THEN_VERSION)
                .collect(Collectors.toList());
    }

    @Override
    public List<WorkflowDef> getWorkflowDefsByNameAndTenant(String tenantId, String name) {
        // The same rule as getWorkflowDefsByTenant and getWorkflowVersionsByTenant: the name is the
        // tenant's when its latest version is, and then only the tenant's own versions are listed.
        List<WorkflowDef> defs = metadataDAO.getWorkflowDefsByName(name);
        if (defs == null || defs.isEmpty()) {
            return List.of();
        }
        WorkflowDef latest =
                defs.stream().max(Comparator.comparingInt(WorkflowDef::getVersion)).get();
        if (!isOwnedBy(tenantId, latest)) {
            return List.of();
        }
        return owned(tenantId, defs).stream()
                .sorted(BY_NAME_THEN_VERSION)
                .collect(Collectors.toList());
    }

    @Override
    public List<WorkflowDef> getWorkflowDefsLatestVersionsByTenant(String tenantId) {
        if (ownerScoped != null) {
            return tenantId == null
                    ? List.of()
                    : ownerScoped.getWorkflowDefsLatestVersionsByOwner(tenantId);
        }
        return owned(tenantId, metadataDAO.getAllWorkflowDefsLatestVersions()).stream()
                .sorted(Comparator.comparing(WorkflowDef::getName))
                .collect(Collectors.toList());
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersionsByTenant(
            String tenantId, int start, int size, String filterField, String filterValue) {
        if (ownerScoped != null) {
            if (tenantId == null) {
                return new SearchResult<>(0, List.of());
            }
            return ownerScoped.searchWorkflowDefsLatestVersionsByOwner(
                    tenantId, start, size, filterField, filterValue);
        }
        return TenantMetadataDAO.super.searchWorkflowDefsLatestVersionsByTenant(
                tenantId, start, size, filterField, filterValue);
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersionsByTenant(
            String tenantId,
            int start,
            int size,
            String filterField,
            String filterValue,
            String classifier) {
        if (ownerScoped != null) {
            if (tenantId == null) {
                return new SearchResult<>(0, List.of());
            }
            // the same page as the untenanted listing, scoped to the tenant's names
            return ownerScoped.searchWorkflowDefsLatestVersionsByOwner(
                    tenantId, start, size, filterField, filterValue, classifier);
        }
        return TenantMetadataDAO.super.searchWorkflowDefsLatestVersionsByTenant(
                tenantId, start, size, filterField, filterValue, classifier);
    }

    @Override
    public Map<String, List<WorkflowDefSummary>> getWorkflowNamesAndVersionsByTenant(
            String tenantId) {
        // The tenant owns a name when its latest version is the tenant's; the versions then come
        // from the persistence's names-and-versions listing (an index on Scylla), not from
        // reading every definition.
        Set<String> names = new HashSet<>(getWorkflowNamesByTenant(tenantId));
        Map<String, List<WorkflowDefSummary>> result = new LinkedHashMap<>();
        Map<String, ? extends Iterable<WorkflowDefSummary>> all = namesAndVersions();
        if (all == null) {
            return result;
        }
        all.forEach(
                (name, versions) -> {
                    if (names.contains(name)) {
                        List<WorkflowDefSummary> list = new ArrayList<>();
                        versions.forEach(list::add);
                        result.put(name, list);
                    }
                });
        return result;
    }

    @Override
    public Optional<WorkflowDef> getWorkflowDef(String tenantId, String name, Integer version) {
        Optional<WorkflowDef> def =
                version != null
                        ? metadataDAO.getWorkflowDef(name, version)
                        : metadataDAO.getLatestWorkflowDef(name);
        return def.filter(d -> isOwnedBy(tenantId, d));
    }

    @Override
    public List<WorkflowDefSummary> getWorkflowVersionsByTenant(String tenantId, String name) {
        // owned when the latest version is the tenant's, then the persistence's own version list
        Optional<WorkflowDef> latest = metadataDAO.getLatestWorkflowDef(name);
        if (latest.isEmpty() || !isOwnedBy(tenantId, latest.get())) {
            return List.of();
        }
        return metadataDAO.getWorkflowVersions(name);
    }

    @Override
    public List<String> getWorkflowNamesByTenant(String tenantId) {
        if (ownerScoped != null) {
            return tenantId == null ? List.of() : ownerScoped.getWorkflowNamesByOwner(tenantId);
        }
        return owned(tenantId, metadataDAO.getAllWorkflowDefsLatestVersions()).stream()
                .map(WorkflowDef::getName)
                .distinct()
                .sorted()
                .collect(Collectors.toList());
    }

    @Override
    public List<TaskDef> getTaskDefsByTenant(String tenantId) {
        return owned(tenantId, metadataDAO.getAllTaskDefs()).stream()
                .sorted(Comparator.comparing(TaskDef::getName))
                .collect(Collectors.toList());
    }

    @Override
    public Optional<TaskDef> getTaskDef(String tenantId, String name) {
        try {
            return Optional.ofNullable(metadataDAO.getTaskDef(name))
                    .filter(d -> isOwnedBy(tenantId, d));
        } catch (NotFoundException e) {
            // some persistences throw instead of returning null
            return Optional.empty();
        }
    }

    /** From the persistence's index when it has one, else from reading the definitions. */
    private Map<String, ? extends Iterable<WorkflowDefSummary>> namesAndVersions() {
        if (metadataDAO instanceof WorkflowDefIndexDAO) {
            return ((WorkflowDefIndexDAO) metadataDAO).getWorkflowNamesAndVersions();
        }
        Map<String, java.util.TreeSet<WorkflowDefSummary>> byName = new java.util.TreeMap<>();
        List<WorkflowDef> defs = metadataDAO.getAllWorkflowDefs();
        if (defs != null) {
            for (WorkflowDef def : defs) {
                byName.computeIfAbsent(def.getName(), k -> new java.util.TreeSet<>())
                        .add(summary(def));
            }
        }
        return byName;
    }

    private static boolean isOwnedBy(String tenantId, Auditable def) {
        return tenantId != null && tenantId.equals(def.getOwnerApp());
    }

    private static <T extends Auditable> List<T> owned(String tenantId, List<T> defs) {
        if (defs == null) {
            return List.of();
        }
        return defs.stream().filter(d -> isOwnedBy(tenantId, d)).collect(Collectors.toList());
    }

    private static WorkflowDefSummary summary(WorkflowDef def) {
        WorkflowDefSummary summary = new WorkflowDefSummary();
        summary.setName(def.getName());
        summary.setVersion(def.getVersion());
        summary.setCreateTime(def.getCreateTime());
        return summary;
    }
}
