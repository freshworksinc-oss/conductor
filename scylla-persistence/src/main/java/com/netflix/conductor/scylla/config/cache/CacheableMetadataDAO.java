/*
 * Copyright 2022 Conductor Authors.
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
package com.netflix.conductor.scylla.config.cache;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;

import com.netflix.conductor.annotations.Trace;
import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDefSummary;
import com.netflix.conductor.common.run.SearchResult;
import com.netflix.conductor.dao.MetadataDAO;
import com.netflix.conductor.dao.OwnerScopedMetadataDAO;
import com.netflix.conductor.dao.PaginatedMetadataDAO;
import com.netflix.conductor.dao.WorkflowDefIndexDAO;
import com.netflix.conductor.metrics.Monitors;
import com.netflix.conductor.scylla.config.ScyllaProperties;
import com.netflix.conductor.scylla.dao.ScyllaMetadataDAO;

import jakarta.annotation.PostConstruct;

import static com.netflix.conductor.scylla.config.cache.CachingConfig.TASK_DEF_CACHE;

@Trace
public class CacheableMetadataDAO
        implements MetadataDAO, PaginatedMetadataDAO, WorkflowDefIndexDAO, OwnerScopedMetadataDAO {

    private static final String CLASS_NAME = CacheableMetadataDAO.class.getSimpleName();

    private static final Logger LOGGER = LoggerFactory.getLogger(CacheableMetadataDAO.class);

    private final ScyllaMetadataDAO scyllaMetadataDAO;
    private final ScyllaProperties properties;

    private final CacheManager cacheManager;

    public CacheableMetadataDAO(
            ScyllaMetadataDAO scyllaMetadataDAO,
            ScyllaProperties properties,
            CacheManager cacheManager) {
        this.scyllaMetadataDAO = scyllaMetadataDAO;
        this.properties = properties;
        this.cacheManager = cacheManager;
    }

    @PostConstruct
    public void scheduleCacheRefresh() {
        long cacheRefreshTime = properties.getTaskDefCacheRefreshInterval().getSeconds();
        Executors.newSingleThreadScheduledExecutor()
                .scheduleWithFixedDelay(
                        this::refreshTaskDefsCache, 0, cacheRefreshTime, TimeUnit.SECONDS);
        LOGGER.info(
                "Scheduled cache refresh for Task Definitions, every {} seconds", cacheRefreshTime);
    }

    @Override
    @CachePut(value = TASK_DEF_CACHE, key = "#p0.name")
    public TaskDef createTaskDef(TaskDef taskDef) {
        scyllaMetadataDAO.createTaskDef(taskDef);
        return taskDef;
    }

    @Override
    @CachePut(value = TASK_DEF_CACHE, key = "#p0.name")
    public TaskDef updateTaskDef(TaskDef taskDef) {
        return scyllaMetadataDAO.updateTaskDef(taskDef);
    }

    @Override
    @Cacheable(TASK_DEF_CACHE)
    public TaskDef getTaskDef(String name) {
        return scyllaMetadataDAO.getTaskDef(name);
    }

    @Override
    public List<TaskDef> getAllTaskDefs() {
        Object nativeCache = cacheManager.getCache(TASK_DEF_CACHE).getNativeCache();
        if (nativeCache != null && nativeCache instanceof ConcurrentHashMap) {
            ConcurrentHashMap cacheMap = (ConcurrentHashMap) nativeCache;
            if (!cacheMap.isEmpty()) {
                List<TaskDef> taskDefs = new ArrayList<>();
                cacheMap.values().stream()
                        .filter(element -> element != null && element instanceof TaskDef)
                        .forEach(element -> taskDefs.add((TaskDef) element));
                return taskDefs;
            }
        }

        return refreshTaskDefsCache();
    }

    @Override
    @CacheEvict(TASK_DEF_CACHE)
    public void removeTaskDef(String name) {
        scyllaMetadataDAO.removeTaskDef(name);
    }

    @Override
    public void createWorkflowDef(WorkflowDef workflowDef) {
        scyllaMetadataDAO.createWorkflowDef(workflowDef);
    }

    @Override
    public void updateWorkflowDef(WorkflowDef workflowDef) {
        scyllaMetadataDAO.updateWorkflowDef(workflowDef);
    }

    @Override
    public Optional<WorkflowDef> getLatestWorkflowDef(String name) {
        return scyllaMetadataDAO.getLatestWorkflowDef(name);
    }

    @Override
    public Optional<WorkflowDef> getWorkflowDef(String name, int version) {
        return scyllaMetadataDAO.getWorkflowDef(name, version);
    }

    @Override
    public void removeWorkflowDef(String name, Integer version) {
        scyllaMetadataDAO.removeWorkflowDef(name, version);
    }

    @Override
    public List<WorkflowDef> getAllWorkflowDefs() {
        return scyllaMetadataDAO.getAllWorkflowDefs();
    }

    @Override
    public List<WorkflowDef> getAllWorkflowDefsLatestVersions() {
        return scyllaMetadataDAO.getAllWorkflowDefsLatestVersions();
    }

    // The listings below must reach ScyllaMetadataDAO's own index-based versions. Without these
    // overrides the MetadataDAO defaults would read every definition through getAllWorkflowDefs().

    @Override
    public List<String> getWorkflowNames() {
        return scyllaMetadataDAO.getWorkflowNames();
    }

    @Override
    public List<WorkflowDefSummary> getWorkflowVersions(String name) {
        return scyllaMetadataDAO.getWorkflowVersions(name);
    }

    @Override
    public List<WorkflowDef> getWorkflowDefsByName(String name) {
        return scyllaMetadataDAO.getWorkflowDefsByName(name);
    }

    @Override
    public Map<String, ? extends Iterable<WorkflowDefSummary>> getWorkflowNamesAndVersions() {
        return scyllaMetadataDAO.getWorkflowNamesAndVersions();
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersions(int start, int size) {
        return scyllaMetadataDAO.searchWorkflowDefsLatestVersions(start, size);
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersions(
            int start, int size, String filterField, String filterValue) {
        return scyllaMetadataDAO.searchWorkflowDefsLatestVersions(
                start, size, filterField, filterValue);
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersions(
            int start, int size, String filterField, String filterValue, String classifier) {
        return scyllaMetadataDAO.searchWorkflowDefsLatestVersions(
                start, size, filterField, filterValue, classifier);
    }

    // Tenant (ownerApp) listings: without these the tenant DAO would filter every definition.

    @Override
    public List<String> getWorkflowNamesByOwner(String ownerApp) {
        return scyllaMetadataDAO.getWorkflowNamesByOwner(ownerApp);
    }

    @Override
    public List<WorkflowDef> getWorkflowDefsLatestVersionsByOwner(String ownerApp) {
        return scyllaMetadataDAO.getWorkflowDefsLatestVersionsByOwner(ownerApp);
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersionsByOwner(
            String ownerApp, int start, int size, String filterField, String filterValue) {
        return scyllaMetadataDAO.searchWorkflowDefsLatestVersionsByOwner(
                ownerApp, start, size, filterField, filterValue);
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersionsByOwner(
            String ownerApp,
            int start,
            int size,
            String filterField,
            String filterValue,
            String classifier) {
        return scyllaMetadataDAO.searchWorkflowDefsLatestVersionsByOwner(
                ownerApp, start, size, filterField, filterValue, classifier);
    }

    @Override
    public List<WorkflowDef> getWorkflowDefsByOwner(String ownerApp) {
        return scyllaMetadataDAO.getWorkflowDefsByOwner(ownerApp);
    }

    private List<TaskDef> refreshTaskDefsCache() {
        try {
            Cache taskDefsCache = cacheManager.getCache(TASK_DEF_CACHE);
            taskDefsCache.clear();
            List<TaskDef> taskDefs = scyllaMetadataDAO.getAllTaskDefs();
            taskDefs.forEach(taskDef -> taskDefsCache.put(taskDef.getName(), taskDef));
            LOGGER.debug("Refreshed task defs, total num: " + taskDefs.size());
            return taskDefs;
        } catch (Exception e) {
            Monitors.error(CLASS_NAME, "refreshTaskDefs");
            LOGGER.error("refresh TaskDefs failed ", e);
        }
        return Collections.emptyList();
    }
}
