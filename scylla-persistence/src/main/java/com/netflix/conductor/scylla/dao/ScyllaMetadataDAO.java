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
package com.netflix.conductor.scylla.dao;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import org.apache.commons.lang3.tuple.ImmutablePair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.netflix.conductor.annotations.Trace;
import com.netflix.conductor.annotations.VisibleForTesting;
import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowClassifier;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDefSummary;
import com.netflix.conductor.common.run.SearchResult;
import com.netflix.conductor.core.exception.ConflictException;
import com.netflix.conductor.core.exception.TransientException;
import com.netflix.conductor.dao.MetadataDAO;
import com.netflix.conductor.dao.OwnerScopedMetadataDAO;
import com.netflix.conductor.dao.PaginatedMetadataDAO;
import com.netflix.conductor.dao.WorkflowDefIndexDAO;
import com.netflix.conductor.metrics.Monitors;
import com.netflix.conductor.scylla.config.ScyllaProperties;
import com.netflix.conductor.scylla.util.Statements;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.DriverException;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;

import static com.netflix.conductor.common.metadata.tasks.TaskDef.ONE_HOUR;
import static com.netflix.conductor.scylla.util.Constants.TASK_DEFINITION_KEY;
import static com.netflix.conductor.scylla.util.Constants.TASK_DEFS_KEY;
import static com.netflix.conductor.scylla.util.Constants.WORKFLOW_DEFINITION_KEY;
import static com.netflix.conductor.scylla.util.Constants.WORKFLOW_DEF_INDEX_KEY;
import static com.netflix.conductor.scylla.util.Constants.WORKFLOW_DEF_NAME_VERSION_KEY;

@Trace
public class ScyllaMetadataDAO extends ScyllaBaseDAO
        implements MetadataDAO, PaginatedMetadataDAO, WorkflowDefIndexDAO, OwnerScopedMetadataDAO {

    private static final Logger LOGGER = LoggerFactory.getLogger(ScyllaMetadataDAO.class);
    private static final String CLASS_NAME = ScyllaMetadataDAO.class.getSimpleName();
    private static final String INDEX_DELIMITER = "/";

    /** Definitions read at the same time when many are needed (a window, not all at once). */
    private static final int READ_CONCURRENCY = 32;

    private final WorkflowDefIndex defIndex;
    private final PreparedStatement selectLatestWorkflowDefByNameStatement;

    private final PreparedStatement insertWorkflowDefStatement;
    private final PreparedStatement insertWorkflowDefVersionIndexStatement;
    private final PreparedStatement insertTaskDefStatement;

    private final PreparedStatement selectWorkflowDefStatement;
    private final PreparedStatement selectAllWorkflowDefVersionsByNameStatement;
    private final PreparedStatement selectAllWorkflowDefsStatement;
    private final PreparedStatement selectTaskDefStatement;
    private final PreparedStatement selectAllTaskDefsStatement;

    private final PreparedStatement selectAllWorkflowDefsLatestVersionsStatement;
    private final PreparedStatement updateWorkflowDefStatement;

    private final PreparedStatement deleteWorkflowDefStatement;
    private final PreparedStatement deleteWorkflowDefIndexStatement;
    private final PreparedStatement deleteTaskDefStatement;

    public ScyllaMetadataDAO(
            Session session,
            ObjectMapper objectMapper,
            ScyllaProperties properties,
            Statements statements) {
        super(session, objectMapper, properties);

        this.insertWorkflowDefStatement =
                session.prepare(statements.getInsertWorkflowDefStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());
        this.insertWorkflowDefVersionIndexStatement =
                session.prepare(statements.getInsertWorkflowDefVersionIndexStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());
        this.insertTaskDefStatement =
                session.prepare(statements.getInsertTaskDefStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());

        this.selectWorkflowDefStatement =
                session.prepare(statements.getSelectWorkflowDefStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());
        this.selectAllWorkflowDefVersionsByNameStatement =
                session.prepare(statements.getSelectAllWorkflowDefVersionsByNameStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());
        this.selectAllWorkflowDefsStatement =
                session.prepare(statements.getSelectAllWorkflowDefsStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());
        this.selectTaskDefStatement =
                session.prepare(statements.getSelectTaskDefStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());
        this.selectAllTaskDefsStatement =
                session.prepare(statements.getSelectAllTaskDefsStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());
        this.selectAllWorkflowDefsLatestVersionsStatement =
                session.prepare(statements.getSelectAllWorkflowDefsLatestVersionsStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());

        this.updateWorkflowDefStatement =
                session.prepare(statements.getUpdateWorkflowDefStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());

        this.deleteWorkflowDefStatement =
                session.prepare(statements.getDeleteWorkflowDefStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());
        this.deleteWorkflowDefIndexStatement =
                session.prepare(statements.getDeleteWorkflowDefIndexStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());
        this.deleteTaskDefStatement =
                session.prepare(statements.getDeleteTaskDefStatement())
                        .setConsistencyLevel(properties.getWriteConsistencyLevel());
        this.selectLatestWorkflowDefByNameStatement =
                session.prepare(statements.getSelectLatestWorkflowDefByNameStatement())
                        .setConsistencyLevel(properties.getReadConsistencyLevel());
        this.defIndex =
                new WorkflowDefIndex(
                        this::loadIndexEntries,
                        properties.getWorkflowDefIndexCacheTtl().toMillis(),
                        System::currentTimeMillis);
    }

    @Override
    public TaskDef createTaskDef(TaskDef taskDef) {
        return insertOrUpdateTaskDef(taskDef);
    }

    @Override
    public TaskDef updateTaskDef(TaskDef taskDef) {
        return insertOrUpdateTaskDef(taskDef);
    }

    @Override
    public TaskDef getTaskDef(String name) {
        return getTaskDefFromDB(name);
    }

    @Override
    public List<TaskDef> getAllTaskDefs() {
        return getAllTaskDefsFromDB();
    }

    @Override
    public void removeTaskDef(String name) {
        try {
            recordCassandraDaoRequests("removeTaskDef");
            session.execute(deleteTaskDefStatement.bind(name));
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "removeTaskDef");
            String errorMsg = String.format("Failed to remove task definition: %s", name);
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @Override
    public void createWorkflowDef(WorkflowDef workflowDef) {
        try {
            String workflowDefinition = toJson(workflowDef);
            if (!session.execute(
                            insertWorkflowDefStatement.bind(
                                    workflowDef.getName(),
                                    workflowDef.getVersion(),
                                    workflowDefinition))
                    .wasApplied()) {
                throw new ConflictException(
                        "Workflow: %s, version: %s already exists!",
                        workflowDef.getName(), workflowDef.getVersion());
            }
            String workflowDefIndex =
                    getWorkflowDefIndexValue(workflowDef.getName(), workflowDef.getVersion());
            session.execute(
                    insertWorkflowDefVersionIndexStatement.bind(
                            workflowDefIndex, workflowDefIndex));
            defIndex.invalidate();
            recordCassandraDaoRequests("createWorkflowDef");
            recordCassandraDaoPayloadSize(
                    "createWorkflowDef", workflowDefinition.length(), "n/a", workflowDef.getName());
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "createWorkflowDef");
            String errorMsg =
                    String.format(
                            "Error creating workflow definition: %s/%d",
                            workflowDef.getName(), workflowDef.getVersion());
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @Override
    public void updateWorkflowDef(WorkflowDef workflowDef) {
        try {
            String workflowDefinition = toJson(workflowDef);
            session.execute(
                    updateWorkflowDefStatement.bind(
                            workflowDefinition, workflowDef.getName(), workflowDef.getVersion()));
            String workflowDefIndex =
                    getWorkflowDefIndexValue(workflowDef.getName(), workflowDef.getVersion());
            session.execute(
                    insertWorkflowDefVersionIndexStatement.bind(
                            workflowDefIndex, workflowDefIndex));
            defIndex.invalidate();
            recordCassandraDaoRequests("updateWorkflowDef");
            recordCassandraDaoPayloadSize(
                    "updateWorkflowDef", workflowDefinition.length(), "n/a", workflowDef.getName());
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "updateWorkflowDef");
            String errorMsg =
                    String.format(
                            "Error updating workflow definition: %s/%d",
                            workflowDef.getName(), workflowDef.getVersion());
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @Override
    public Optional<WorkflowDef> getLatestWorkflowDef(String name) {
        // One row: the highest version. (It used to read the JSON of every version of the name and
        // sort them, which is very heavy for a name with thousands of versions.)
        try {
            recordCassandraDaoRequests("getLatestWorkflowDef", "n/a", name);
            Row row = session.execute(selectLatestWorkflowDefByNameStatement.bind(name)).one();
            return Optional.ofNullable(row)
                    .map(r -> readValue(r.getString(WORKFLOW_DEFINITION_KEY), WorkflowDef.class));
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getLatestWorkflowDef");
            String errorMsg = String.format("Failed to get the latest workflow def: %s", name);
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @Override
    public Optional<WorkflowDef> getWorkflowDef(String name, int version) {
        try {
            recordCassandraDaoRequests("getWorkflowDef");
            ResultSet resultSet = session.execute(selectWorkflowDefStatement.bind(name, version));
            WorkflowDef workflowDef =
                    Optional.ofNullable(resultSet.one())
                            .map(
                                    row ->
                                            readValue(
                                                    row.getString(WORKFLOW_DEFINITION_KEY),
                                                    WorkflowDef.class))
                            .orElse(null);
            return Optional.ofNullable(workflowDef);
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getTaskDef");
            String errorMsg = String.format("Error fetching workflow def: %s/%d", name, version);
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @Override
    public void removeWorkflowDef(String name, Integer version) {
        try {
            session.execute(deleteWorkflowDefStatement.bind(name, version));
            session.execute(
                    deleteWorkflowDefIndexStatement.bind(
                            WORKFLOW_DEF_INDEX_KEY, getWorkflowDefIndexValue(name, version)));
            defIndex.invalidate();
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "removeWorkflowDef");
            String errorMsg =
                    String.format("Failed to remove workflow definition: %s/%d", name, version);
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @Override
    public List<WorkflowDef> getAllWorkflowDefs() {
        // Every version of every name: the caller asked for all of it. Read through a window of
        // concurrent queries instead of one query after another.
        WorkflowDefIndex.Snapshot index = defIndex.get();
        List<ImmutablePair<String, Integer>> keys = new ArrayList<>(index.entries());
        index.versionsByName()
                .forEach(
                        (name, versions) ->
                                versions.forEach(v -> keys.add(ImmutablePair.of(name, v))));
        return readWorkflowDefs(keys);
    }

    @Override
    public List<WorkflowDef> getAllWorkflowDefsLatestVersions() {
        return new ArrayList<>(latestDefs(defIndex.get()));
    }

    /**
     * The latest definition of every name, sorted by name. The newest version of each name comes
     * from the index; only those definitions are read (concurrently), and the result is kept with
     * the index until it expires or changes. Unmodifiable: callers copy before changing it.
     */
    private List<WorkflowDef> latestDefs(WorkflowDefIndex.Snapshot index) {
        List<WorkflowDef> cached = index.latestDefs();
        if (cached != null) {
            return cached;
        }
        List<WorkflowDef> defs =
                Collections.unmodifiableList(readWorkflowDefs(latestKeys(index, index.names())));
        index.latestDefs(defs);
        return defs;
    }

    /**
     * The {@link WorkflowDefIndex.LatestSummary} of every name, sorted by name: what both the
     * untenanted and the tenant listings filter and page on. Built once per index snapshot, from
     * the cached latest definitions when they are there, else by reading each name's latest
     * definition into a summary only (no {@link WorkflowDef}, no tasks kept).
     */
    private List<WorkflowDefIndex.LatestSummary> latestSummaries(WorkflowDefIndex.Snapshot index) {
        List<WorkflowDefIndex.LatestSummary> cached = index.latestSummaries();
        if (cached != null) {
            return cached;
        }
        List<WorkflowDefIndex.LatestSummary> summaries;
        List<WorkflowDef> defs = index.latestDefs();
        if (defs != null) {
            summaries = new ArrayList<>(defs.size());
            for (WorkflowDef def : defs) {
                summaries.add(
                        new WorkflowDefIndex.LatestSummary(
                                def.getName(),
                                def.getVersion(),
                                def.getOwnerApp(),
                                def.getOwnerEmail(),
                                def.getDescription(),
                                WorkflowClassifier.classifierOf(def)));
            }
        } else {
            summaries =
                    readDefinitions(
                            latestKeys(index, index.names()),
                            (key, json) -> {
                                SummaryFields f = readValue(json, SummaryFields.class);
                                return new WorkflowDefIndex.LatestSummary(
                                        key.getLeft(),
                                        key.getRight(),
                                        f.ownerApp,
                                        f.ownerEmail,
                                        f.description,
                                        WorkflowClassifier.classifierOf(f.metadata));
                            });
        }
        List<WorkflowDefIndex.LatestSummary> built = Collections.unmodifiableList(summaries);
        index.latestSummaries(built);
        return built;
    }

    /**
     * {@link #latestSummaries} grouped by {@code ownerApp}, each list sorted by name; built once
     * per index snapshot, so a tenant listing is a map lookup instead of a filter over every name.
     */
    private Map<String, List<WorkflowDefIndex.LatestSummary>> summariesByOwner(
            WorkflowDefIndex.Snapshot index) {
        Map<String, List<WorkflowDefIndex.LatestSummary>> cached = index.summariesByOwner();
        if (cached != null) {
            return cached;
        }
        Map<String, List<WorkflowDefIndex.LatestSummary>> byOwner = new HashMap<>();
        for (WorkflowDefIndex.LatestSummary s : latestSummaries(index)) { // in name order
            if (s.ownerApp() != null) {
                byOwner.computeIfAbsent(s.ownerApp(), k -> new ArrayList<>()).add(s);
            }
        }
        byOwner.replaceAll((owner, list) -> Collections.unmodifiableList(list));
        Map<String, List<WorkflowDefIndex.LatestSummary>> built =
                Collections.unmodifiableMap(byOwner);
        index.summariesByOwner(built);
        return built;
    }

    /** The summaries of the names whose latest version belongs to the owner, sorted by name. */
    private List<WorkflowDefIndex.LatestSummary> owned(
            WorkflowDefIndex.Snapshot index, String ownerApp) {
        if (ownerApp == null) {
            return List.of();
        }
        return summariesByOwner(index).getOrDefault(ownerApp, List.of());
    }

    @Override
    public List<String> getWorkflowNamesByOwner(String ownerApp) {
        List<WorkflowDefIndex.LatestSummary> owned = owned(defIndex.get(), ownerApp);
        List<String> names = new ArrayList<>(owned.size());
        owned.forEach(s -> names.add(s.name()));
        return names;
    }

    /** The owner's latest definitions: only the owner's names are read. */
    @Override
    public List<WorkflowDef> getWorkflowDefsLatestVersionsByOwner(String ownerApp) {
        WorkflowDefIndex.Snapshot index = defIndex.get();
        List<WorkflowDef> cached = index.latestDefs();
        if (cached != null) {
            List<WorkflowDef> out = new ArrayList<>();
            cached.forEach(
                    def -> {
                        if (ownerApp != null && ownerApp.equals(def.getOwnerApp())) {
                            out.add(def);
                        }
                    });
            return out;
        }
        return readWorkflowDefs(keysOf(owned(index, ownerApp)));
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersionsByOwner(
            String ownerApp, int start, int size, String filterField, String filterValue) {
        return searchWorkflowDefsLatestVersionsByOwner(
                ownerApp, start, size, filterField, filterValue, null);
    }

    /**
     * One page of the owner's latest definitions: the same page as {@link
     * #searchWorkflowDefsLatestVersions(int, int, String, String, String)}, over the owner's names
     * only. Only the page's definitions are read.
     */
    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersionsByOwner(
            String ownerApp,
            int start,
            int size,
            String filterField,
            String filterValue,
            String classifier) {
        if (ownerApp == null) {
            return new SearchResult<>(0, List.of());
        }
        return pageLatest(
                defIndex.get(), ownerApp, start, size, filterField, filterValue, classifier);
    }

    /**
     * Every version of the owner's names that the owner owns. Only those names' versions are read
     * (through the index, concurrently), not every definition of every tenant.
     */
    @Override
    public List<WorkflowDef> getWorkflowDefsByOwner(String ownerApp) {
        WorkflowDefIndex.Snapshot index = defIndex.get();
        List<ImmutablePair<String, Integer>> keys = new ArrayList<>();
        for (WorkflowDefIndex.LatestSummary latest : owned(index, ownerApp)) {
            String name = latest.name();
            index.versions(name).forEach(v -> keys.add(ImmutablePair.of(name, v)));
        }
        List<WorkflowDef> defs = readWorkflowDefs(keys); // name order, then ascending version
        defs.removeIf(def -> !ownerApp.equals(def.getOwnerApp()));
        return defs;
    }

    /** Names only, from the index: no definition is read. */
    @Override
    public List<String> getWorkflowNames() {
        return defIndex.get().names();
    }

    /** The versions of one name, from the index: no definition is read. */
    @Override
    public List<WorkflowDefSummary> getWorkflowVersions(String name) {
        List<WorkflowDefSummary> out = new ArrayList<>();
        for (int version : defIndex.get().versions(name)) {
            out.add(summary(name, version));
        }
        return out;
    }

    /** Every name with its versions, from the index: no definition is read. */
    @Override
    public Map<String, ? extends Iterable<WorkflowDefSummary>> getWorkflowNamesAndVersions() {
        Map<String, TreeSet<WorkflowDefSummary>> out = new java.util.TreeMap<>();
        defIndex.get()
                .versionsByName()
                .forEach(
                        (name, versions) -> {
                            TreeSet<WorkflowDefSummary> set = new TreeSet<>();
                            versions.forEach(v -> set.add(summary(name, v)));
                            out.put(name, set);
                        });
        return out;
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersions(int start, int size) {
        return searchWorkflowDefsLatestVersions(start, size, null, null, null);
    }

    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersions(
            int start, int size, String filterField, String filterValue) {
        return searchWorkflowDefsLatestVersions(start, size, filterField, filterValue, null);
    }

    /**
     * One page of the latest versions, sorted by name. Only the page's definitions are read; see
     * {@link #pageLatest}.
     */
    @Override
    public SearchResult<WorkflowDef> searchWorkflowDefsLatestVersions(
            int start, int size, String filterField, String filterValue, String classifier) {
        return pageLatest(defIndex.get(), null, start, size, filterField, filterValue, classifier);
    }

    /**
     * The one page builder behind both the untenanted ({@code ownerApp} null) and the tenant
     * listings, so they differ only in the names they start from.
     *
     * <ul>
     *   <li>No owner, classifier or filter on a field other than the name: the names come from the
     *       index alone; nothing is read before the page.
     *   <li>Otherwise: the names come from the {@link WorkflowDefIndex.LatestSummary summaries}
     *       (built once per index snapshot), filtered by owner, classifier and field.
     * </ul>
     *
     * Either way only the page's latest definitions are then read, concurrently. {@code totalHits}
     * is the count after the filters.
     */
    private SearchResult<WorkflowDef> pageLatest(
            WorkflowDefIndex.Snapshot index,
            String ownerApp,
            int start,
            int size,
            String filterField,
            String filterValue,
            String classifier) {
        boolean byValue = filterValue != null && !filterValue.isEmpty();
        boolean byClassifier = classifier != null && !classifier.isBlank();
        String wanted = byValue ? filterValue.toLowerCase(Locale.ROOT) : null;

        if (ownerApp == null && !byClassifier && (!byValue || isNameField(filterField))) {
            List<String> names = index.names();
            if (byValue) {
                names.removeIf(n -> !n.toLowerCase(Locale.ROOT).contains(wanted));
            }
            List<String> page = slice(names, start, size);
            return new SearchResult<>(names.size(), readWorkflowDefs(latestKeys(index, page)));
        }

        List<WorkflowDefIndex.LatestSummary> candidates =
                ownerApp != null ? owned(index, ownerApp) : latestSummaries(index);
        String wantedClassifier = byClassifier ? classifier.trim() : null;
        List<WorkflowDefIndex.LatestSummary> matches = new ArrayList<>();
        for (WorkflowDefIndex.LatestSummary s : candidates) {
            if (byClassifier && !wantedClassifier.equalsIgnoreCase(s.classifier())) {
                continue;
            }
            if (byValue) {
                String value = fieldOf(s, filterField);
                if (value == null || !value.toLowerCase(Locale.ROOT).contains(wanted)) {
                    continue;
                }
            }
            matches.add(s);
        }
        List<WorkflowDefIndex.LatestSummary> page = slice(matches, start, size);
        return new SearchResult<>(matches.size(), readWorkflowDefs(keysOf(page)));
    }

    private static <T> List<T> slice(List<T> list, int start, int size) {
        int from = Math.min(Math.max(start, 0), list.size());
        int to = (int) Math.min((long) from + Math.max(size, 0), list.size());
        return list.subList(from, to);
    }

    private static List<ImmutablePair<String, Integer>> keysOf(
            List<WorkflowDefIndex.LatestSummary> summaries) {
        List<ImmutablePair<String, Integer>> keys = new ArrayList<>(summaries.size());
        summaries.forEach(s -> keys.add(ImmutablePair.of(s.name(), s.version())));
        return keys;
    }

    /** The filter fields other than the name; anything else filters on the name. */
    private static boolean isNameField(String field) {
        return !"description".equals(field)
                && !"ownerEmail".equals(field)
                && !"ownerApp".equals(field);
    }

    private static String fieldOf(WorkflowDefIndex.LatestSummary s, String field) {
        switch (field == null ? "" : field) {
            case "description":
                return s.description();
            case "ownerEmail":
                return s.ownerEmail();
            case "ownerApp":
                return s.ownerApp();
            default:
                return s.name();
        }
    }

    /**
     * The top-level fields of a workflow definition that {@link WorkflowDefIndex.LatestSummary}
     * keeps; everything else in the JSON (tasks, schemas, ...) is skipped while parsing. Public
     * because Jackson Afterburner generates its deserializer in another class loader.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class SummaryFields {
        public String ownerApp;
        public String ownerEmail;
        public String description;
        public Map<String, Object> metadata;
    }

    private static WorkflowDefSummary summary(String name, int version) {
        WorkflowDefSummary summary = new WorkflowDefSummary();
        summary.setName(name);
        summary.setVersion(version);
        return summary;
    }

    private static List<ImmutablePair<String, Integer>> latestKeys(
            WorkflowDefIndex.Snapshot index, List<String> names) {
        List<ImmutablePair<String, Integer>> keys = new ArrayList<>(names.size());
        for (String name : names) {
            int latest = index.latestVersion(name);
            if (latest >= 0) {
                keys.add(ImmutablePair.of(name, latest));
            }
        }
        return keys;
    }

    /** The raw {@code name/version} strings of the index partition (a scan, nothing parsed). */
    private List<String> loadIndexEntries() {
        try {
            recordCassandraDaoRequests("getWorkflowDefIndex");
            ResultSet resultSet =
                    session.execute(selectAllWorkflowDefsStatement.bind(WORKFLOW_DEF_INDEX_KEY));
            List<String> entries = new ArrayList<>();
            for (Row row : resultSet) { // pages are fetched as the loop goes
                entries.add(row.getString(WORKFLOW_DEF_NAME_VERSION_KEY));
            }
            return entries;
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getWorkflowDefIndex");
            String errorMsg = "Error reading the workflow definition index";
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    /**
     * Reads the definitions, up to {@link #READ_CONCURRENCY} queries in flight, results in the
     * order of the keys (missing ones skipped).
     */
    private List<WorkflowDef> readWorkflowDefs(List<ImmutablePair<String, Integer>> keys) {
        return readDefinitions(keys, (key, json) -> readValue(json, WorkflowDef.class));
    }

    /**
     * Reads the definitions of {@code keys} through a window of {@link #READ_CONCURRENCY}
     * concurrent queries and maps each one's JSON as it arrives, so at most a window of raw rows is
     * held. Results are in the order of the keys; missing ones are skipped.
     */
    private <T> List<T> readDefinitions(
            List<ImmutablePair<String, Integer>> keys,
            BiFunction<ImmutablePair<String, Integer>, String, T> mapper) {
        List<T> out = new ArrayList<>(keys.size());
        ArrayDeque<ImmutablePair<ImmutablePair<String, Integer>, ResultSetFuture>> window =
                new ArrayDeque<>();
        try {
            for (ImmutablePair<String, Integer> key : keys) {
                if (window.size() >= READ_CONCURRENCY) {
                    addRow(out, window.poll(), mapper);
                }
                window.add(
                        ImmutablePair.of(
                                key,
                                session.executeAsync(
                                        selectWorkflowDefStatement.bind(
                                                key.getLeft(), key.getRight()))));
            }
            while (!window.isEmpty()) {
                addRow(out, window.poll(), mapper);
            }
            recordCassandraDaoRequests("getWorkflowDefs");
            return out;
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getWorkflowDefs");
            String errorMsg = "Error reading workflow definitions";
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    private static <T> void addRow(
            List<T> out,
            ImmutablePair<ImmutablePair<String, Integer>, ResultSetFuture> pending,
            BiFunction<ImmutablePair<String, Integer>, String, T> mapper) {
        Row row = pending.getRight().getUninterruptibly().one();
        if (row != null) {
            T value = mapper.apply(pending.getLeft(), row.getString(WORKFLOW_DEFINITION_KEY));
            if (value != null) {
                out.add(value);
            }
        }
    }

    private TaskDef getTaskDefFromDB(String name) {
        try {
            ResultSet resultSet = session.execute(selectTaskDefStatement.bind(name));
            recordCassandraDaoRequests("getTaskDef", name, null);
            return Optional.ofNullable(resultSet.one()).map(this::setDefaults).orElse(null);
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getTaskDef");
            String errorMsg = String.format("Failed to get task def: %s", name);
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    @SuppressWarnings("unchecked")
    private List<TaskDef> getAllTaskDefsFromDB() {
        try {
            ResultSet resultSet = session.execute(selectAllTaskDefsStatement.bind(TASK_DEFS_KEY));
            List<Row> rows = resultSet.all();
            if (rows.size() == 0) {
                LOGGER.info("No task definitions were found.");
                return Collections.EMPTY_LIST;
            }
            return rows.stream().map(this::setDefaults).collect(Collectors.toList());
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getAllTaskDefs");
            String errorMsg = "Failed to get all task defs";
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    /**
     * Every version of one name in a single query: {@code workflow_definitions} is partitioned by
     * name, so this reads one partition instead of every definition.
     */
    @Override
    public List<WorkflowDef> getWorkflowDefsByName(String name) {
        try {
            ResultSet resultSet =
                    session.execute(selectAllWorkflowDefVersionsByNameStatement.bind(name));
            recordCassandraDaoRequests("getWorkflowDefsByName", "n/a", name);
            List<WorkflowDef> defs = new ArrayList<>();
            for (Row row : resultSet) {
                WorkflowDef def =
                        readValue(row.getString(WORKFLOW_DEFINITION_KEY), WorkflowDef.class);
                if (def != null) {
                    defs.add(def);
                }
            }
            defs.sort(Comparator.comparingInt(WorkflowDef::getVersion));
            return defs;
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "getWorkflowDefsByName");
            String errorMsg = String.format("Failed to get workflows defs for : %s", name);
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
    }

    private TaskDef insertOrUpdateTaskDef(TaskDef taskDef) {
        try {
            String taskDefinition = toJson(taskDef);
            session.execute(insertTaskDefStatement.bind(taskDef.getName(), taskDefinition));
            recordCassandraDaoRequests("storeTaskDef");
            recordCassandraDaoPayloadSize(
                    "storeTaskDef", taskDefinition.length(), taskDef.getName(), "n/a");
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "insertOrUpdateTaskDef");
            String errorMsg =
                    String.format("Error creating/updating task definition: %s", taskDef.getName());
            LOGGER.error(errorMsg, e);
            throw new TransientException(errorMsg, e);
        }
        return taskDef;
    }

    @VisibleForTesting
    String getWorkflowDefIndexValue(String name, int version) {
        return name + INDEX_DELIMITER + version;
    }

    @VisibleForTesting
    ImmutablePair<String, Integer> getWorkflowNameAndVersion(String nameVersionStr) {
        int lastIndexOfDelimiter = nameVersionStr.lastIndexOf(INDEX_DELIMITER);

        if (lastIndexOfDelimiter == -1) {
            throw new IllegalStateException(
                    nameVersionStr
                            + " is not in the 'workflowName"
                            + INDEX_DELIMITER
                            + "version' pattern.");
        }

        String workflowName = nameVersionStr.substring(0, lastIndexOfDelimiter);
        String versionStr = nameVersionStr.substring(lastIndexOfDelimiter + 1);

        try {
            return new ImmutablePair<>(workflowName, Integer.parseInt(versionStr));
        } catch (NumberFormatException e) {
            throw new IllegalStateException(
                    versionStr + " in " + nameVersionStr + " is not a valid number.");
        }
    }

    private TaskDef setDefaults(Row row) {
        TaskDef taskDef = readValue(row.getString(TASK_DEFINITION_KEY), TaskDef.class);
        if (taskDef != null && taskDef.getResponseTimeoutSeconds() == 0) {
            taskDef.setResponseTimeoutSeconds(
                    taskDef.getTimeoutSeconds() == 0 ? ONE_HOUR : taskDef.getTimeoutSeconds() - 1);
        }
        return taskDef;
    }
}
