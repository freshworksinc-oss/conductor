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

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.Before;
import org.junit.Test;

import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDefSummary;
import com.netflix.conductor.common.run.SearchResult;
import com.netflix.conductor.core.exception.NotFoundException;
import com.netflix.conductor.dao.MetadataDAO;
import com.netflix.conductor.dao.OwnerScopedMetadataDAO;
import com.netflix.conductor.dao.WorkflowDefIndexDAO;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DaoTenantMetadataDAOTest {

    private MetadataDAO metadataDAO;
    private DaoTenantMetadataDAO dao;

    @Before
    public void setUp() {
        metadataDAO =
                mock(
                        MetadataDAO.class,
                        org.mockito.Mockito.withSettings()
                                .extraInterfaces(WorkflowDefIndexDAO.class));
        dao = new DaoTenantMetadataDAO(metadataDAO);
    }

    private static WorkflowDef wf(String name, int version, String owner) {
        WorkflowDef def = new WorkflowDef();
        def.setName(name);
        def.setVersion(version);
        def.setOwnerApp(owner);
        def.setCreateTime(1000L + version);
        return def;
    }

    private static TaskDef task(String name, String owner) {
        TaskDef def = new TaskDef(name);
        def.setOwnerApp(owner);
        return def;
    }

    /**
     * The persistence holds these definitions: every way the tenant DAO reads them answers from the
     * same list (all of them, the latest of each name, the names with versions, the versions of a
     * name), as a real persistence would.
     */
    private void givenWorkflows(WorkflowDef... defs) {
        when(metadataDAO.getAllWorkflowDefs()).thenReturn(List.of(defs));
        Map<String, WorkflowDef> latest = new java.util.TreeMap<>();
        Map<String, java.util.TreeSet<WorkflowDefSummary>> byName = new java.util.TreeMap<>();
        for (WorkflowDef d : defs) {
            latest.merge(d.getName(), d, (x, y) -> x.getVersion() >= y.getVersion() ? x : y);
            WorkflowDefSummary s = new WorkflowDefSummary();
            s.setName(d.getName());
            s.setVersion(d.getVersion());
            s.setCreateTime(d.getCreateTime());
            byName.computeIfAbsent(d.getName(), k -> new java.util.TreeSet<>()).add(s);
        }
        when(metadataDAO.getAllWorkflowDefsLatestVersions())
                .thenReturn(new java.util.ArrayList<>(latest.values()));
        doReturn(byName).when((WorkflowDefIndexDAO) metadataDAO).getWorkflowNamesAndVersions();
        for (Map.Entry<String, WorkflowDef> e : latest.entrySet()) {
            when(metadataDAO.getLatestWorkflowDef(e.getKey()))
                    .thenReturn(Optional.of(e.getValue()));
            when(metadataDAO.getWorkflowVersions(e.getKey()))
                    .thenReturn(new java.util.ArrayList<>(byName.get(e.getKey())));
        }
    }

    @Test
    public void listsOneNamesVersionsOwnedByTheTenantWithoutReadingEverything() {
        // fs owns the latest (v3): fs gets its own versions, not other's v2
        when(metadataDAO.getWorkflowDefsByName("b_flow"))
                .thenReturn(
                        List.of(
                                wf("b_flow", 3, "fs"),
                                wf("b_flow", 1, "fs"),
                                wf("b_flow", 2, "other")));

        List<WorkflowDef> defs = dao.getWorkflowDefsByNameAndTenant("fs", "b_flow");

        assertEquals(List.of(1, 3), defs.stream().map(WorkflowDef::getVersion).toList());
        // the latest is not other's, so the name is not other's (as getWorkflowVersionsByTenant)
        assertTrue(dao.getWorkflowDefsByNameAndTenant("other", "b_flow").isEmpty());
        assertTrue(dao.getWorkflowDefsByNameAndTenant("fs", "missing").isEmpty());
        org.mockito.Mockito.verify(metadataDAO, org.mockito.Mockito.never()).getAllWorkflowDefs();
    }

    @Test
    public void classifierPageGoesToTheOwnerScopedPersistence() {
        MetadataDAO scoped =
                mock(
                        MetadataDAO.class,
                        org.mockito.Mockito.withSettings()
                                .extraInterfaces(
                                        com.netflix.conductor.dao.OwnerScopedMetadataDAO.class));
        com.netflix.conductor.dao.OwnerScopedMetadataDAO owner =
                (com.netflix.conductor.dao.OwnerScopedMetadataDAO) scoped;
        com.netflix.conductor.common.run.SearchResult<WorkflowDef> page =
                new com.netflix.conductor.common.run.SearchResult<>(3, List.of(wf("a", 1, "fs")));
        when(owner.searchWorkflowDefsLatestVersionsByOwner("fs", 0, 15, null, null, "workflow"))
                .thenReturn(page);

        DaoTenantMetadataDAO scopedDao = new DaoTenantMetadataDAO(scoped);

        assertEquals(
                page,
                scopedDao.searchWorkflowDefsLatestVersionsByTenant(
                        "fs", 0, 15, null, null, "workflow"));
        assertEquals(
                0,
                scopedDao
                        .searchWorkflowDefsLatestVersionsByTenant(
                                null, 0, 15, null, null, "workflow")
                        .getTotalHits());
        org.mockito.Mockito.verify(scoped, org.mockito.Mockito.never())
                .getAllWorkflowDefsLatestVersions();
    }

    @Test
    public void listsOnlyTheTenantsDefinitionsSortedByNameAndVersion() {
        givenWorkflows(
                wf("b_flow", 2, "fs"),
                wf("a_flow", 1, "other"),
                wf("b_flow", 1, "fs"),
                wf("a_flow", 2, "fs"),
                wf("no_owner", 1, null));

        List<WorkflowDef> defs = dao.getWorkflowDefsByTenant("fs");

        assertEquals(3, defs.size());
        assertEquals("a_flow", defs.get(0).getName());
        assertEquals(2, defs.get(0).getVersion());
        assertEquals("b_flow", defs.get(1).getName());
        assertEquals(1, defs.get(1).getVersion());
        assertEquals(2, defs.get(2).getVersion());
    }

    @Test
    public void ownerMatchIsExact() {
        givenWorkflows(
                wf("f1", 1, "fs"), wf("f2", 1, "FS"), wf("f3", 1, "fs2"), wf("f4", 1, "fs "));
        assertEquals(List.of("f1"), dao.getWorkflowNamesByTenant("fs"));
        assertTrue(dao.getWorkflowDefsByTenant(null).isEmpty());
    }

    @Test
    public void latestVersionsAreFilteredByOwner() {
        when(metadataDAO.getAllWorkflowDefsLatestVersions())
                .thenReturn(List.of(wf("z", 3, "fs"), wf("a", 2, "other"), wf("m", 1, "fs")));

        List<WorkflowDef> defs = dao.getWorkflowDefsLatestVersionsByTenant("fs");

        assertEquals(List.of("m", "z"), defs.stream().map(WorkflowDef::getName).toList());
    }

    @Test
    public void namesAreDistinctAndSorted() {
        givenWorkflows(wf("zeta", 1, "fs"), wf("alpha", 1, "fs"), wf("zeta", 2, "fs"));
        assertEquals(List.of("alpha", "zeta"), dao.getWorkflowNamesByTenant("fs"));
    }

    @Test
    public void namesAndVersionsGroupSummaries() {
        givenWorkflows(wf("a", 2, "fs"), wf("a", 1, "fs"), wf("b", 1, "fs"), wf("c", 1, "other"));

        Map<String, List<WorkflowDefSummary>> result =
                dao.getWorkflowNamesAndVersionsByTenant("fs");

        assertEquals(List.of("a", "b"), List.copyOf(result.keySet()));
        List<WorkflowDefSummary> a = result.get("a");
        assertEquals(2, a.size());
        assertEquals(1, a.get(0).getVersion());
        assertEquals(2, a.get(1).getVersion());
        assertEquals("a", a.get(0).getName());
        assertEquals(Long.valueOf(1001L), a.get(0).getCreateTime());
    }

    @Test
    public void versionsOfOneWorkflowAreSortedAndScopedToTheTenant() {
        // a name belongs to the tenant when its latest version does; then all its versions are
        // listed
        givenWorkflows(wf("a", 3, "fs"), wf("a", 1, "fs"), wf("a", 2, "fs"), wf("b", 1, "fs"));

        List<WorkflowDefSummary> versions = dao.getWorkflowVersionsByTenant("fs", "a");

        assertEquals(
                List.of(1, 2, 3), versions.stream().map(WorkflowDefSummary::getVersion).toList());
    }

    @Test
    public void aNameOfAnotherTenantHasNoVersionsForThisOne() {
        givenWorkflows(wf("a", 3, "other"), wf("a", 1, "other"), wf("b", 1, "fs"));

        assertTrue(dao.getWorkflowVersionsByTenant("fs", "a").isEmpty());
        assertTrue(dao.getWorkflowVersionsByTenant("fs", "does_not_exist").isEmpty());
    }

    @Test
    public void listingNamesAndVersionsNeverReadsEveryDefinition() {
        // with a persistence that answers from an index, no call may fall back to "all definitions"
        givenWorkflows(wf("a", 2, "fs"), wf("a", 1, "fs"), wf("b", 1, "other"));

        dao.getWorkflowNamesByTenant("fs");
        dao.getWorkflowNamesAndVersionsByTenant("fs");
        dao.getWorkflowVersionsByTenant("fs", "a");

        org.mockito.Mockito.verify(metadataDAO, org.mockito.Mockito.never()).getAllWorkflowDefs();
    }

    @Test
    public void getByVersionReturnsOwnDefinitionOnly() {
        when(metadataDAO.getWorkflowDef("a", 2)).thenReturn(Optional.of(wf("a", 2, "fs")));
        when(metadataDAO.getWorkflowDef("b", 1)).thenReturn(Optional.of(wf("b", 1, "other")));
        when(metadataDAO.getWorkflowDef("c", 1)).thenReturn(Optional.empty());

        assertTrue(dao.getWorkflowDef("fs", "a", 2).isPresent());
        assertTrue(dao.getWorkflowDef("fs", "b", 1).isEmpty());
        assertTrue(dao.getWorkflowDef("fs", "c", 1).isEmpty());
    }

    @Test
    public void getWithoutVersionUsesTheLatestAndChecksItsOwner() {
        when(metadataDAO.getLatestWorkflowDef("a")).thenReturn(Optional.of(wf("a", 5, "fs")));
        when(metadataDAO.getLatestWorkflowDef("b")).thenReturn(Optional.of(wf("b", 7, "other")));

        assertEquals(5, dao.getWorkflowDef("fs", "a", null).orElseThrow().getVersion());
        // the latest version belongs to another tenant: the tenant gets nothing, not an older one
        assertTrue(dao.getWorkflowDef("fs", "b", null).isEmpty());
    }

    @Test
    public void taskDefsAreFilteredAndSorted() {
        when(metadataDAO.getAllTaskDefs())
                .thenReturn(List.of(task("t2", "fs"), task("x", "other"), task("t1", "fs")));

        assertEquals(
                List.of("t1", "t2"),
                dao.getTaskDefsByTenant("fs").stream().map(TaskDef::getName).toList());
    }

    @Test
    public void taskDefLookupHonoursOwnerMissingAndNotFound() {
        when(metadataDAO.getTaskDef("mine")).thenReturn(task("mine", "fs"));
        when(metadataDAO.getTaskDef("theirs")).thenReturn(task("theirs", "other"));
        when(metadataDAO.getTaskDef("missing")).thenReturn(null);
        when(metadataDAO.getTaskDef("throws")).thenThrow(new NotFoundException("no such task"));

        assertTrue(dao.getTaskDef("fs", "mine").isPresent());
        assertTrue(dao.getTaskDef("fs", "theirs").isEmpty());
        assertTrue(dao.getTaskDef("fs", "missing").isEmpty());
        assertTrue(dao.getTaskDef("fs", "throws").isEmpty());
    }

    @Test
    public void nullListsFromThePersistenceAreEmpty() {
        when(metadataDAO.getAllWorkflowDefs()).thenReturn(null);
        when(metadataDAO.getAllWorkflowDefsLatestVersions()).thenReturn(null);
        when(metadataDAO.getAllTaskDefs()).thenReturn(null);

        assertTrue(dao.getWorkflowDefsByTenant("fs").isEmpty());
        assertTrue(dao.getWorkflowDefsLatestVersionsByTenant("fs").isEmpty());
        assertTrue(dao.getWorkflowNamesByTenant("fs").isEmpty());
        assertTrue(dao.getTaskDefsByTenant("fs").isEmpty());
        assertEquals(
                0,
                dao.searchWorkflowDefsLatestVersionsByTenant("fs", 0, 10, null, null)
                        .getTotalHits());
    }

    // ---- paging without a per-owner persistence (in memory over the tenant list) ----

    @Test
    public void pagesTheTenantsLatestVersionsWithTheTotalOfTheWholeList() {
        givenWorkflows(
                wf("a_flow", 1, "fs"),
                wf("b_flow", 1, "fs"),
                wf("c_flow", 1, "other"),
                wf("d_flow", 1, "fs"));

        SearchResult<WorkflowDef> first =
                dao.searchWorkflowDefsLatestVersionsByTenant("fs", 0, 2, null, null);
        SearchResult<WorkflowDef> second =
                dao.searchWorkflowDefsLatestVersionsByTenant("fs", 2, 2, null, null);
        SearchResult<WorkflowDef> beyond =
                dao.searchWorkflowDefsLatestVersionsByTenant("fs", 9, 2, null, null);

        assertEquals(3, first.getTotalHits());
        assertEquals(List.of("a_flow", "b_flow"), names(first.getResults()));
        assertEquals(List.of("d_flow"), names(second.getResults()));
        assertEquals(3, beyond.getTotalHits());
        assertTrue(beyond.getResults().isEmpty());
    }

    @Test
    public void aFilterNarrowsThePageAndTheTotal() {
        WorkflowDef billing = wf("b_flow", 1, "fs");
        billing.setDescription("Billing sync");
        givenWorkflows(wf("a_flow", 1, "fs"), billing, wf("billing_other", 1, "other"));

        SearchResult<WorkflowDef> byDescription =
                dao.searchWorkflowDefsLatestVersionsByTenant("fs", 0, 10, "description", "BILL");
        SearchResult<WorkflowDef> byName =
                dao.searchWorkflowDefsLatestVersionsByTenant("fs", 0, 10, "name", "a_");

        assertEquals(1, byDescription.getTotalHits());
        assertEquals(List.of("b_flow"), names(byDescription.getResults()));
        assertEquals(List.of("a_flow"), names(byName.getResults()));
    }

    // ---- with a per-owner persistence (Scylla): its listings are used, nothing is filtered ----

    @Test
    public void aPerOwnerPersistenceAnswersTheWorkflowListingsWithoutReadingEveryDefinition() {
        MetadataDAO scoped =
                mock(
                        MetadataDAO.class,
                        org.mockito.Mockito.withSettings()
                                .extraInterfaces(
                                        WorkflowDefIndexDAO.class, OwnerScopedMetadataDAO.class));
        OwnerScopedMetadataDAO owner = (OwnerScopedMetadataDAO) scoped;
        List<WorkflowDef> latest = List.of(wf("a_flow", 2, "fs"));
        List<WorkflowDef> all = List.of(wf("a_flow", 1, "fs"), wf("a_flow", 2, "fs"));
        SearchResult<WorkflowDef> page = new SearchResult<>(7, latest);
        when(owner.getWorkflowNamesByOwner("fs")).thenReturn(List.of("a_flow"));
        when(owner.getWorkflowDefsLatestVersionsByOwner("fs")).thenReturn(latest);
        when(owner.getWorkflowDefsByOwner("fs")).thenReturn(all);
        when(owner.searchWorkflowDefsLatestVersionsByOwner("fs", 5, 1, "name", "a"))
                .thenReturn(page);
        DaoTenantMetadataDAO scopedDao = new DaoTenantMetadataDAO(scoped);

        assertEquals(List.of("a_flow"), scopedDao.getWorkflowNamesByTenant("fs"));
        assertEquals(latest, scopedDao.getWorkflowDefsLatestVersionsByTenant("fs"));
        assertEquals(all, scopedDao.getWorkflowDefsByTenant("fs"));
        assertEquals(
                page, scopedDao.searchWorkflowDefsLatestVersionsByTenant("fs", 5, 1, "name", "a"));

        org.mockito.Mockito.verify(scoped, org.mockito.Mockito.never()).getAllWorkflowDefs();
        org.mockito.Mockito.verify(scoped, org.mockito.Mockito.never())
                .getAllWorkflowDefsLatestVersions();
    }

    @Test
    public void aPerOwnerPersistenceIsNotAskedForANullTenant() {
        MetadataDAO scoped =
                mock(
                        MetadataDAO.class,
                        org.mockito.Mockito.withSettings()
                                .extraInterfaces(OwnerScopedMetadataDAO.class));
        DaoTenantMetadataDAO scopedDao = new DaoTenantMetadataDAO(scoped);

        assertTrue(scopedDao.getWorkflowNamesByTenant(null).isEmpty());
        assertTrue(scopedDao.getWorkflowDefsLatestVersionsByTenant(null).isEmpty());
        assertTrue(scopedDao.getWorkflowDefsByTenant(null).isEmpty());
        assertEquals(
                0,
                scopedDao
                        .searchWorkflowDefsLatestVersionsByTenant(null, 0, 10, null, null)
                        .getTotalHits());
        org.mockito.Mockito.verifyNoInteractions(scoped);
    }

    private static List<String> names(List<WorkflowDef> defs) {
        return defs.stream().map(WorkflowDef::getName).toList();
    }
}
