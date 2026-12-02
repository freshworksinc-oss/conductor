/*
 * Copyright 2020 Conductor Authors.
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
package com.netflix.conductor.rest.controllers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.Before;
import org.junit.Test;

import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowDefSummary;
import com.netflix.conductor.common.run.SearchResult;
import com.netflix.conductor.core.exception.ConflictException;
import com.netflix.conductor.service.MetadataService;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MetadataResourceTest {

    private MetadataResource metadataResource;

    private MetadataService mockMetadataService;

    @Before
    public void before() {
        this.mockMetadataService = mock(MetadataService.class);
        this.metadataResource = new MetadataResource(this.mockMetadataService);
    }

    @Test
    public void testCreateWorkflow() {
        WorkflowDef workflowDef = new WorkflowDef();
        when(mockMetadataService.findWorkflowDef(any(), any())).thenReturn(Optional.empty());
        metadataResource.create(workflowDef, false);
        verify(mockMetadataService, times(1)).registerWorkflowDef(any(WorkflowDef.class));
    }

    @Test
    public void testCreateWorkflowOverwriteUpdatesExisting() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);
        when(mockMetadataService.findWorkflowDef(anyString(), anyInt()))
                .thenReturn(Optional.of(workflowDef));
        metadataResource.create(workflowDef, true);
        verify(mockMetadataService, times(1)).updateWorkflowDef(any(WorkflowDef.class));
        verify(mockMetadataService, never()).registerWorkflowDef(any());
    }

    @Test
    public void testCreateWorkflowConflictThrowsWhenNoOverwrite() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);
        when(mockMetadataService.findWorkflowDef(anyString(), anyInt()))
                .thenReturn(Optional.of(workflowDef));
        assertThrows(ConflictException.class, () -> metadataResource.create(workflowDef, false));
        verify(mockMetadataService, never()).registerWorkflowDef(any());
        verify(mockMetadataService, never()).updateWorkflowDef(any(WorkflowDef.class));
    }

    @Test
    public void testValidateWorkflow() {
        WorkflowDef workflowDef = new WorkflowDef();
        metadataResource.validate(workflowDef);
        verify(mockMetadataService, times(1)).validateWorkflowDef(any(WorkflowDef.class));
    }

    @Test
    public void testUpdateWorkflow() {
        WorkflowDef workflowDef = new WorkflowDef();
        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);
        metadataResource.update(listOfWorkflowDef);
        verify(mockMetadataService, times(1)).updateWorkflowDef(anyList());
    }

    @Test
    public void testGetWorkflowDef() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);
        workflowDef.setDescription("test");

        when(mockMetadataService.getWorkflowDef(anyString(), any())).thenReturn(workflowDef);
        assertEquals(workflowDef, metadataResource.get("test", 1));
    }

    @Test
    public void testGetAllWorkflowDef() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);
        workflowDef.setDescription("test");

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);

        when(mockMetadataService.getWorkflowDefs()).thenReturn(listOfWorkflowDef);
        assertEquals(listOfWorkflowDef, metadataResource.getAll(null, null, null));
    }

    @Test
    public void testGetAllWorkflowDefFilteredByClassifier() {
        WorkflowDef plainDef = new WorkflowDef();
        plainDef.setName("plain");
        plainDef.setVersion(1);

        WorkflowDef agentDef = new WorkflowDef();
        agentDef.setName("agentic");
        agentDef.setVersion(1);
        Map<String, Object> agentMetadata = new HashMap<>();
        agentMetadata.put("agent_sdk", "python");
        agentDef.setMetadata(agentMetadata);

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(plainDef);
        listOfWorkflowDef.add(agentDef);

        when(mockMetadataService.getWorkflowDefs()).thenReturn(listOfWorkflowDef);
        assertEquals(List.of(agentDef), metadataResource.getAll("agent", null, null));
        assertEquals(List.of(plainDef), metadataResource.getAll("workflow", null, null));
        assertEquals(listOfWorkflowDef, metadataResource.getAll(" ", null, null));
    }

    @Test
    public void testGetAllWorkflowDefLatestVersions() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);
        workflowDef.setDescription("test");

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);

        when(mockMetadataService.getWorkflowDefsLatestVersions()).thenReturn(listOfWorkflowDef);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(null, null, null, null, null);

        assertEquals(1, result.getTotalHits());
        assertEquals(listOfWorkflowDef, result.getResults());
        verify(mockMetadataService, times(1)).getWorkflowDefsLatestVersions();
    }

    @Test
    public void testGetAllWorkflowDefLatestVersionsWithPagination() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);
        workflowDef.setDescription("test");

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);

        SearchResult<WorkflowDef> expectedResult = new SearchResult<>(100, listOfWorkflowDef);

        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 10))
                .thenReturn(expectedResult);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(0, 10, null, null, null);

        assertEquals(100, result.getTotalHits());
        assertEquals(listOfWorkflowDef, result.getResults());
        verify(mockMetadataService, times(1)).searchWorkflowDefsLatestVersions(0, 10);
    }

    @Test
    public void testGetAllWorkflowDefLatestVersionsWithOnlyStartParam() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);

        SearchResult<WorkflowDef> expectedResult = new SearchResult<>(50, listOfWorkflowDef);

        when(mockMetadataService.searchWorkflowDefsLatestVersions(20, 100))
                .thenReturn(expectedResult);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(20, null, null, null, null);

        assertEquals(50, result.getTotalHits());
        assertEquals(1, result.getResults().size());
        verify(mockMetadataService, times(1)).searchWorkflowDefsLatestVersions(20, 100);
    }

    @Test
    public void testGetAllWorkflowDefLatestVersionsWithOnlySizeParam() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("test");
        workflowDef.setVersion(1);

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);

        SearchResult<WorkflowDef> expectedResult = new SearchResult<>(50, listOfWorkflowDef);

        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 50))
                .thenReturn(expectedResult);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(null, 50, null, null, null);

        assertEquals(50, result.getTotalHits());
        assertEquals(1, result.getResults().size());
        verify(mockMetadataService, times(1)).searchWorkflowDefsLatestVersions(0, 50);
    }

    @Test
    public void testGetAllWorkflowDefLatestVersionsWithFilter() {
        WorkflowDef workflowDef = new WorkflowDef();
        workflowDef.setName("payment_workflow");
        workflowDef.setVersion(1);

        List<WorkflowDef> listOfWorkflowDef = new ArrayList<>();
        listOfWorkflowDef.add(workflowDef);

        SearchResult<WorkflowDef> expectedResult = new SearchResult<>(1, listOfWorkflowDef);

        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 15, "name", "payment"))
                .thenReturn(expectedResult);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(0, 15, "name", "payment", null);

        assertEquals(1, result.getTotalHits());
        assertEquals(listOfWorkflowDef, result.getResults());
        verify(mockMetadataService, times(1))
                .searchWorkflowDefsLatestVersions(0, 15, "name", "payment");
    }

    @Test
    public void testGetAllWorkflowDefLatestVersionsWithFilterNoSize() {
        SearchResult<WorkflowDef> expectedResult = new SearchResult<>(0, new ArrayList<>());

        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 100, "description", "test"))
                .thenReturn(expectedResult);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(
                        null, null, "description", "test", null);

        assertEquals(0, result.getTotalHits());
        verify(mockMetadataService, times(1))
                .searchWorkflowDefsLatestVersions(0, 100, "description", "test");
    }

    @Test
    public void testGetAllWorkflowDefLatestVersionsWithEmptyFilterValue() {
        SearchResult<WorkflowDef> expectedResult = new SearchResult<>(50, new ArrayList<>());

        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 15))
                .thenReturn(expectedResult);
        SearchResult<WorkflowDef> result =
                metadataResource.getAllWorkflowsWithLatestVersions(0, 15, "name", "", null);

        assertEquals(50, result.getTotalHits());
        verify(mockMetadataService, times(1)).searchWorkflowDefsLatestVersions(0, 15);
    }

    @Test
    public void testUnregisterWorkflowDef() throws Exception {
        metadataResource.unregisterWorkflowDef("test", 1);
        verify(mockMetadataService, times(1)).unregisterWorkflowDef(anyString(), any());
    }

    @Test
    public void testRegisterListOfTaskDef() {
        TaskDef taskDef = new TaskDef();
        taskDef.setName("test");
        taskDef.setDescription("desc");
        List<TaskDef> listOfTaskDefs = new ArrayList<>();
        listOfTaskDefs.add(taskDef);

        metadataResource.registerTaskDef(listOfTaskDefs);
        verify(mockMetadataService, times(1)).registerTaskDef(listOfTaskDefs);
    }

    @Test
    public void testRegisterTaskDef() {
        TaskDef taskDef = new TaskDef();
        taskDef.setName("test");
        taskDef.setDescription("desc");
        metadataResource.registerTaskDef(taskDef);
        verify(mockMetadataService, times(1)).updateTaskDef(taskDef);
    }

    @Test
    public void testGetAllTaskDefs() {
        TaskDef taskDef = new TaskDef();
        taskDef.setName("test");
        taskDef.setDescription("desc");
        List<TaskDef> listOfTaskDefs = new ArrayList<>();
        listOfTaskDefs.add(taskDef);

        when(mockMetadataService.getTaskDefs()).thenReturn(listOfTaskDefs);
        assertEquals(listOfTaskDefs, metadataResource.getTaskDefs());
    }

    @Test
    public void testGetTaskDef() {
        TaskDef taskDef = new TaskDef();
        taskDef.setName("test");
        taskDef.setDescription("desc");

        when(mockMetadataService.getTaskDef(anyString())).thenReturn(taskDef);
        assertEquals(taskDef, metadataResource.getTaskDef("test"));
    }

    @Test
    public void testUnregisterTaskDef() {
        metadataResource.unregisterTaskDef("test");
        verify(mockMetadataService, times(1)).unregisterTaskDef(anyString());
    }

    @Test
    public void testGetWorkflowNames() {
        List<String> names = Arrays.asList("workflow_a", "workflow_b");
        when(mockMetadataService.getWorkflowNames()).thenReturn(names);
        assertEquals(names, metadataResource.getWorkflowNames());
        verify(mockMetadataService, times(1)).getWorkflowNames();
    }

    @Test
    public void testGetWorkflowVersions() {
        WorkflowDefSummary v1 = new WorkflowDefSummary();
        v1.setName("my_workflow");
        v1.setVersion(1);
        v1.setCreateTime(1000L);

        WorkflowDefSummary v2 = new WorkflowDefSummary();
        v2.setName("my_workflow");
        v2.setVersion(2);
        v2.setCreateTime(2000L);

        List<WorkflowDefSummary> versions = Arrays.asList(v1, v2);
        when(mockMetadataService.getWorkflowVersions("my_workflow")).thenReturn(versions);

        List<WorkflowDefSummary> result = metadataResource.getWorkflowVersions("my_workflow");
        assertEquals(versions, result);
        assertEquals(2, result.size());
        assertEquals(1, result.get(0).getVersion());
        assertEquals(2, result.get(1).getVersion());
        verify(mockMetadataService, times(1)).getWorkflowVersions("my_workflow");
    }

    @Test
    public void getAllWithShortListsLatestVersionsOnly() {
        WorkflowDef latest = new WorkflowDef();
        latest.setName("w");
        latest.setVersion(7);
        when(mockMetadataService.getWorkflowDefsLatestVersions()).thenReturn(List.of(latest));

        List<WorkflowDef> result = metadataResource.getAll(null, true, null);

        assertEquals(List.of(latest), result);
        org.mockito.Mockito.verify(mockMetadataService, org.mockito.Mockito.never())
                .getWorkflowDefs();
    }

    @Test
    public void getAllWithNameReadsOnlyThatWorkflow() {
        WorkflowDef v1 = new WorkflowDef();
        v1.setName("w");
        v1.setVersion(1);
        WorkflowDef v2 = new WorkflowDef();
        v2.setName("w");
        v2.setVersion(2);
        when(mockMetadataService.getWorkflowDefsByName("w")).thenReturn(List.of(v1, v2));

        assertEquals(List.of(v1, v2), metadataResource.getAll(null, null, "w"));
        assertEquals(List.of(v2), metadataResource.getAll(null, true, "w"));
        org.mockito.Mockito.verify(mockMetadataService, org.mockito.Mockito.never())
                .getWorkflowDefs();
        org.mockito.Mockito.verify(mockMetadataService, org.mockito.Mockito.never())
                .getWorkflowDefsLatestVersions();
    }

    @Test
    public void getAllWithUnknownNameIsEmpty() {
        when(mockMetadataService.getWorkflowDefsByName("missing")).thenReturn(List.of());

        assertEquals(List.of(), metadataResource.getAll(null, true, "missing"));
    }

    @Test
    public void getAllWithBlankNameListsEverything() {
        List<WorkflowDef> all = List.of(new WorkflowDef());
        when(mockMetadataService.getWorkflowDefs()).thenReturn(all);

        assertEquals(all, metadataResource.getAll(null, null, " "));
        org.mockito.Mockito.verify(mockMetadataService, org.mockito.Mockito.never())
                .getWorkflowDefsByName(org.mockito.ArgumentMatchers.anyString());
    }

    @Test
    public void latestVersionsWithClassifierIsOnePageOfThatClassifier() {
        SearchResult<WorkflowDef> page = new SearchResult<>(42, List.of(new WorkflowDef()));
        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 15, null, null, "workflow"))
                .thenReturn(page);
        when(mockMetadataService.searchWorkflowDefsLatestVersions(0, 100, "name", "pay", "agent"))
                .thenReturn(page);

        assertEquals(
                page,
                metadataResource.getAllWorkflowsWithLatestVersions(0, 15, null, null, "workflow"));
        // no start/size: still one page (of 100), never the whole list
        assertEquals(
                page,
                metadataResource.getAllWorkflowsWithLatestVersions(
                        null, null, "name", "pay", " agent "));
        org.mockito.Mockito.verify(mockMetadataService, org.mockito.Mockito.never())
                .getWorkflowDefsLatestVersions();
    }
}
