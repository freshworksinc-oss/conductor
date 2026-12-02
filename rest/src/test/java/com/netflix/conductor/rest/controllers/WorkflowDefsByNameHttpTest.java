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
package com.netflix.conductor.rest.controllers;

import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.service.MetadataService;
import com.netflix.conductor.tenant.TenantMetadataDAO;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The query string the UI's definition editor sends for its version list ({@code
 * includeShared=false&name=X}), through Spring's request binding, on both the plain and the tenant
 * listing (where the auth proxy rewrites tenant GETs).
 */
public class WorkflowDefsByNameHttpTest {

    private static final String NAME = "8bd797a3899e4fc3bef32dbc225d1223";

    private MetadataService metadataService;
    private TenantMetadataDAO tenantMetadataDAO;
    private MockMvc mockMvc;

    private static WorkflowDef wf(int version) {
        WorkflowDef def = new WorkflowDef();
        def.setName(NAME);
        def.setVersion(version);
        return def;
    }

    @Before
    public void setUp() {
        metadataService = mock(MetadataService.class);
        tenantMetadataDAO = mock(TenantMetadataDAO.class);
        mockMvc =
                MockMvcBuilders.standaloneSetup(
                                new MetadataResource(metadataService),
                                new TenantMetadataResource(tenantMetadataDAO))
                        .build();
    }

    @Test
    public void plainListingWithNameReturnsOnlyThatWorkflow() throws Exception {
        when(metadataService.getWorkflowDefsByName(NAME)).thenReturn(List.of(wf(1), wf(2)));

        mockMvc.perform(get("/api/metadata/workflow?includeShared=false&name=" + NAME))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].name").value(NAME))
                .andExpect(jsonPath("$[1].version").value(2));

        verify(metadataService, never()).getWorkflowDefs();
    }

    @Test
    public void plainListingWithoutNameIsUnchanged() throws Exception {
        when(metadataService.getWorkflowDefs()).thenReturn(List.of(wf(1)));

        mockMvc.perform(get("/api/metadata/workflow")).andExpect(status().isOk());

        verify(metadataService).getWorkflowDefs();
        verify(metadataService, never()).getWorkflowDefsByName(anyString());
    }

    @Test
    public void tenantListingWithNameReturnsOnlyThatWorkflow() throws Exception {
        when(tenantMetadataDAO.getWorkflowDefsByNameAndTenant("sip", NAME))
                .thenReturn(List.of(wf(1)));

        mockMvc.perform(
                        get("/api/tenant/metadata/workflow?includeShared=false&name=" + NAME)
                                .header("X-Tenant-ID", "sip"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].name").value(NAME));

        verify(tenantMetadataDAO, never()).getWorkflowDefsByTenant(anyString());
    }
}
