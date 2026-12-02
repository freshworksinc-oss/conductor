/*
 * Copyright 2022 Netflix, Inc.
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
package com.netflix.conductor.scylla.dao

import com.netflix.conductor.common.metadata.tasks.TaskDef
import com.netflix.conductor.common.metadata.workflow.WorkflowDef

import spock.lang.Subject

class ScyllaMetadataDAOSpec extends ScyllaSpec {

    @Subject
    ScyllaMetadataDAO metadataDAO

    def setup() {
        metadataDAO = new ScyllaMetadataDAO(session, objectMapper, cassandraProperties, statements)
    }

    def cleanup() {

    }

    def "CRUD on WorkflowDef"() throws Exception {
        given:
        String name = "workflow_def_1"
        int version = 1

        WorkflowDef workflowDef = new WorkflowDef()
        workflowDef.setName(name)
        workflowDef.setVersion(version)
        workflowDef.setOwnerEmail("test@junit.com")

        when: 'create workflow definition'
        metadataDAO.createWorkflowDef(workflowDef)

        then: // fetch the workflow definition
        def defOptional = metadataDAO.getWorkflowDef(name, version)
        defOptional.present
        defOptional.get() == workflowDef

        and: // register a higher version
        int higherVersion = 2
        workflowDef.setVersion(higherVersion)
        workflowDef.setDescription("higher version")

        when: // register the higher version definition
        metadataDAO.createWorkflowDef(workflowDef)
        defOptional = metadataDAO.getWorkflowDef(name, higherVersion)

        then: // fetch the higher version
        defOptional.present
        defOptional.get() == workflowDef

        when: // fetch latest version
        defOptional = metadataDAO.getLatestWorkflowDef(name)

        then:
        defOptional && defOptional.present
        defOptional.get() == workflowDef

        when: // modify the definition
        workflowDef.setOwnerEmail("test@junit.com")
        metadataDAO.updateWorkflowDef(workflowDef)
        defOptional = metadataDAO.getWorkflowDef(name, higherVersion)

        then: // fetch the workflow definition
        defOptional.present
        defOptional.get() == workflowDef

        when: // delete workflow def
        metadataDAO.removeWorkflowDef(name, higherVersion)
        defOptional = metadataDAO.getWorkflowDef(name, higherVersion)

        then:
        defOptional.empty
    }

    private static WorkflowDef ownedDef(String name, int version, String owner, String description) {
        WorkflowDef wd = new WorkflowDef()
        wd.setName(name)
        wd.setVersion(version)
        wd.setOwnerApp(owner)
        wd.setDescription(description)
        return wd
    }

    def "tenant (ownerApp) listings follow the latest version and page without reading other tenants"() {
        given: 'definitions of two tenants; ownership of a name follows its latest version'
        String a = "spec-tenant-a"
        String b = "spec-tenant-b"
        metadataDAO.createWorkflowDef(ownedDef("own_a_flow", 1, a, null))
        metadataDAO.createWorkflowDef(ownedDef("own_a_flow", 2, a, null))
        metadataDAO.createWorkflowDef(ownedDef("own_b_flow", 1, b, null)) // older version: b's
        metadataDAO.createWorkflowDef(ownedDef("own_b_flow", 2, a, null)) // latest: a's
        metadataDAO.createWorkflowDef(ownedDef("own_c_flow", 1, a, null)) // older version: a's
        metadataDAO.createWorkflowDef(ownedDef("own_c_flow", 2, b, null)) // latest: b's
        metadataDAO.createWorkflowDef(ownedDef("own_d_flow", 1, a, "Billing sync"))

        expect: 'names whose latest version is the tenant own, sorted'
        metadataDAO.getWorkflowNamesByOwner(a) == ["own_a_flow", "own_b_flow", "own_d_flow"]
        metadataDAO.getWorkflowNamesByOwner(b) == ["own_c_flow"]
        metadataDAO.getWorkflowNamesByOwner("nobody").isEmpty()
        metadataDAO.getWorkflowNamesByOwner(null).isEmpty()

        and: 'the latest version of each'
        metadataDAO.getWorkflowDefsLatestVersionsByOwner(a).collect { "${it.name}/${it.version}" as String } ==
                ["own_a_flow/2", "own_b_flow/2", "own_d_flow/1"]

        and: 'pages, with the total of the whole tenant list'
        def first = metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 2, null, null)
        first.totalHits == 3
        first.results*.name == ["own_a_flow", "own_b_flow"]
        def second = metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 2, 2, null, null)
        second.totalHits == 3
        second.results*.name == ["own_d_flow"]
        metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 10, 2, null, null).results.isEmpty()

        and: 'a filter narrows the total too (case-insensitive substring)'
        def billing = metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 10, "description", "BILLING")
        billing.totalHits == 1
        billing.results*.name == ["own_d_flow"]
        def byName = metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 10, "name", "_b_")
        byName.totalHits == 1
        byName.results*.name == ["own_b_flow"]

        and: 'all versions: only the tenant own versions of the tenant names'
        metadataDAO.getWorkflowDefsByOwner(a).collect { "${it.name}/${it.version}" as String } ==
                ["own_a_flow/1", "own_a_flow/2", "own_b_flow/2", "own_d_flow/1"]
        metadataDAO.getWorkflowDefsByOwner(b).collect { "${it.name}/${it.version}" as String } ==
                ["own_c_flow/2"]

        when: 'a new definition is registered'
        metadataDAO.createWorkflowDef(ownedDef("own_e_flow", 1, a, null))

        then: 'it is listed at once (the per-owner view is rebuilt with the index)'
        metadataDAO.getWorkflowNamesByOwner(a) == ["own_a_flow", "own_b_flow", "own_d_flow", "own_e_flow"]

        when: 'the latest version of a name is removed, ownership falls back to the version before'
        metadataDAO.removeWorkflowDef("own_c_flow", 2)

        then:
        metadataDAO.getWorkflowNamesByOwner(a).contains("own_c_flow")
        metadataDAO.getWorkflowNamesByOwner(b).isEmpty()
    }

    def "classifier pages: the untenanted and the tenant listing page the same way, the tenant one scoped"() {
        given: 'workflows and agents of two tenants (names prefixed so other specs do not count)'
        String a = "cls-tenant-a"
        String b = "cls-tenant-b"
        metadataDAO.createWorkflowDef(ownedDef("cls_a1", 1, a, "one"))
        metadataDAO.createWorkflowDef(ownedDef("cls_a2", 1, a, "two"))
        metadataDAO.createWorkflowDef(agentDef("cls_a3_agent", 1, a))
        metadataDAO.createWorkflowDef(ownedDef("cls_a4", 1, a, "four"))
        metadataDAO.createWorkflowDef(ownedDef("cls_b1", 1, b, "b one"))
        metadataDAO.createWorkflowDef(agentDef("cls_b2_agent", 1, b))

        when: 'one page of workflows, untenanted (by name prefix) and for tenant a'
        def all = metadataDAO.searchWorkflowDefsLatestVersions(0, 2, "name", "cls_", "workflow")
        def tenant = metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 2, "name", "cls_", "workflow")

        then: 'agents are neither returned nor counted; the tenant page only has tenant a'
        all.totalHits == 4
        all.results*.name == ["cls_a1", "cls_a2"]
        tenant.totalHits == 3
        tenant.results*.name == ["cls_a1", "cls_a2"]
        metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 2, 2, "name", "cls_", "workflow").results*.name ==
                ["cls_a4"]

        and: 'full definitions come back for the page, read by name and latest version'
        all.results*.description == ["one", "two"]

        and: 'agents by classifier, case-insensitive'
        metadataDAO.searchWorkflowDefsLatestVersions(0, 10, "name", "cls_", "AGENT").results*.name ==
                ["cls_a3_agent", "cls_b2_agent"]
        metadataDAO.searchWorkflowDefsLatestVersionsByOwner(b, 0, 10, null, null, "agent").results*.name ==
                ["cls_b2_agent"]

        and: 'filtering the untenanted listing on ownerApp gives the tenant listing'
        metadataDAO.searchWorkflowDefsLatestVersions(0, 10, "ownerApp", a, "workflow").results*.name ==
                metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 10, null, null, "workflow").results*.name

        and: 'a field filter works with the classifier on both'
        metadataDAO.searchWorkflowDefsLatestVersions(0, 10, "description", "ONE", "workflow").results*.name ==
                ["cls_a1", "cls_b1"]
        metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 10, "description", "ONE", "workflow").results*.name ==
                ["cls_a1"]

        when: 'a definition becomes an agent in a new version'
        metadataDAO.createWorkflowDef(agentDef("cls_a1", 2, a))

        then: 'the listings follow its latest version at once'
        metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 10, null, null, "workflow").results*.name ==
                ["cls_a2", "cls_a4"]
        metadataDAO.searchWorkflowDefsLatestVersionsByOwner(a, 0, 10, null, null, "agent").results*.name ==
                ["cls_a1", "cls_a3_agent"]
    }

    private static WorkflowDef agentDef(String name, int version, String owner) {
        WorkflowDef wd = ownedDef(name, version, owner, null)
        wd.setMetadata([agent_sdk: "spec"])
        return wd
    }

    def "getWorkflowDefsByName reads only that name's versions, sorted by version"() {
        given:
        [3, 1, 2].each { v ->
            def def_ = new WorkflowDef(name: "by_name_wf", version: v, ownerEmail: "test@junit.com")
            metadataDAO.createWorkflowDef(def_)
        }
        metadataDAO.createWorkflowDef(
                new WorkflowDef(name: "by_name_other_wf", version: 1, ownerEmail: "test@junit.com"))

        when:
        def defs = metadataDAO.getWorkflowDefsByName("by_name_wf")

        then:
        defs*.name == ["by_name_wf", "by_name_wf", "by_name_wf"]
        defs*.version == [1, 2, 3]

        and: 'an unknown name is an empty list, not null'
        metadataDAO.getWorkflowDefsByName("by_name_missing_wf") == []
    }

    def "CRUD on TaskDef"() {
        given:
        String task1Name = "task1"
        String task2Name = "task2"

        when: // fetch all task defs
        def taskDefList = metadataDAO.getAllTaskDefs()

        then:
        taskDefList.empty

        when: // register a task definition
        TaskDef taskDef = new TaskDef()
        taskDef.setName(task1Name)
        metadataDAO.createTaskDef(taskDef)
        taskDefList = metadataDAO.getAllTaskDefs()

        then: // fetch all task defs
        taskDefList && taskDefList.size() == 1

        when: // fetch the task def
        def returnTaskDef = metadataDAO.getTaskDef(task1Name)

        then:
        returnTaskDef == taskDef

        when: // register another task definition
        TaskDef taskDef1 = new TaskDef()
        taskDef1.setName(task2Name)
        metadataDAO.createTaskDef(taskDef1)
        // fetch all task defs
        taskDefList = metadataDAO.getAllTaskDefs()

        then:
        taskDefList && taskDefList.size() == 2

        when: // update task def
        taskDef.setOwnerEmail("juni@test.com")
        metadataDAO.updateTaskDef(taskDef)
        returnTaskDef = metadataDAO.getTaskDef(task1Name)

        then:
        returnTaskDef == taskDef

        when: // delete task def
        metadataDAO.removeTaskDef(task2Name)
        taskDefList = metadataDAO.getAllTaskDefs()

        then:
        taskDefList && taskDefList.size() == 1
        // fetch deleted task def
        metadataDAO.getTaskDef(task2Name) == null
    }

    def "set default response timeout when not set"() {
        given:
        String task1Name = "task1"

        when: // register a task definition
        TaskDef taskDef = new TaskDef()
        taskDef.setName(task1Name)
        taskDef.setResponseTimeoutSeconds(0)
        metadataDAO.createTaskDef(taskDef)
        def returnTaskDef = metadataDAO.getTaskDef(task1Name)

        then:
        returnTaskDef.getResponseTimeoutSeconds() == 3600

        when: // register another task definition
        taskDef.setTimeoutSeconds(200)
        taskDef.setResponseTimeoutSeconds(0)
        metadataDAO.updateTaskDef(taskDef)
        // fetch all task defs
        def taskDefList = metadataDAO.getAllTaskDefs()

        then:
        taskDefList && taskDefList.size() == 1
        taskDefList.get(0).getResponseTimeoutSeconds() == 199

    }

    def "parse index string"() {
        expect:
        def pair = metadataDAO.getWorkflowNameAndVersion(nameVersionStr)
        pair.left == workflowName
        pair.right == version

        where:
        nameVersionStr << ['name/1', 'namespace/name/3', '/namespace/name_with_lodash/2', 'name//4', 'name-with$%/895']
        workflowName << ['name', 'namespace/name', '/namespace/name_with_lodash', 'name/', 'name-with$%']
        version << [1, 3, 2, 4, 895]
    }

    def "parse index string - incorrect values"() {
        when:
        metadataDAO.getWorkflowNameAndVersion("name_with_no_version")

        then:
        def ex = thrown(IllegalStateException.class)
        println(ex.message)

        when:
        metadataDAO.getWorkflowNameAndVersion("name_with_no_version/")

        then:
        ex = thrown(IllegalStateException.class)
        println(ex.message)

        when:
        metadataDAO.getWorkflowNameAndVersion("name/non_number_version")

        then:
        ex = thrown(IllegalStateException.class)
        println(ex.message)
    }
}
