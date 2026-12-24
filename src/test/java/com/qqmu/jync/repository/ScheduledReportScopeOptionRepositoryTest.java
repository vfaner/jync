package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.data.domain.PageRequest;

import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.Project;

/**
 * The scheduled-report scope picker queries: name search with a page limit and a single-id
 * lookup used to keep the already-selected edit target visible.
 */
@DataJpaTest
class ScheduledReportScopeOptionRepositoryTest {

    @Autowired private ProjectRepository projects;
    @Autowired private EtlTaskRepository tasks;
    @Autowired private EtlBatchRepository batches;
    @Autowired private EtlWorkflowRepository workflows;

    @Test
    void projectSearchIsPagedAndSelectedLookupUsesTheProjection() {
        Project ordersProd = null;
        for (String name : new String[]{"orders-prod", "orders-test", "orders-uat", "billing"}) {
            Project p = new Project();
            p.setName(name);
            p = projects.save(p);
            if ("orders-prod".equals(name)) {
                ordersProd = p;
            }
        }
        projects.flush();

        assertThat(projects.searchIdAndName("orders", PageRequest.of(0, 2)))
                .extracting(ProjectRepository.IdAndName::getName)
                .containsExactly("orders-prod", "orders-test");
        assertThat(projects.searchIdAndName("BILL", PageRequest.of(0, 10)))
                .extracting(ProjectRepository.IdAndName::getName)
                .containsExactly("billing");

        assertThat(projects.findIdAndNameById(ordersProd.getId()))
                .get()
                .extracting(ProjectRepository.IdAndName::getName)
                .isEqualTo("orders-prod");
        assertThat(projects.findIdAndNameByIdIn(java.util.List.of(ordersProd.getId())))
                .extracting(ProjectRepository.IdAndName::getName)
                .containsExactly("orders-prod");
    }

    @Test
    void taskBatchAndWorkflowSearchAndSelectedLookups() {
        EtlTask task = new EtlTask();
        task.setName("nightly-orders");
        task.setSourceDbId(1L);
        task.setTargetDbId(2L);
        task.setSourceSql("select 1");
        task.setTargetTable("t_orders");
        tasks.save(task);

        EtlBatch batch = new EtlBatch();
        batch.setName("orders-batch");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batches.save(batch);

        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setName("orders-workflow");
        workflows.save(workflow);
        tasks.flush();
        batches.flush();
        workflows.flush();

        assertThat(tasks.searchNameOptions("ORDERS", PageRequest.of(0, 10)))
                .extracting(EtlTaskRepository.NameOption::getName)
                .containsExactly("nightly-orders");
        assertThat(tasks.findNameOptionsByIdIn(java.util.List.of(task.getId())))
                .extracting(EtlTaskRepository.NameOption::getName)
                .containsExactly("nightly-orders");
        assertThat(batches.searchNameOptions("ORDERS", PageRequest.of(0, 10)))
                .extracting(EtlBatchRepository.NameOption::getName)
                .containsExactly("orders-batch");
        assertThat(batches.findNameOptionsByIdIn(java.util.List.of(batch.getId())))
                .extracting(EtlBatchRepository.NameOption::getName)
                .containsExactly("orders-batch");
        assertThat(workflows.searchNameOptions("ORDERS", PageRequest.of(0, 10)))
                .extracting(EtlWorkflowRepository.NameOption::getName)
                .containsExactly("orders-workflow");
        assertThat(workflows.findNameOptionById(workflow.getId()))
                .get()
                .extracting(EtlWorkflowRepository.NameOption::getName)
                .isEqualTo("orders-workflow");
        assertThat(workflows.findNameOptionsByIdIn(java.util.List.of(workflow.getId())))
                .extracting(EtlWorkflowRepository.NameOption::getName)
                .containsExactly("orders-workflow");
    }
}
