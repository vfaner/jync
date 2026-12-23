package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ScheduledReport;

@Transactional(readOnly = true)
public interface ScheduledReportRepository extends JpaRepository<ScheduledReport, Long> {

    List<ScheduledReport> findAllByOrderByIdAsc();

    List<ScheduledReport> findByEnabledTrueOrderByIdAsc();
}
