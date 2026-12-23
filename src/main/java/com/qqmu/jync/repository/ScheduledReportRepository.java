package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ScheduledReport;

@Transactional(readOnly = true)
public interface ScheduledReportRepository extends JpaRepository<ScheduledReport, Long> {

    List<ScheduledReport> findAllByOrderByIdAsc();

    List<ScheduledReport> findByEnabledTrueOrderByIdAsc();

    Page<ScheduledReport> findAllByOrderByIdAsc(Pageable pageable);

    @Query("select r from ScheduledReport r where lower(r.name) like :pattern order by r.id asc")
    Page<ScheduledReport> searchByName(@Param("pattern") String pattern, Pageable pageable);

    /** Same LIKE convention as the project and ETL list searches. */
    default Page<ScheduledReport> search(String query, Pageable pageable) {
        return searchByName(LikePatterns.contains(query), pageable);
    }
}
