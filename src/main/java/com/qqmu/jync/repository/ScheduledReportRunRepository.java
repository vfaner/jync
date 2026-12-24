package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ScheduledReportRun;

@Transactional(readOnly = true)
public interface ScheduledReportRunRepository extends JpaRepository<ScheduledReportRun, Long> {

    @Transactional
    void deleteByReportId(Long reportId);

    List<ScheduledReportRun> findByReportIdOrderByIdDesc(Long reportId, Pageable pageable);
    /** IDs only, for trimming old scheduled-report history without loading full rows. */
    @Query("select r.id from ScheduledReportRun r where r.reportId = :reportId order by r.id desc")
    List<Long> findIdsByReportIdOrderByIdDesc(@Param("reportId") Long reportId,
                                              Pageable pageable);


    @Query(value = "select r from ScheduledReportRun r where r.reportId = :reportId "
            + "and (:success is null or r.success = :success) "
            + "and (:trigger is null or r.triggerType = :trigger) order by r.id desc",
            countQuery = "select count(r) from ScheduledReportRun r where r.reportId = :reportId "
                    + "and (:success is null or r.success = :success) "
                    + "and (:trigger is null or r.triggerType = :trigger)")
    Page<ScheduledReportRun> search(@Param("reportId") Long reportId,
                                    @Param("success") Boolean success,
                                    @Param("trigger") String trigger,
                                    Pageable pageable);

    @Transactional
    @Modifying
    @Query("delete from ScheduledReportRun r where r.reportId = :reportId and r.id < :cutoffId")
    int deleteOlderThan(@Param("reportId") Long reportId,
                        @Param("cutoffId") Long cutoffId);

    @Transactional
    @Modifying
    @Query("delete from ScheduledReportRun r where r.finishedAt < :cutoff")
    int deleteFinishedBefore(@Param("cutoff") Instant cutoff);
}
