package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;

@Transactional(readOnly = true)
public interface ChangeLogRepository extends JpaRepository<ChangeLog, Long> {

    Page<ChangeLog> findByProjectIdOrderByOccurredAtDesc(Long projectId, Pageable pageable);

    /** One resolution state's rows, newest first; used by the DDL-task support tool. */
    Page<ChangeLog> findByProjectIdAndResolutionStatusOrderByOccurredAtDesc(
            Long projectId, String resolutionStatus, Pageable pageable);

    Page<ChangeLog> findAllByOrderByOccurredAtDesc(Pageable pageable);

    /** The dashboard feed is a glance, not a report: ten rows; the full list lives at /change-logs. */
    List<ChangeLog> findTop10ByOrderByOccurredAtDesc();

    /**
     * Per-hour totals for the dashboard trend chart, grouped in the database.
     *
     * <p>Bucketing in Java would mean loading a day of traffic into memory first, on the very
     * metadata store the page exists to watch. The bucket is grouped from the calendar fields:
     * HQL's {@code year/month/day/hour} go through the Hibernate dialect, so the query runs on
     * every supported metadata store. A native {@code date_trunc('hour', …)} did not — H2 and
     * PostgreSQL have it, MySQL does not, and a deployment that moved its metadata to MySQL got
     * {@code FUNCTION date_trunc does not exist} on the dashboard and the project performance
     * page. The parameters are {@link Instant}, so Hibernate binds them in the session time zone
     * pinned to UTC in application.yml.
     *
     * <p>Row shape: {@code (year, month, day, hour, count, affectedRows)}. The caller rebuilds
     * the UTC hour boundary with {@code LocalDateTime.of(...).toInstant(UTC)}. Hours with no
     * traffic are absent — the caller fills them, because a chart must not compress a quiet
     * night.
     *
     * <p>One row per hour, whatever mix of change types the hour holds: the CDC window
     * summaries are {@code INFO} rows and the row changes they describe must land in the same
     * bucket. The dashboard's other line does not come from here — ETL runs have their own
     * history table.
     */
    @Query("select year(c.occurredAt), month(c.occurredAt), day(c.occurredAt), "
            + "hour(c.occurredAt), count(c), coalesce(sum(c.affectedRows), 0) "
            + "from ChangeLog c where c.occurredAt >= :since and c.occurredAt <= :until "
            + "group by year(c.occurredAt), month(c.occurredAt), day(c.occurredAt), "
            + "hour(c.occurredAt) "
            + "order by year(c.occurredAt), month(c.occurredAt), day(c.occurredAt), "
            + "hour(c.occurredAt)")
    List<Object[]> hourlySeriesBetween(@Param("since") Instant since,
                                       @Param("until") Instant until);

    /**
     * Per-minute change counts for one project, split by change type.
     *
     * <p>Minute is the finest bucket any page asks for; the caller re-buckets into its range
     * (10 minutes, an hour) in memory. Grouping at minute granularity keeps the row count
     * bounded — at most {@code minutes × 3} rows for a week — so the page never loads a raw
     * change log into memory just to draw a line.
     *
     * <p>Same dialect-portable calendar grouping as {@link #hourlySeriesBetween}; row shape is
     * {@code (year, month, day, hour, minute, changeType, count)}.
     */
    @Query("select year(c.occurredAt), month(c.occurredAt), day(c.occurredAt), "
            + "hour(c.occurredAt), minute(c.occurredAt), c.changeType, count(c) "
            + "from ChangeLog c where c.projectId = :projectId "
            + "and c.occurredAt >= :since and c.occurredAt <= :until "
            + "group by year(c.occurredAt), month(c.occurredAt), day(c.occurredAt), "
            + "hour(c.occurredAt), minute(c.occurredAt), c.changeType")
    List<Object[]> minutelyChangesForProject(@Param("projectId") Long projectId,
                                             @Param("since") Instant since,
                                             @Param("until") Instant until);

    /** The hottest tables of one project in the window; the caller caps the page size. */
    @Query(value = "select object_name, count(*) from change_log "
            + "where project_id = :projectId and object_name is not null "
            + "and object_type in ('TABLE', 'DATA') "
            + "and occurred_at >= :since and occurred_at <= :until "
            + "group by object_name order by count(*) desc",
            nativeQuery = true)
    List<Object[]> topChangedObjects(@Param("projectId") Long projectId,
                                     @Param("since") Instant since,
                                     @Param("until") Instant until,
                                     Pageable pageable);

    long countByProjectId(Long projectId);

    /**
     * Skipped-DDL task rows whose {@code details_hash} is still missing — rows written before
     * the column existed. Has no large-text predicate on purpose: the statement is hashed in Java,
     * because the column was a PostgreSQL {@code oid} before 2.6 and could not be compared
     * with text at all.
     */
    List<ChangeLog> findByResolutionStatusIsNotNullAndDetailsHashIsNull();

    /** The alert evaluator's window: failed rows recent enough to describe a live fault. */
    List<ChangeLog> findBySuccessFalseAndOccurredAtAfter(Instant since);

    /** One scan for both numbers: the digest no longer walks the window twice. */
    @org.springframework.data.jpa.repository.Query(
            "select r.success, count(r) from ChangeLog r"
                    + " where r.occurredAt >= :since group by r.success")
    java.util.List<Object[]> countBySuccessSince(
            @org.springframework.data.repository.query.Param("since") Instant since);

    /** Same shape for a closed report window; used by weekly/monthly summaries. */
    @org.springframework.data.jpa.repository.Query(
            "select r.success, count(r) from ChangeLog r"
                    + " where r.occurredAt >= :since and r.occurredAt < :until group by r.success")
    java.util.List<Object[]> countBySuccessBetween(
            @org.springframework.data.repository.query.Param("since") Instant since,
            @org.springframework.data.repository.query.Param("until") Instant until);

    @org.springframework.data.jpa.repository.Query(
            "select r.success, count(r) from ChangeLog r"
                    + " where r.occurredAt >= :since and r.occurredAt < :until"
                    + " and r.objectType in (com.qqmu.jync.model.ObjectType.TABLE,"
                    + " com.qqmu.jync.model.ObjectType.DATA)"
                    + " and (:projectId is null or r.projectId = :projectId) group by r.success")
    java.util.List<Object[]> countBySuccessBetweenScoped(
            @org.springframework.data.repository.query.Param("since") Instant since,
            @org.springframework.data.repository.query.Param("until") Instant until,
            @org.springframework.data.repository.query.Param("projectId") Long projectId);

    @org.springframework.data.jpa.repository.Query(
            "select count(distinct r.objectName) from ChangeLog r"
                    + " where r.occurredAt >= :since and r.occurredAt < :until"
                    + " and r.objectName is not null and r.objectName <> ''"
                    + " and r.objectType in (com.qqmu.jync.model.ObjectType.TABLE,"
                    + " com.qqmu.jync.model.ObjectType.DATA)"
                    + " and (:projectId is null or r.projectId = :projectId)")
    long countDistinctObjectsBetweenScoped(
            @org.springframework.data.repository.query.Param("since") Instant since,
            @org.springframework.data.repository.query.Param("until") Instant until,
            @org.springframework.data.repository.query.Param("projectId") Long projectId);

    @org.springframework.data.jpa.repository.Query(
            "select coalesce(sum(r.affectedRows), 0) from ChangeLog r"
                    + " where r.occurredAt >= :since and r.occurredAt < :until"
                    + " and r.objectType in (com.qqmu.jync.model.ObjectType.TABLE,"
                    + " com.qqmu.jync.model.ObjectType.DATA)"
                    + " and (:projectId is null or r.projectId = :projectId)")
    long sumAffectedRowsBetweenScoped(
            @org.springframework.data.repository.query.Param("since") Instant since,
            @org.springframework.data.repository.query.Param("until") Instant until,
            @org.springframework.data.repository.query.Param("projectId") Long projectId);

    @org.springframework.data.jpa.repository.Query(
            "select r from ChangeLog r where r.success = false"
                    + " and r.occurredAt >= :since and r.occurredAt < :until"
                    + " and r.objectType in (com.qqmu.jync.model.ObjectType.TABLE,"
                    + " com.qqmu.jync.model.ObjectType.DATA)"
                    + " and (:projectId is null or r.projectId = :projectId)"
                    + " order by r.occurredAt desc")
    java.util.List<ChangeLog> topFailuresBetweenScoped(
            @org.springframework.data.repository.query.Param("since") Instant since,
            @org.springframework.data.repository.query.Param("until") Instant until,
            @org.springframework.data.repository.query.Param("projectId") Long projectId,
            org.springframework.data.domain.Pageable pageable);

    /**
     * A bounded failure history for the AI support assistant.
     *
     * <p>The alert board only holds conditions that are still active, so a task that failed
     * overnight and recovered before morning is invisible there. These two finders keep the
     * read bounded (twenty rows, newest first) whether the question is about one project or
     * the whole installation.
     */
    List<ChangeLog> findTop20BySuccessFalseAndOccurredAtAfterOrderByOccurredAtDesc(Instant since);

    List<ChangeLog> findTop20BySuccessFalseAndOccurredAtBetweenOrderByOccurredAtDesc(
            Instant since, Instant until);

    List<ChangeLog> findTop20ByProjectIdAndSuccessFalseAndOccurredAtAfterOrderByOccurredAtDesc(
            Long projectId, Instant since);

    /**
     * The newest row for a project, successful or not — "did Jync see anything at all?".
     *
     * <p>The AI diagnosis pairs it with the newest successful row: a recent failure with an
     * older success means changes reach Jync but writes fail; both old means the source's
     * cursor never moved, and the cause is on the read side.
     */
    Optional<ChangeLog> findFirstByProjectIdOrderByOccurredAtDesc(Long projectId);

    Optional<ChangeLog> findFirstByProjectIdAndSuccessTrueOrderByOccurredAtDesc(Long projectId);

    /**
     * The project's DDL tasks that are still open.
     *
     * <p>Used to tell whether a column is already covered by an open task — a column that
     * an open task adds must not be replayed twice. Only a skipped DDL opens a task, so a
     * non-null {@code resolution_status} is the marker. The predicate deliberately does not
     * look at {@code details}: it is a large text column, and older PostgreSQL stores held it
     * as {@code oid}, where a {@code like} did not compile — this query runs whenever a CDC
     * consumer starts.
     */
    @Query("select c from ChangeLog c where c.projectId = :projectId"
            + " and c.resolutionStatus is not null"
            + " and c.resolutionStatus <> 'PROCESSED'"
            + " order by c.id desc")
    List<ChangeLog> findOpenDdlTasks(@Param("projectId") Long projectId);

    /**
     * How many DDL tasks are still open for the project.
     *
     * <p>An open task means the target may still be missing a column, so the column
     * projection has to stay on across a restart. A count keeps the large detail text in the
     * database; the open marker is {@code resolution_status}, never that text.
     */
    @Query("select count(c) from ChangeLog c where c.projectId = :projectId"
            + " and c.resolutionStatus is not null"
            + " and c.resolutionStatus <> 'PROCESSED'")
    long countOpenDdlTasks(@Param("projectId") Long projectId);

    /**
     * Whether the exact binlog event was already filed, whatever the task's state.
     *
     * <p>A consumer restart re-reads a DDL it has already filed; the in-memory dedupe map
     * died with the previous process, so this row is the only surviving record of the
     * event. Position <em>and</em> statement are the identity: the position alone is not,
     * because a rebuilt binlog reuses an offset for a different statement. The task's
     * status is deliberately not part of the check — the position only advances on commit,
     * so a dismissed or already-executed task is still the same event and must not be
     * raised again. The statement is matched by its {@code details_hash}, not the large text.
     */
    @Query("select count(c) from ChangeLog c where c.projectId = :projectId"
            + " and c.detailsHash = :detailsHash"
            + " and c.gapStartFile = :file and c.gapStartPos = :pos")
    long countDdlTasksAt(@Param("projectId") Long projectId,
                         @Param("file") String file, @Param("pos") Long pos,
                         @Param("detailsHash") String detailsHash);

    /** The same check for sources that report no binlog position (LogMiner): text identity. */
    @Query("select count(c) from ChangeLog c where c.projectId = :projectId"
            + " and c.detailsHash = :detailsHash"
            + " and c.resolutionStatus is not null"
            + " and c.resolutionStatus <> 'PROCESSED'")
    long countOpenDdlTasksByHash(@Param("projectId") Long projectId,
                                 @Param("detailsHash") String detailsHash);

    /** Successful rows of one type, used to spot row-count repairs in the last few minutes. */
    List<ChangeLog> findByChangeTypeAndOccurredAtAfter(ChangeType type, Instant since);

    // Failure-only view of the log: the operator triaging problems wants the error rows
    // without the successful traffic around them.
    Page<ChangeLog> findByProjectIdAndSuccessFalseOrderByOccurredAtDesc(Long projectId,
                                                                        Pageable pageable);

    Page<ChangeLog> findBySuccessFalseOrderByOccurredAtDesc(Pageable pageable);

    /*
     * Content-only variants: the caller already ran the COUNT it needs for the pager clamp,
     * so asking Spring Data for another Page would execute a second COUNT on a table that
     * can hold millions of rows. These return just the window; the caller builds PageImpl
     * with the total it already knows.
     */
    @Query("select c from ChangeLog c where c.projectId = :projectId order by c.occurredAt desc")
    List<ChangeLog> pageContentByProjectId(@Param("projectId") Long projectId, Pageable pageable);

    @Query("select c from ChangeLog c order by c.occurredAt desc")
    List<ChangeLog> pageContentAll(Pageable pageable);

    @Query("select c from ChangeLog c where c.projectId = :projectId and c.success = false "
            + "order by c.occurredAt desc")
    List<ChangeLog> pageContentByProjectIdAndFailed(@Param("projectId") Long projectId,
                                                    Pageable pageable);

    @Query("select c from ChangeLog c where c.success = false order by c.occurredAt desc")
    List<ChangeLog> pageContentFailed(Pageable pageable);

    /**
     * The newest failure of one project — the row an operator means by "what went wrong".
     *
     * <p>A derived single-result query, not the paged failure view: the AI support assistant
     * asks for exactly one row and must not pay for a count query it will never read.
     */
    Optional<ChangeLog> findFirstByProjectIdAndSuccessFalseOrderByOccurredAtDesc(Long projectId);

    long countByProjectIdAndSuccessFalse(Long projectId);

    long countBySuccessFalse();

    /**
     * The dashboard tile's counts, over the very same window the trend chart draws. Both ends
     * are real: a change stamped in the future (a node whose clock runs ahead) must not sit in
     * a "last 24 hours" total that the chart can never show.
     */
    long countByOccurredAtBetween(Instant from, Instant to);

    @Query("select coalesce(sum(c.affectedRows), 0) from ChangeLog c "
            + "where c.occurredAt >= :from and c.occurredAt <= :to")
    long sumAffectedRowsBetween(@Param("from") Instant from, @Param("to") Instant to);

    /** Per-project row totals for the shown projects, in one query instead of one per project. */
    @Query("select c.projectId, coalesce(sum(c.affectedRows), 0) "
            + "from ChangeLog c where c.projectId in :projectIds group by c.projectId")
    List<Object[]> sumAffectedRowsGroupedByProject(@Param("projectIds") List<Long> projectIds);

    // Bulk, not a derived delete: a derived delete loads each entity (including the large
    // detail text) before removing it. Project deletion needs only the rows gone, not their contents.
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c where c.projectId = :projectId")
    int deleteByProjectId(@Param("projectId") Long projectId);

    /** Remove every entry in bulk; returns the number of rows deleted. */
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c")
    int deleteAllBulk();

    /**
     * The clear button removes history, not work.
     *
     * <p>An open skipped-DDL task is a {@code success = false} row, but deleting it cancels
     * the projection gate and the replay entry point the administrator still needs. The
     * retention pruner already keeps these rows; every clear path does the same, with the
     * very predicate the pruner uses. Only a skipped DDL sets {@code resolution_status}, so
     * that column alone separates a task from history; the {@code details} text is not read
     * (older PostgreSQL stores held it as {@code oid}, where {@code like} raised a type
     * error) and its null handling no longer needs a special case.
     */
    String CLEARABLE = " and (c.resolutionStatus is null or c.resolutionStatus = 'PROCESSED')";

    /** Remove only the failed entries of one project, in bulk. */
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c where c.projectId = :projectId and c.success = false"
            + CLEARABLE)
    int deleteByProjectIdAndSuccessFalse(@Param("projectId") Long projectId);

    /** Remove every failed entry, in bulk. */
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c where c.success = false" + CLEARABLE)
    int deleteAllSuccessFalse();

    /** Full clear of one project's log, keeping the DDL tasks that are still open. */
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c where c.projectId = :projectId" + CLEARABLE)
    int deleteByProjectIdKeepingOpenDdlTasks(@Param("projectId") Long projectId);

    /** Full clear of every project's log, keeping the DDL tasks that are still open. */
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c where 1 = 1" + CLEARABLE)
    int deleteAllBulkKeepingOpenDdlTasks();

    /**
     * The date-based purge's scope: an optional project and an optional errors-only filter,
     * mirroring the page the operator is looking at, plus the same open-DDL-task protection
     * every other removal path uses. Null project / false failedOnly mean "no restriction".
     */
    String PURGE_SCOPE = " and (:projectId is null or c.projectId = :projectId)"
            + " and (:failedOnly = false or c.success = false)" + CLEARABLE;

    /**
     * Removes entries on or before the cutoff day (the caller passes the start of the next
     * day), in bulk and keeping open DDL tasks. Returns the number of rows removed so the
     * service can audit the real count.
     */
    @Transactional
    @Modifying
    @Query("delete from ChangeLog c where c.occurredAt < :cutoff" + PURGE_SCOPE)
    int purgeBefore(@Param("cutoff") Instant cutoff, @Param("projectId") Long projectId,
                    @Param("failedOnly") boolean failedOnly);

    /**
     * Retention pruning for the audit trail.
     *
     * <p>A bulk update/delete query requires a transaction, and the caller (the pruner) must
     * stay outside one so it can swallow failures without hitting a rollback-only commit.
     */
    @Modifying
    @Transactional
    @Query("delete from ChangeLog c where c.occurredAt < :before"
            + " and (c.resolutionStatus is null or c.resolutionStatus = 'PROCESSED')")
    int deleteOlderThan(@Param("before") Instant before);
}
