package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ApiWebhook;

@Transactional(readOnly = true)
public interface ApiWebhookRepository extends JpaRepository<ApiWebhook, Long> {

    List<ApiWebhook> findAllByOrderByIdDesc();

    List<ApiWebhook> findByEnabledTrue();

    @Transactional
    @Modifying
    @Query("update ApiWebhook w set w.ownerUsername = :newName"
            + " where w.ownerUsername = :oldName")
    int renameOwner(@Param("oldName") String oldName, @Param("newName") String newName);

    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from ApiWebhook e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
