package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ApiWebhook;

@Transactional(readOnly = true)
public interface ApiWebhookRepository extends JpaRepository<ApiWebhook, Long> {

    List<ApiWebhook> findAllByOrderByIdDesc();

    List<ApiWebhook> findByEnabledTrue();
}
