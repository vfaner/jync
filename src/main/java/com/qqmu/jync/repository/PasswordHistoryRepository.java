package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.PasswordHistory;

@Transactional(readOnly = true)
public interface PasswordHistoryRepository extends JpaRepository<PasswordHistory, Long> {

    List<PasswordHistory> findTop25ByUserIdOrderByCreatedAtDesc(Long userId);

    @Transactional
    void deleteByUserIdAndIdNotIn(Long userId, List<Long> keep);

    @Transactional
    void deleteAllByIdInBatch(Iterable<Long> ids);
}
