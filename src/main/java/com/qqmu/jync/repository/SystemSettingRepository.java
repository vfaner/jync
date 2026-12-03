package com.qqmu.jync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.SystemSetting;

@Transactional(readOnly = true)
public interface SystemSettingRepository extends JpaRepository<SystemSetting, String> {
}
