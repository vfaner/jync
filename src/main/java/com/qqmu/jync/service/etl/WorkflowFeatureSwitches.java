package com.qqmu.jync.service.etl;

import org.springframework.stereotype.Component;

import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;

/** Global administrator switches for workflow side-effecting nodes (default enabled). */
@Component
public class WorkflowFeatureSwitches {

    private final SystemSettingService settings;

    public WorkflowFeatureSwitches(SystemSettingService settings) {
        this.settings = settings;
    }

    public boolean httpEnabled() {
        return settings == null
                || settings.getBoolean(SystemSettingKey.ETL_WORKFLOW_HTTP_ENABLED, true);
    }

    public boolean scriptEnabled() {
        return settings == null
                || settings.getBoolean(SystemSettingKey.ETL_WORKFLOW_SCRIPT_ENABLED, true);
    }
}
