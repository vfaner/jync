package com.qqmu.jync.dto;

import lombok.Getter;
import lombok.Setter;

/** Editable fields of a scheduled operations report. */
@Getter
@Setter
public class ScheduledReportForm {

    private Long id;
    private String name;
    private String description;
    private boolean enabled = true;
    private String period = "DAILY";
    private String sendTime = "09:00";
    private Integer weekday = 1;
    private Integer monthDay = 1;
    private String zone;
    private String scopeType = "ALL";
    private Long scopeId;
    /** Combined select value {@code SCOPE:id}; keeps ids from different entity types unique. */
    private String scopeTarget;
    private boolean webhookEnabled = true;
    private boolean emailEnabled;
    private boolean aiEnabled;
    private String messageTemplate;
    private boolean includeSync = true;
    private boolean includeEtl = true;
    private boolean includeAlerts = true;
}
