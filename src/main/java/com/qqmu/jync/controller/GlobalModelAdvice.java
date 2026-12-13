package com.qqmu.jync.controller;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.info.BuildProperties;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ModelAttribute;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.ai.support.SupportAssistantService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.settings.AiAvailability;
import com.qqmu.jync.service.settings.UpdateCheckResolver;

/**
 * Model attributes the shared layout needs on every page.
 *
 * <p>The REST endpoints also match this advice, but a model attribute is inert for a
 * {@code @ResponseBody} handler, so there is nothing to exclude.
 */
@ControllerAdvice
public class GlobalModelAdvice {

    /** Optional so MVC slice tests keep their constructors; absent = legacy 6-char rule. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.SecurityPolicyService securityPolicy;


    private static final DateTimeFormatter BUILD_TIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'UTC'xxx");
    /** Stable for one JVM run, different after every IDE restart (no build-info). */
    private static final long PROCESS_STARTED_AT = System.currentTimeMillis();

    private final String githubUrl;
    private final String siteUrl;
    private final SyncProperties properties;
    private final ObjectProvider<BuildProperties> buildProperties;
    /** The configuration-file value, and the stand-in when the resolver bean is absent. */
    private final boolean configuredUpdateCheckEnabled;
    private final ObjectProvider<UpdateCheckResolver> updateCheckResolver;
    private final ObjectProvider<AiAvailability> aiAvailability;
    private final ObjectProvider<SupportAssistantService> supportAssistant;
    private final DateTimeFormatter buildTimeFormatter;

    @Autowired
    public GlobalModelAdvice(@Value("${app.github-url}") String githubUrl,
                             @Value("${app.site-url:}") String siteUrl,
                             SyncProperties properties,
                             ObjectProvider<BuildProperties> buildProperties,
                             @Value("${app.update-check.enabled:true}") boolean updateCheckEnabled,
                             ObjectProvider<UpdateCheckResolver> updateCheckResolver,
                             ObjectProvider<AiAvailability> aiAvailability,
                             ObjectProvider<SupportAssistantService> supportAssistant) {
        this(githubUrl, siteUrl, properties, buildProperties, updateCheckEnabled,
                updateCheckResolver, ZoneId.systemDefault(), aiAvailability, supportAssistant);
    }

    /** Test seam: the display zone is pinned so the rendered stamp does not depend on the JVM. */
    GlobalModelAdvice(String githubUrl,
                      String siteUrl,
                      SyncProperties properties,
                      ObjectProvider<BuildProperties> buildProperties,
                      boolean updateCheckEnabled,
                      ZoneId buildTimeZone) {
        this(githubUrl, siteUrl, properties, buildProperties, updateCheckEnabled, null,
                buildTimeZone, null, null);
    }

    GlobalModelAdvice(String githubUrl,
                      String siteUrl,
                      SyncProperties properties,
                      ObjectProvider<BuildProperties> buildProperties,
                      boolean updateCheckEnabled,
                      ObjectProvider<UpdateCheckResolver> updateCheckResolver,
                      ZoneId buildTimeZone) {
        this(githubUrl, siteUrl, properties, buildProperties, updateCheckEnabled,
                updateCheckResolver, buildTimeZone, null, null);
    }

    GlobalModelAdvice(String githubUrl,
                      String siteUrl,
                      SyncProperties properties,
                      ObjectProvider<BuildProperties> buildProperties,
                      boolean updateCheckEnabled,
                      ObjectProvider<UpdateCheckResolver> updateCheckResolver,
                      ZoneId buildTimeZone,
                      ObjectProvider<AiAvailability> aiAvailability,
                      ObjectProvider<SupportAssistantService> supportAssistant) {
        this.githubUrl = githubUrl;
        this.siteUrl = siteUrl;
        this.properties = properties;
        this.buildProperties = buildProperties;
        this.configuredUpdateCheckEnabled = updateCheckEnabled;
        this.updateCheckResolver = updateCheckResolver;
        this.aiAvailability = aiAvailability;
        this.supportAssistant = supportAssistant;
        this.buildTimeFormatter = BUILD_TIME_FORMATTER.withZone(buildTimeZone);
    }

    /**
     * Whether the floating assistant is rendered at all.
     *
     * <p>Writer roles only: a VIEWER has no questions about running state they may act on, and
     * the endpoint refuses them anyway. The availability check is cached inside the service for
     * a few seconds, because this runs on every page render.
     */
    @ModelAttribute("supportEnabled")
    public boolean supportEnabled() {
        if (!AccessGuard.current().canWrite()) {
            return false;
        }
        AiAvailability ai = aiAvailability == null ? null : aiAvailability.getIfAvailable();
        if (ai == null || ai.isHardDisabled()) {
            return false;
        }
        SupportAssistantService service = supportAssistant == null
                ? null : supportAssistant.getIfAvailable();
        return service != null && service.isAvailable();
    }

    /**
     * Running artifact version with a leading {@code v} for the header and footer, or
     * {@code null} for IDE runs without {@code build-info.properties} (templates then hide it).
     */
    /** True when the upgrade button should explain image replacement instead of jar swap. */
    @ModelAttribute("containerDeployment")
    public boolean containerDeployment() {
        return com.qqmu.jync.config.DeploymentMode.isContainer();
    }

    @ModelAttribute("appVersion")
    public String appVersion() {
        BuildProperties props = buildProperties.getIfAvailable();
        if (props == null || !StringUtils.hasText(props.getVersion())) {
            return null;
        }
        return "v" + props.getVersion().trim();
    }

    /**
     * Cache-busting token for CSS/JS, deliberately separate from {@link #appVersion()}.
     * A same-version rebuild (the common support flow) keeps {@code appVersion} unchanged;
     * browsers then keep the old {@code app.js} and any new fragment polling silently does
     * not run. The build timestamp changes on every jar, so it also distinguishes IDE runs
     * (no build-info) without exposing a misleading version in the header.
     */
    @ModelAttribute("assetVersion")
    public String assetVersion() {
        BuildProperties props = buildProperties.getIfAvailable();
        String version = props == null || !StringUtils.hasText(props.getVersion())
                ? "dev" : props.getVersion().trim();
        Instant time = props == null ? null : props.getTime();
        // Include the process start even when build-info exists: an IDE restart reuses the
        // previous Maven build-info timestamp, so a same-version app.js would otherwise stay
        // cached and silently keep old fragment-refresh behaviour. Static files are small;
        // one re-download per process start is cheaper than a stale UI.
        return version + "-" + (time == null ? "dev" : time.toEpochMilli())
                + "-" + PROCESS_STARTED_AT;
    }

    /**
     * Build timestamp of the running artifact, or {@code null} when the artifact carries no
     * build-info.
     *
     * <p>The version string alone is not enough to identify a running build: a repackaged
     * release keeps the same version. Support reads this stamp next to the version to tell
     * an overwritten same-version jar from the original. The wall clock is the server's zone,
     * like every other timestamp in the UI, and the explicit {@code UTC±HH:MM} offset keeps
     * the instant unambiguous no matter which zone rendered it — a bare "03:20 UTC" next to a
     * user who built at 11:20 reads as a wrong clock, not as a time-zone difference.
     */
    @ModelAttribute("appBuildTime")
    public String buildTime() {
        BuildProperties props = buildProperties.getIfAvailable();
        Instant time = props == null ? null : props.getTime();
        if (time == null) {
            return null;
        }
        return buildTimeFormatter.format(time);
    }

    /**
     * The global full-load batch default, shown as the empty field's placeholder.
     *
     * <p>An empty project field means "use the global default"; without the number on screen
     * there is no baseline for the user to tune against. A placeholder, not a prefilled
     * value: prefilling would save an explicit override for every project the user opens.
     */
    @ModelAttribute("fullLoadBatchDefault")
    public int fullLoadBatchDefault() {
        return properties.getFullLoadBatchSize();
    }

    /** The global full-load parallelism default, same placeholder contract as the batch. */
    @ModelAttribute("fullLoadParallelismDefault")
    public int fullLoadParallelismDefault() {
        return properties.getFullLoadParallelism();
    }

    /** Global pool size, shown as the placeholder of a connection's own override. */
    @ModelAttribute("poolSizeDefault")
    public int poolSizeDefault() {
        return Math.max(2, properties.getMaxPoolSize());
    }

    /** Repository link used by the nav icon and the donate dialog. */
    @ModelAttribute("githubUrl")
    public String githubUrl() {
        return githubUrl;
    }

    /** Official site root, used by the donate dialog to link to the public sponsor board. */
    @ModelAttribute("siteUrl")
    public String siteUrl() {
        return siteUrl;
    }

    /**
     * Whether the layout may render the update badge and the dashboard prompt at all.
     *
     * <p>Read on every request so an air-gapped deployment can turn the check off from the
     * 系统配置 page without a rebuild. The page switch wins over the configuration default; a
     * slice that imports this advice without the resolver bean (no database) keeps the
     * configuration value it was handed, so layout tests stay self-contained.
     */
    @ModelAttribute("updateCheckEnabled")
    public boolean updateCheckEnabled() {
        UpdateCheckResolver resolver = updateCheckResolver == null
                ? null : updateCheckResolver.getIfAvailable();
        return resolver == null ? configuredUpdateCheckEnabled : resolver.isEnabled();
    }

    /**
     * Whether the AI feature is shown at all.
     *
     * <p>The page switch wins over the configuration default, so an operator can hide the
     * feature without a restart; {@code sync.ai.enabled=false} still pins it off. A slice that
     * imports this advice without the availability bean (no database) keeps the configuration
     * value it was handed, so layout tests stay self-contained.
     */
    @ModelAttribute("aiEnabled")
    public boolean aiEnabled() {
        AiAvailability ai = aiAvailability == null ? null : aiAvailability.getIfAvailable();
        return ai == null ? properties.getAi().isEnabled() : ai.isEnabled();
    }

    /**
     * The signed-in user's name, or {@code null} on the login page.
     *
     * <p>Exposing the identity through the existing advice is what lets templates write
     * {@code th:if="${isAdmin}"} without adding a Thymeleaf security dialect to the build — one
     * more dependency to hide a button is a poor trade when the layout already reads global
     * attributes from here.
     *
     * <p>A name rather than the principal object, because a name is all the layout needs and
     * publishing the object would couple the templates to whichever {@code UserDetails}
     * implementation happens to be in the context.
     */
    @ModelAttribute("currentUsername")
    public String currentUsername() {
        Authentication auth = authentication();
        return auth == null ? null : auth.getName();
    }

    /**
     * Drives every write control in the templates.
     *
     * <p>Read from the granted authorities rather than by casting the principal to
     * {@link SyncUserDetails}: the role is what the authorization rules actually check, so
     * checking the same thing here keeps the buttons and the filter chain from disagreeing.
     */
    @ModelAttribute("isAdmin")
    public boolean isAdmin() {
        Authentication auth = authentication();
        if (auth == null) {
            return false;
        }
        return auth.getAuthorities().stream()
                .anyMatch(a -> UserRole.ADMIN.authority().equals(a.getAuthority()));
    }

    /** Per-row ownership questions; templates call {@code access.canEdit(row.ownerUsername)}. */
    @ModelAttribute("access")
    public AccessGuard access() {
        return AccessGuard.current();
    }

    @ModelAttribute("isOps")
    public boolean isOps() {
        return AccessGuard.current().isOps();
    }

    /** Drives page-level create buttons; row-level controls use {@code access.canEdit(...)}. */
    @ModelAttribute("canWrite")
    public boolean canWrite() {
        return AccessGuard.current().canWrite();
    }

    /**
     * Whether the signed-in principal came from the OA sign-in endpoint. Such users have no
     * password in this application, so the user menu hides the change-password entry.
     */
    @ModelAttribute("externalUser")
    public boolean externalUser() {
        Authentication auth = authentication();
        return auth != null
                && auth.getPrincipal() instanceof SyncUserDetails
                && ((SyncUserDetails) auth.getPrincipal()).isExternal();
    }

    /** Drives the forced password modal when the rotation policy expired the password. */
    @ModelAttribute("passwordExpired")
    public boolean passwordExpired() {
        Authentication auth = authentication();
        return auth != null
                && auth.getPrincipal() instanceof SyncUserDetails
                && ((SyncUserDetails) auth.getPrincipal()).isPasswordExpired();
    }

    /** 安全加固的口令策略：改密弹窗/页面在提交前就显示真实要求。 */
    @ModelAttribute("passwordMinLength")
    public int passwordMinLength() {
        return securityPolicy == null ? 6 : securityPolicy.policy().passwordMinLength();
    }

    @ModelAttribute("passwordComplexity")
    public boolean passwordComplexity() {
        return securityPolicy != null && securityPolicy.policy().passwordComplexity();
    }

    /** Drives the banner nagging about the seeded password. */
    @ModelAttribute("usingDefaultPassword")
    public boolean usingDefaultPassword() {
        Authentication auth = authentication();
        return auth != null
                && auth.getPrincipal() instanceof SyncUserDetails
                && ((SyncUserDetails) auth.getPrincipal()).isUsingDefaultPassword();
    }

    /**
     * Drives the banner warning that stored connection passwords are protected by the
     * publicly shipped default key.
     *
     * <p>Both password and salt are checked: either one left at the default keeps the key
     * derivable from the downloadable jar. Authenticated only, like the password banner —
     * on the login page there are no secrets shown yet.
     */
    @ModelAttribute("usingDefaultCryptoKey")
    public boolean usingDefaultCryptoKey() {
        Authentication auth = authentication();
        return auth != null
                && (SyncProperties.DEFAULT_CRYPTO_PASSWORD.equals(properties.getCryptoPassword())
                        || SyncProperties.DEFAULT_CRYPTO_SALT.equals(properties.getCryptoSalt()));
    }

    /**
     * The current authentication, or {@code null} when there is effectively nobody signed in.
     *
     * <p>Anonymous authentication is folded into {@code null} deliberately: it is a real
     * {@code Authentication} whose name is the literal {@code "anonymousUser"}, which would
     * otherwise be rendered in the nav as if it were an account.
     */
    private Authentication authentication() {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth == null || !auth.isAuthenticated() || auth instanceof AnonymousAuthenticationToken) {
            return null;
        }
        return auth;
    }
}
