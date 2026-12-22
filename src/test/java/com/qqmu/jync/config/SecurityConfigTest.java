package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * The authorization rules, against the real filter chain.
 *
 * <p>Deliberately asserts on the security outcome only — "was this allowed through" — and not on
 * what the handler did afterwards. A write endpoint invoked with no parameters will validate,
 * redirect, or blow up depending on the endpoint, and none of that is what these rules are for;
 * pinning it here would make the suite fail whenever unrelated validation changed.
 *
 * <p>Runs on an in-memory database so the suite does not create {@code ./data} in the working
 * directory, and with AI disabled so nothing reaches for a network client. The demo user names
 * match the seeded accounts so that the password-change endpoint can find the user in the
 * database.
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "app.github-url=https://example.com/repo",
        "sync.ai.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:sectest;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        // Never read the developer's own saved certificate: that would add an HTTPS connector
        // and a redirect to every assertion here.
        "app.tls.enabled=false",
        "app.tls.directory=target/sectest-tls"
})
class SecurityConfigTest {

    /** Representative of the whole class of writes: every mutation in the app is a POST. */
    private static final String A_WRITE = "/databases/save";

    private static final String AN_API_WRITE = "/api/databases/test";

    /**
     * The POSTs a viewer is meant to reach.
     *
     * <p>{@code /account/password} is safe to exempt because the handler takes the account from the
     * authenticated principal and not from a parameter, so it cannot be aimed at another user.
     * {@code /login/oa} is how a session is started, not a mutation of application state, and is
     * {@code permitAll} exactly like {@code POST /login}.
     */
    private static final Set<String> VIEWER_MAY_POST = Set.of("/account/password",
            "/account/totp/start", "/account/totp/confirm", "/account/totp/disable",
            "/login/oa", "/login/otp",
            // No session exists at drain time: a pod hook calls it on loopback with a shared
            // secret (X-Jync-Drain-Token). Blank secret = endpoint disabled (404).
            "/api/cluster/drain");

    @Autowired
    private MockMvc mvc;

    @Autowired
    private RequestMappingHandlerMapping handlerMapping;

    @Autowired
    private org.springframework.boot.web.server.autoconfigure.ServerProperties serverProperties;

    @Test
    void sessionCookieCarriesHardeningFlagsByDefault() {
        org.springframework.boot.web.server.Cookie cookie =
                serverProperties.getServlet().getSession().getCookie();
        assertThat(cookie.getHttpOnly()).isTrue();
        assertThat(String.valueOf(cookie.getSameSite()).toLowerCase()).isEqualTo("lax");
        // Secure stays opt-in (JYN_COOKIE_SECURE) so plain-HTTP local installs keep working.
        assertThat(cookie.getSecure()).isFalse();
    }

    private int statusOf(org.springframework.test.web.servlet.RequestBuilder request) throws Exception {
        return mvc.perform(request).andReturn().getResponse().getStatus();
    }

    /**
     * A principal the filter chain treats as a real authenticated user.
     *
     * <p>Built from a detached {@link AppUser} rather than with {@code user("view").roles(...)},
     * because {@code AuthController} reads the principal as a {@link SyncUserDetails} and a plain
     * mock user would arrive as {@code null} there.
     */
    private static RequestPostProcessor as(String username, UserRole role) {
        return as(username, role, false);
    }

    private static RequestPostProcessor as(String username, UserRole role,
                                           boolean usingDefaultPassword) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(username);
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        SyncUserDetails principal = new SyncUserDetails(user, usingDefaultPassword);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    private static RequestPostProcessor asViewer() {
        return as("view", UserRole.VIEWER);
    }

    private static RequestPostProcessor asOps() {
        return as("ops", UserRole.OPS);
    }

    private static RequestPostProcessor asAdmin() {
        return as("admin", UserRole.ADMIN);
    }

    // ── Nobody signed in ───────────────────────────────────────────────────────

    @Test
    void aPageRedirectsToTheLoginForm() throws Exception {
        mvc.perform(get("/"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/login"));
    }

    /**
     * An expired session must not answer {@code fetch()} with a login page.
     *
     * <p>{@code postJson()} degrades anything it cannot parse as JSON to the literal string
     * {@code "HTTP <status>"}, so an HTML redirect here would reach the user as a bare number.
     */
    @Test
    void anApiCallGetsJsonNotARedirect() throws Exception {
        mvc.perform(get("/api/databases/discover-drivers"))
                .andExpect(status().isUnauthorized())
                .andExpect(result -> assertThat(result.getResponse().getContentType())
                        .contains("application/json"));
    }

    @Test
    void theLoginPagesAndTheirAssetsAreReachable() throws Exception {
        // /login itself depends on the stored mode (and may 302 to the portal), so this test
        // only pins what must always be reachable; LoginPageModeViewTest covers the dispatch.
        assertThat(statusOf(get("/login/local"))).isEqualTo(200);
        mvc.perform(get("/css/app.css")).andExpect(status().isOk());
        mvc.perform(get("/js/app.js")).andExpect(status().isOk());
    }

    /**
     * OA sign-in is a second login form, so it must be reachable without a session — and its rule
     * has to sit above the blanket {@code POST /** → ADMIN}, or an anonymous user gets a 302 to
     * {@code /?denied} before the handler ever runs.
     *
     * <p>Allowed through, the handler answers the disabled configuration (no OA row exists in this
     * in-memory database) with its own redirect, which is the proof the request reached it.
     */
    @Test
    void theOaLoginEndpointIsOpenToAnonymousUsers() throws Exception {
        mvc.perform(post("/login/oa").with(csrf())
                        .param("username", "someone")
                        .param("password", "secret"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/login?oaDisabled"));
    }

    /**
     * Being anonymous is not a reason to skip CSRF: the form still needs the token.
     *
     * <p>A missing token here means the browser posted a page whose session is gone (an old tab,
     * a back/forward restore). The answer has to be the sign-in page with an expiry note, not
     * {@code /?denied}: nobody who is not signed in can be "denied a permission", and the entry
     * point that handles {@code /?denied} saves it as the post-login destination — the next
     * successful sign-in then replays a URL whose banner claims the caller has no rights.
     */
    @Test
    void aStaleSignInFormIsAnsweredWithTheFormItself() throws Exception {
        mvc.perform(post("/login/oa")
                        .param("username", "someone")
                        .param("password", "secret"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/login/local?expired"));
    }

    // ── VIEWER ─────────────────────────────────────────────────────────────────

    @Test
    void aViewerCanReadEveryListingPage() throws Exception {
        for (String page : new String[] {"/", "/projects", "/etl", "/databases", "/ai",
                "/change-logs", "/migrations", "/migrations/es-to-easysearch",
                "/migrations/mongodb-to-mongodb", "/migrations/mongodb-to-kingbase"}) {
            assertThat(statusOf(get(page).with(asViewer()))).as(page).isEqualTo(200);
        }
    }

    /**
     * An HTML write is refused with a redirect to {@code /?denied} (302) rather than a bare 403,
     * because the {@link org.springframework.security.web.access.AccessDeniedHandler} sends the
     * browser to a page that can render a message.
     */
    @Test
    void aViewerCannotWrite() throws Exception {
        assertThat(statusOf(post(A_WRITE).with(asViewer()).with(csrf())))
                .isEqualTo(302);
    }

    /** A rejected write on a JSON endpoint has to come back as JSON. */
    @Test
    void aViewersApiWriteIsRefusedInJson() throws Exception {
        mvc.perform(post(AN_API_WRITE).with(asViewer()).with(csrf()))
                .andExpect(status().isForbidden())
                .andExpect(result -> assertThat(result.getResponse().getContentType())
                        .contains("application/json"));
    }

    /**
     * Form pages write nothing, but a read-only user has no use for a form whose Save button is
     * guaranteed to fail. Driver discovery is a form helper, so it is locked with the form.
     */
    @Test
    void aViewerIsNotOfferedTheFormPages() throws Exception {
        // HTML pages redirect to /?denied; API endpoints return 403.
        for (String page : new String[] {"/databases/new", "/projects/new", "/projects/bulk",
                "/etl/new", "/etl/1/edit", "/etl/batches/new", "/etl/batches/1/edit",
                "/ai/new", "/migrations/es-to-easysearch/new",
                "/migrations/es-to-easysearch/1/edit",
                "/migrations/mongodb-to-mongodb/new",
                "/migrations/mongodb-to-kingbase/new", "/migrations/connections",
                "/migrations/connections/new", "/migrations/connections/1/edit",
                "/redis/targets", "/redis/targets/new", "/redis/targets/1/edit",
                // Holds the configuration export/import and the metadata-database switch;
                // every action on it is an admin write.
                "/system-config"}) {
            assertThat(statusOf(get(page).with(asViewer()))).as(page).isEqualTo(302);
        }
        assertThat(statusOf(get("/api/databases/discover-drivers").with(asViewer())))
                .isEqualTo(403);
        // Index discovery dials the configured endpoint, so it is admin-only even though it
        // only reads.
        assertThat(statusOf(get("/api/migrations/indices").with(asViewer())))
                .isEqualTo(403);
    }

    /**
     * Spring 7 removed trailing-slash matching, and with it the old workaround that kept a viewer
     * from reaching an admin-only form through {@code /databases/1/edit/}. Pin the outcome: the
     * path is not routed at all, so no variant of it can render the admin page.
     */
    @Test
    void aTrailingSlashDoesNotReachAnAdminOnlyPage() throws Exception {
        assertThat(statusOf(get("/databases/1/edit/").with(asViewer())))
                .isEqualTo(404);
        assertThat(statusOf(get("/projects/1/edit/").with(asViewer())))
                .isEqualTo(404);
    }

    /**
     * The one POST a viewer must be allowed, and the reason its rule has to sit above the blanket
     * {@code POST /** → ADMIN} rule: otherwise the change-password page would be shown to someone
     * forbidden to submit it.
     */
    @Test
    void aViewerMayChangeTheirOwnPassword() throws Exception {
        assertThat(statusOf(post("/account/password")
                .with(asViewer())
                .with(csrf())
                .param("currentPassword", "123456")
                .param("newPassword", "abc123")
                .param("confirmPassword", "abc123")))
                .isNotEqualTo(403);
    }

    @Test
    void aViewerCanOpenTheChangePasswordPage() throws Exception {
        assertThat(statusOf(get("/account/password").with(asViewer())))
                .isEqualTo(200);
    }

    // ── OPS ────────────────────────────────────────────────────────────────────

    /**
     * The system surface is the administrator's on both verbs. The webhook URL, the SSO
     * endpoints and shared secret, the audit trail and the update poll all answer an operator
     * exactly as they answer a viewer.
     */
    @Test
    void anOpsIsDeniedTheSystemSurface() throws Exception {
        for (String page : new String[] {"/system-config", "/external-auth", "/oa/settings",
                "/alert-settings", "/audits", "/ai/new", "/ai/1/edit"}) {
            assertThat(statusOf(get(page).with(asOps()))).as(page).isEqualTo(302);
        }
        assertThat(statusOf(get("/api/upgrade/status").with(asOps()))).isEqualTo(403);

        for (String path : new String[] {"/system-config/update-check", "/external-auth",
                "/alert-settings", "/ai/1/delete", "/change-logs/purge", "/audits/purge", "/system-logs/purge"}) {
            org.springframework.test.web.servlet.MvcResult result =
                    mvc.perform(post(path).with(asOps()).with(csrf())).andReturn();
            assertThat(result.getResponse().getRedirectedUrl()).as(path).isEqualTo("/?denied");
        }
    }

    /** The AI list stays readable so an operator can see which provider is enabled. */
    @Test
    void anOpsCanReadTheAiListButNotEditProviders() throws Exception {
        assertThat(statusOf(get("/ai").with(asOps()))).isEqualTo(200);
        assertThat(statusOf(get("/ai/new").with(asOps()))).isEqualTo(302);
    }

    @Test
    void anOpsReachesTheBusinessFormPages() throws Exception {
        for (String page : new String[] {"/databases/new", "/projects/new", "/projects/bulk",
                "/etl/new", "/etl/batches/new", "/migrations/connections", "/redis/targets",
                "/redis/targets/new"}) {
            assertThat(statusOf(get(page).with(asOps()))).as(page).isEqualTo(200);
        }
        // Driver discovery instantiates classes from the named jar inside the service
        // process, so it is an administrator action even though it merely lists class names.
        assertThat(statusOf(get("/api/databases/discover-drivers")
                .param("jarPath", "/nonexistent/driver.jar").with(asOps()))).isEqualTo(400);
        assertThat(statusOf(get("/api/databases/discover-drivers")
                .param("jarPath", "/nonexistent/driver.jar").with(asAdmin()))).isEqualTo(200);
    }

    /** CPU, heap and GC describe the JVM every task shares, so no role has a reason to hide them. */
    @Test
    void theProcessMetricsFeedIsOpenToEveryRole() throws Exception {
        assertThat(statusOf(get("/dashboard/process-metrics").with(asViewer()))).isEqualTo(200);
        assertThat(statusOf(get("/dashboard/process-metrics").with(asOps()))).isEqualTo(200);
        assertThat(statusOf(get("/dashboard/process-metrics").with(asAdmin()))).isEqualTo(200);
    }

    /**
     * The role split's other half: every POST either belongs to the system surface and stays
     * administrator-only, or belongs to the business surface and admits an operator past the
     * filter chain. Ownership (which row) is checked after that, in the handlers, and is not
     * visible from the rules alone.
     *
     * <p>Read out of the dispatcher for the same reason as the viewer sweep: a new endpoint is
     * a new case without anyone remembering to add it.
     */
    /**
     * Multipart endpoints reject a plain form post before the security outcome is decided, so
     * the authorization matrix has to speak multipart to them. Both request shapes return a
     * {@code MvcResult}; only the builder classes differ.
     */
    private org.springframework.test.web.servlet.MvcResult performWrite(String path)
            throws Exception {
        if (path.endsWith("/import")) {
            return mvc.perform(multipart(path).with(asOps()).with(csrf())).andReturn();
        }
        return mvc.perform(post(path).with(asOps()).with(csrf())).andReturn();
    }

    @Test
    void everyWriteEndpointIsEitherSystemOnlyOrWriterAllowed() throws Exception {
        org.springframework.util.AntPathMatcher matcher =
                new org.springframework.util.AntPathMatcher();
        Set<String> writes = mappedPaths(RequestMethod.POST);
        // The Open API is bearer-only by design (401 JSON without a token); its authorization
        // matrix lives in OpenApiSecurityTest, not in this session-oriented one.
        writes.removeIf(path -> path.startsWith("/open-api/"));
        assertThat(writes).as("POST endpoints discovered").hasSizeGreaterThan(15);

        Set<String> matchedSystemPatterns = new LinkedHashSet<>();
        for (String pattern : writes) {
            String path = concrete(pattern);
            String systemPattern = java.util.Arrays.stream(SecurityConfig.ADMIN_ONLY_POST)
                    .filter(p -> matcher.match(p, pattern))
                    .findFirst().orElse(null);
            if (systemPattern != null) {
                matchedSystemPatterns.add(systemPattern);
                org.springframework.test.web.servlet.MvcResult result = performWrite(path);
                int status = result.getResponse().getStatus();
                if (pattern.startsWith("/api/")) {
                    assertThat(status).as(pattern).isEqualTo(403);
                } else {
                    assertThat(result.getResponse().getRedirectedUrl())
                            .as(pattern).isEqualTo("/?denied");
                }
            } else {
                org.springframework.test.web.servlet.MvcResult result = performWrite(path);
                assertThat(result.getResponse().getRedirectedUrl())
                        .as(pattern).isNotEqualTo("/?denied");
                assertThat(result.getResponse().getStatus()).as(pattern).isNotEqualTo(403);
            }
        }

        assertThat(matchedSystemPatterns)
                .as("stale entries in ADMIN_ONLY_POST")
                .containsExactlyInAnyOrderElementsOf(
                        java.util.Arrays.asList(SecurityConfig.ADMIN_ONLY_POST));
    }

    // ── Default password must be changed before anything else ──────────────────

    /**
     * A name that does not exist in the database, so the password form can be exercised for
     * "was it allowed through" without actually changing a seeded account's password and
     * leaking that state into the next test.
     */
    private static RequestPostProcessor asDefaultPasswordUser() {
        return as("seeded-password-user", UserRole.ADMIN, true);
    }

    @Test
    void aDefaultPasswordUserIsSentHomeFromEveryOtherPage() throws Exception {
        mvc.perform(get("/projects").with(asDefaultPasswordUser()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/"));
    }

    /** The home page is the modal's host now; a gate that blocked it would loop. */
    @Test
    void aDefaultPasswordUserCanOpenTheHomePage() throws Exception {
        assertThat(statusOf(get("/").with(asDefaultPasswordUser()))).isEqualTo(200);
        assertThat(statusOf(get("/dashboard").with(asDefaultPasswordUser()))).isEqualTo(200);
    }

    /** The gate must not block its own form, or the account can never escape it. */
    @Test
    void aDefaultPasswordUserCanStillOpenAndSubmitThePasswordForm() throws Exception {
        assertThat(statusOf(get("/account/password").with(asDefaultPasswordUser())))
                .isEqualTo(200);
        assertThat(statusOf(post("/account/password")
                .with(asDefaultPasswordUser())
                .with(csrf())
                .param("currentPassword", "123456")
                .param("newPassword", "abc123")
                .param("confirmPassword", "abc123")))
                .isNotEqualTo(403);
    }

    @Test
    void aDefaultPasswordUsersApiCallIsRefusedInJson() throws Exception {
        mvc.perform(get("/api/projects/1/preview?table=T&side=source")
                        .with(asDefaultPasswordUser()))
                .andExpect(status().isForbidden())
                .andExpect(result -> assertThat(result.getResponse().getContentType())
                        .contains("application/json"));
    }

    /**
     * The seeded accounts are public knowledge, so the whole point of the gate is that the very
     * first sign-in with the shipped password lands where the change cannot be postponed: the
     * home page, whose layout opens the password modal and will not close until it is done.
     */
    @Test
    void signingInWithTheSeededPasswordGoesStraightHome() throws Exception {
        mvc.perform(post("/login").with(csrf())
                        .param("username", "admin")
                        .param("password", "123456"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/"));
    }

    @Autowired
    private com.qqmu.jync.repository.AppUserRepository userRepository;

    @Autowired
    private org.springframework.security.crypto.password.PasswordEncoder passwordEncoder;

    /**
     * A signed-out visit to {@code /?denied} (stale browser history, or the old CSRF redirect)
     * gets saved as the post-login destination. Replaying it drops the administrator on the home
     * page under a "no permission" banner that was never true. Sign-in must refuse such a target
     * and fall back to the default home redirect.
     *
     * <p>The probe account exists because the seeded administrator still carries the shipped
     * password, and that login short-circuits to the home page before the saved request is read.
     */
    @Test
    void aSavedDeniedUrlIsNotReplayedAfterSigningIn() throws Exception {
        userRepository.findByUsername("saved-request-probe").orElseGet(() -> {
            AppUser probe = new AppUser();
            probe.setUsername("saved-request-probe");
            probe.setPasswordHash(passwordEncoder.encode("Probe-pass-123"));
            probe.setRole(UserRole.ADMIN);
            return userRepository.save(probe);
        });

        MockHttpSession session = new MockHttpSession();
        // Signed out, the home page sits behind the entry point, which stores this URL.
        mvc.perform(get("/?denied").session(session))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/login"));

        mvc.perform(post("/login").session(session).with(csrf())
                        .param("username", "saved-request-probe")
                        .param("password", "Probe-pass-123"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/"));
    }

    // ── Admin audit trail ──────────────────────────────────────────────────────

    @Autowired
    private com.qqmu.jync.repository.AuditEventRepository auditRepository;

    /**
     * Account administration is the administrator's: renaming a login moves the ownership of
     * everything that account owns, so an operator must never reach the page or the write.
     */
    @Test
    void theUsersPageIsAdminOnly() throws Exception {
        assertThat(statusOf(get("/users").with(asViewer()))).isEqualTo(302);
        assertThat(statusOf(get("/users").with(asOps()))).isEqualTo(302);
        assertThat(statusOf(get("/users").with(asAdmin()))).isEqualTo(200);
    }

    /** The trail is about admins; a viewer is not even offered the page (see ADMIN_ONLY_GET). */
    @Test
    void theAuditPageIsAdminOnly() throws Exception {
        assertThat(statusOf(get("/audits").with(asViewer()))).isEqualTo(302);
        assertThat(statusOf(get("/audits").with(asAdmin()))).isEqualTo(200);
    }

    /**
     * The two pages sit on opposite sides of the role line for different reasons: the external
     * authentication settings hold the endpoints credentials are sent to, while the system log is
     * a diagnostic aid every signed-in user is meant to have.
     */
    @Test
    void externalAuthSettingsAreAdminOnlyButTheSystemLogIsNot() throws Exception {
        assertThat(statusOf(get("/external-auth").with(asViewer()))).isEqualTo(302);
        assertThat(statusOf(get("/external-auth").with(asAdmin()))).isEqualTo(200);
        assertThat(statusOf(get("/system-logs").with(asViewer()))).isEqualTo(200);
    }

    /**
     * The alerting page holds the webhook URL — a bearer credential for whatever endpoint it
     * points at — so it is the administrator's, like the external-authentication page.
     */
    @Test
    void alertSettingsAreAdminOnly() throws Exception {
        assertThat(statusOf(get("/alert-settings").with(asViewer()))).isEqualTo(302);
        assertThat(statusOf(get("/alert-settings").with(asAdmin()))).isEqualTo(200);
    }

    @Test
    void theLegacyOaSettingsPathRedirectsAdminsToTheNewPage() throws Exception {
        mvc.perform(get("/oa/settings").with(asAdmin()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/external-auth"));
    }

    @Test
    void theTicketEntryIsReachableWithoutASession() throws Exception {
        // The handler's own redirect proves the request got past the security rules.
        mvc.perform(get("/sso/entry"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/login"));
    }

    /**
     * The upgrade poller is the GET half of an admin-only flow (the POST half is covered by
     * the blanket verb rule below); a viewer never sees the button, so the status must not
     * leak upgrade progress to one either.
     */
    @Test
    void theUpgradeStatusPollIsAdminOnly() throws Exception {
        // API endpoints answer a denied viewer with 403, pages with a redirect (see above).
        assertThat(statusOf(get("/api/upgrade/status").with(asViewer()))).isEqualTo(403);
        assertThat(statusOf(get("/api/upgrade/status").with(asAdmin()))).isEqualTo(200);
    }

    /**
     * The health dots open one connection per listed database. Same rule as the other
     * endpoints that dial a configured database: the page's column is admin-only, so the
     * endpoint behind it must be too.
     */
    @Test
    void theDatabaseHealthEndpointIsAdminOnly() throws Exception {
        assertThat(statusOf(get("/api/databases/health?ids=1").with(asViewer())))
                .isEqualTo(403);
        assertThat(statusOf(get("/api/databases/health?ids=1").with(asAdmin())))
                .isEqualTo(200);
    }

    /**
     * The ETL form's target-table picker dials the chosen target connection to list its
     * tables. It backs an admin-only form, exactly like the health dots, so a viewer must not
     * be able to make the server open arbitrary production connections.
     */
    @Test
    void theTargetTableListingEndpointIsAdminOnly() throws Exception {
        assertThat(statusOf(get("/api/databases/1/tables").with(asViewer()))).isEqualTo(403);
        assertThat(statusOf(get("/api/databases/1/tables").with(asAdmin()))).isEqualTo(200);
    }

    /**
     * Table preview returns row data straight out of the configured databases, and the two
     * lookup endpoints expose an arbitrary table's schema. They exist to support the
     * admin-only detail-page controls, so a viewer must not be able to call them directly.
     */
    @Test
    void theProjectDataAndSchemaEndpointsAreAdminOnly() throws Exception {
        for (String path : new String[] {
                "/api/projects/1/preview?table=T&side=source",
                "/api/projects/1/columns?table=T",
                "/api/projects/1/cursor-candidates?table=T",
                // The CDC probe is read-only in the HTTP sense, but it opens a connection to
                // the configured source and runs capability queries there.
                "/api/projects/1/cdc-probe",
                // Counting rows also opens both configured connections and scans whole tables.
                "/api/projects/1/row-count?table=T",
                // The precheck dials both sides and reads their metadata, without writing.
                "/api/projects/1/precheck"}) {
            assertThat(statusOf(get(path).with(asViewer()))).as(path).isEqualTo(403);
            assertThat(statusOf(get(path).with(asAdmin()))).as(path).isNotEqualTo(403);
        }
    }

    private com.qqmu.jync.model.AuditEvent latestAudit() {
        return auditRepository.findAll(org.springframework.data.domain.PageRequest.of(
                        0, 1, org.springframework.data.domain.Sort.by(
                                org.springframework.data.domain.Sort.Direction.DESC, "id")))
                .getContent().get(0);
    }

    /**
     * A rejected sign-in must leave a row even though the session never existed: the failed
     * username is attacker-controlled, so the audit service is the thing that sanitizes it.
     */
    @Test
    void aFailedLoginIsRecordedInTheAuditTrail() throws Exception {
        long before = auditRepository.count();

        mvc.perform(post("/login").with(csrf())
                        .param("username", "admin")
                        .param("password", "definitely-wrong"))
                .andExpect(status().is3xxRedirection());

        assertThat(auditRepository.count()).isGreaterThan(before);
        com.qqmu.jync.model.AuditEvent event = latestAudit();
        assertThat(event.getAction()).isEqualTo(com.qqmu.jync.model.AuditAction.LOGIN_FAILED);
        assertThat(event.getActor()).isEqualTo("admin");
    }

    @Test
    void aSuccessfulLoginIsRecordedInTheAuditTrail() throws Exception {
        long before = auditRepository.count();

        mvc.perform(post("/login").with(csrf())
                        .param("username", "admin")
                        .param("password", "123456"))
                .andExpect(status().is3xxRedirection());

        assertThat(auditRepository.count()).isGreaterThan(before);
        com.qqmu.jync.model.AuditEvent event = latestAudit();
        assertThat(event.getAction()).isEqualTo(com.qqmu.jync.model.AuditAction.LOGIN);
        assertThat(event.getActor()).isEqualTo("admin");
    }

    // ── 前提本身 ───────────────────────────────────────────────────────────────

    /**
     * Every write in the application, not a representative one.
     *
     * <p>{@link #aViewerCannotWrite()} above proves the rule fires; this proves it covers the
     * whole surface. The endpoint list is read out of the dispatcher rather than typed here, so
     * adding a controller method adds a case automatically — the failure mode being guarded
     * against is a new write endpoint that nobody remembers to authorize.
     *
     * <p>The assertion is on the redirect <em>target</em>, not merely on 302. A write that slipped
     * through would also answer 302 — its handler's own redirect — so a status-only check would
     * pass in exactly the situation this test exists to catch.
     */
    @Test
    void everyWriteEndpointInTheAppRefusesAViewer() throws Exception {
        Set<String> writes = mappedPaths(RequestMethod.POST);
        // Bearer-only surface: viewers (and everyone without a token) get a JSON 401 here;
        // OpenApiSecurityTest owns that matrix.
        writes.removeIf(path -> path.startsWith("/open-api/"));
        // Machine callbacks: authenticated by the platform signature/verification token, not by
        // a Jync role (the platform holds no session). The bridge tests own their verify matrix.
        writes.removeIf(path -> path.startsWith("/api/integrations/"));

        // Guards the enumeration itself: a getHandlerMethods() that came back empty would make
        // every assertion below vacuous and the test green for the wrong reason.
        assertThat(writes).as("POST endpoints discovered").hasSizeGreaterThan(15);

        for (String pattern : writes) {
            if (VIEWER_MAY_POST.contains(pattern)) {
                continue;
            }
            String path = concrete(pattern);
            if (pattern.startsWith("/api/")) {
                assertThat(statusOf(post(path).with(asViewer()).with(csrf())))
                        .as(pattern).isEqualTo(403);
            } else {
                mvc.perform(post(path).with(asViewer()).with(csrf()))
                        .andExpect(status().is3xxRedirection())
                        .andExpect(redirectedUrl("/?denied"));
            }
        }
    }

    /**
     * The single-rule design has one load-bearing assumption: a write is a POST.
     *
     * <p>{@code POST /**} authorizes by verb, so a handler mapped to PUT, PATCH or DELETE — or to
     * no verb at all, which accepts every verb — is not covered by it and falls through to
     * {@code anyRequest().authenticated()}, where a viewer is a perfectly acceptable caller. That
     * is a silent hole: it needs no mistake in this config file, only a new annotation elsewhere.
     *
     * <p>Restricted to this application's own handlers; Spring's error controller is mapped
     * without a verb by design.
     */
    @Test
    void noHandlerUsesAVerbTheRulesDoNotCover() {
        List<String> offenders = new ArrayList<>();

        handlerMapping.getHandlerMethods().forEach((info, handler) -> {
            if (!handler.getBeanType().getName().startsWith("com.qqmu.jync")) {
                return;
            }
            Set<RequestMethod> verbs = info.getMethodsCondition().getMethods();
            String where = handler.getBeanType().getSimpleName() + "#"
                    + handler.getMethod().getName() + " " + patternsOf(info);
            if (verbs.isEmpty()) {
                offenders.add(where + " accepts every verb (no method on its mapping)");
                return;
            }
            verbs.stream()
                    .filter(verb -> verb != RequestMethod.GET && verb != RequestMethod.POST)
                    .forEach(verb -> offenders.add(where + " is mapped to " + verb));
        });

        assertThat(offenders)
                .as("handlers outside the GET/POST rules in SecurityConfig")
                .isEmpty();
    }

    /** Every path pattern mapped to {@code verb}, as the dispatcher itself sees them. */
    private Set<String> mappedPaths(RequestMethod verb) {
        Set<String> paths = new LinkedHashSet<>();
        handlerMapping.getHandlerMethods().forEach((info, handler) -> {
            if (handler.getBeanType().getName().startsWith("com.qqmu.jync")
                    && info.getMethodsCondition().getMethods().contains(verb)) {
                paths.addAll(patternsOf(info));
            }
        });
        return paths;
    }

    /** Path patterns. Spring MVC's handler mappings use the path-pattern condition. */
    private static Set<String> patternsOf(RequestMappingInfo info) {
        return info.getPathPatternsCondition() == null
                ? Set.of() : info.getPathPatternsCondition().getPatternValues();
    }

    /**
     * Turns {@code /projects/{id}/cursor} into a requestable path.
     *
     * <p>The substituted values need not be valid: authorization is decided before the handler
     * runs, so a denied request never looks at them — and a request that is *not* denied fails
     * this test regardless of what the handler then makes of "1".
     */
    private static String concrete(String pattern) {
        return pattern.replaceAll("\\{[^{}]*\\}", "1");
    }

    // ── ADMIN ──────────────────────────────────────────────────────────────────

    @Test
    void anAdminReachesTheFormPages() throws Exception {
        for (String page : new String[] {"/databases/new", "/projects/new", "/projects/bulk",
                "/etl/new", "/etl/batches/new", "/ai/new",
                "/migrations/es-to-easysearch/new",
                "/migrations/mongodb-to-mongodb/new",
                "/migrations/mongodb-to-kingbase/new", "/migrations/connections/new",
                "/redis/targets", "/redis/targets/new"}) {
            assertThat(statusOf(get(page).with(asAdmin()))).as(page).isEqualTo(200);
        }
    }

    @Test
    void anAdminsWriteIsNotBlocked() throws Exception {
        assertThat(statusOf(post(A_WRITE).with(asAdmin()).with(csrf())))
                .isNotEqualTo(403);
    }

    // ── CSRF ───────────────────────────────────────────────────────────────────

    /**
     * The reason the Spring Security starter was worth taking on rather than a hand-written
     * filter. With no login there was nothing to forge; once an ADMIN session exists, a
     * third-party page can make that browser POST here.
     *
     * <p>A missing token on an already-authenticated session is a stale page/token, not a
     * read-only account: HTML gets a reload home, API gets 401 {@code error.sessionExpired} so
     * the frontend reloads and obtains a fresh token instead of showing "read-only".
     */
    @Test
    void aWriteWithoutTheTokenIsRefusedEvenForAnAdmin() throws Exception {
        mvc.perform(post(A_WRITE).with(asAdmin()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/"));
        mvc.perform(post(AN_API_WRITE).with(asAdmin()))
                .andExpect(status().isUnauthorized())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("error.sessionExpired"));
        // fetch() JSON callers outside /api must receive JSON too, not a login/HTML redirect.
        mvc.perform(post(A_WRITE).with(asAdmin())
                        .header("Accept", "application/json"))
                .andExpect(status().isUnauthorized())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("error.sessionExpired"));
        mvc.perform(post(A_WRITE).with(asViewer()).with(csrf())
                        .header("Accept", "application/json"))
                .andExpect(status().isForbidden())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("error.forbidden"));
        // An anonymous API POST is an expired session, never "read-only".
        mvc.perform(post(AN_API_WRITE).header("Accept", "application/json"))
                .andExpect(status().isUnauthorized())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("error.sessionExpired"));
        // The project AJAX save endpoint identifies itself by X-Jync-Ajax instead of /api.
        mvc.perform(post("/projects/1/config").with(asAdmin()).header("X-Jync-Ajax", "1"))
                .andExpect(status().isUnauthorized())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("error.sessionExpired"));
    }

    // ── 集群页与健康检查 ────────────────────────────────────────────────

    /** The cluster page shows host names and lease owners, so an operator never sees it. */
    @Test
    void theClusterPageIsAdministratorOnly() throws Exception {
        mvc.perform(get("/system/cluster").with(asOps()))
                .andExpect(redirectedUrl("/?denied"));
        assertThat(statusOf(get("/system/cluster").with(asAdmin()))).isEqualTo(200);
    }

    /**
     * A load balancer cannot hold a session, and a draining node must still answer — the probe
     * is public on purpose. Its body carries no host name (see ClusterHealthController).
     */
    @Test
    void theClusterHealthProbeNeedsNoSession() throws Exception {
        assertThat(statusOf(get("/api/health/cluster"))).isEqualTo(200);
    }

    /**
     * The drain endpoint exists for a pod hook, which has neither a session nor a CSRF token:
     * the filter chain must let the POST through, and the controller's own secret check is
     * what protects it (404 here because no secret is configured in the test).
     */
    @Test
    void theLoopbackDrainEndpointIsReachableWithoutAFormToken() throws Exception {
        assertThat(statusOf(post("/api/cluster/drain"))).isEqualTo(404);
    }

    // ── 登录保存请求：不保存轮询片段 ──────────────────────────────────

    /**
     * A card poll must never become the post-login landing page. The detail page refreshes
     * /projects/{id}/cdc-card every five seconds with fetch(); when the session expires, the
     * saved request used to send the operator back to a bare fragment (no layout, no CSS) at
     * ".../cdc-card?continue".
     */
    @Test
    void aFragmentPollIsNotSavedAsThePostLoginDestination() {
        MockHttpServletRequest poll = new MockHttpServletRequest("GET", "/projects/3/cdc-card");
        poll.addHeader("Accept", "*/*");
        poll.addHeader("Sec-Fetch-Mode", "cors");
        assertThat(SecurityConfig.isResumableNavigation(poll)).isFalse();

        MockHttpServletRequest page = new MockHttpServletRequest("GET", "/projects/3");
        page.addHeader("Accept", "text/html");
        page.addHeader("Sec-Fetch-Mode", "navigate");
        assertThat(SecurityConfig.isResumableNavigation(page)).isTrue();

        assertThat(SecurityConfig.isFragmentUrl(
                "http://localhost:8081/projects/3/cdc-card?continue")).isTrue();
        assertThat(SecurityConfig.isFragmentUrl(
                "https://host/jync/dashboard/live-stats?range=24h")).isTrue();
        assertThat(SecurityConfig.isFragmentUrl(
                "https://host/jync/etl/workflows/runs/9/card")).isTrue();
        // Query-parameter fragments (the auto-refresh pollers append these to a page URL).
        assertThat(SecurityConfig.isFragmentUrl(
                "https://[::1]:8443/change-logs?fragment=log-card&continue")).isTrue();
        assertThat(SecurityConfig.isFragmentUrl(
                "https://host/jync/etl?fragment=etl-live&view=TASKS")).isTrue();
        assertThat(SecurityConfig.isFragmentUrl("https://host/jync/projects/3")).isFalse();
    }
}
