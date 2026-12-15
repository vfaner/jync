package com.qqmu.jync.service.version;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * GitHub-first release feed with Gitee and then the official-site manifest as fallbacks.
 *
 * <p>{@link #latest()} and {@link #byTag(String)} query GitHub first; ANY failure (timeout,
 * connection refused, non-200, malformed body) flips to the Gitee mirror and finally the
 * official site manifest instead of painting the failure badge — for a China-hosted
 * deployment GitHub being unreachable, or Gitee's anonymous API rate-limiting, is common.
 * Only when all feeds fail does the caller learn it.
 *
 * <p>{@link #latestFrom(Source)} queries exactly one feed: the in-app upgrade dialog lets the
 * user choose a download mirror, and silently switching that choice would be dishonest about
 * where a 79MB jar came from.
 */
@Component
@Primary
@Slf4j
public class ChainedReleaseFeed implements ReleaseFeed, SourceAwareFeed {

    private final ReleaseFeed github;
    private final ReleaseFeed gitee;
    private final ReleaseFeed official;

    @Autowired
    public ChainedReleaseFeed(GithubReleaseFeed github, GiteeReleaseFeed gitee,
                              OfficialSiteReleaseFeed official) {
        this((ReleaseFeed) github, (ReleaseFeed) gitee, official);
    }

    /** Test seam: stubs implement {@link ReleaseFeed} without sockets. */
    ChainedReleaseFeed(ReleaseFeed github, ReleaseFeed gitee) {
        this(github, gitee, null);
    }

    ChainedReleaseFeed(ReleaseFeed github, ReleaseFeed gitee, ReleaseFeed official) {
        this.github = github;
        this.gitee = gitee;
        this.official = official;
    }

    @Override
    public Release latest() throws Exception {
        try {
            return github.latest();
        } catch (Exception githubFailure) {
            log.debug("GitHub update check failed ({}), trying Gitee",
                    githubFailure.toString());
            try {
                return gitee.latest();
            } catch (Exception giteeFailure) {
                if (official == null) {
                    IllegalStateException both = new IllegalStateException(
                            "Update check failed on both feeds: GitHub=" + githubFailure
                                    + ", GITEE=" + giteeFailure, giteeFailure);
                    both.addSuppressed(githubFailure);
                    throw both;
                }
                log.debug("Gitee update check failed ({}), trying official site",
                        giteeFailure.toString());
                try {
                    return official.latest();
                } catch (Exception officialFailure) {
                    IllegalStateException all = new IllegalStateException(
                            "Update check failed on all feeds: GitHub=" + githubFailure
                                    + ", GITEE=" + giteeFailure
                                    + ", SITE=" + officialFailure, officialFailure);
                    all.addSuppressed(githubFailure);
                    all.addSuppressed(giteeFailure);
                    throw all;
                }
            }
        }
    }

    @Override
    public Release byTag(String tag) throws Exception {
        try {
            return github.byTag(tag);
        } catch (Exception githubFailure) {
            log.debug("GitHub tagged-release fetch failed ({}), trying Gitee",
                    githubFailure.toString());
            try {
                return gitee.byTag(tag);
            } catch (Exception giteeFailure) {
                if (official == null) {
                    throw giteeFailure;
                }
                log.debug("Gitee tagged-release fetch failed ({}), trying official site",
                        giteeFailure.toString());
                return official.byTag(tag);
            }
        }
    }

    /**
     * Queries exactly one platform. Used by the one-click upgrade when the user has chosen
     * which mirror downloads the jar; a failure here is reported rather than rerouted.
     */
    @Override
    public Release latestFrom(Source source) throws Exception {
        return switch (source) {
            case GITHUB -> github.latest();
            case GITEE -> gitee.latest();
            case SITE -> {
                if (official == null) {
                    throw new UnsupportedOperationException("Official site feed is unavailable");
                }
                yield official.latest();
            }
        };
    }

    /** Same one-platform-only rule as {@link #latestFrom(Source)}, for a specific tag. */
    @Override
    public Release byTagFrom(Source source, String tag) throws Exception {
        return switch (source) {
            case GITHUB -> github.byTag(tag);
            case GITEE -> gitee.byTag(tag);
            case SITE -> {
                if (official == null) {
                    throw new UnsupportedOperationException("Official site feed is unavailable");
                }
                yield official.byTag(tag);
            }
        };
    }
}
