package com.qqmu.jync.service.version;

import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Release source backed by the official site's {@code release-artifact.json}. It carries the
 * version, SHA-256 and byte size of {@code jync.jar} and is served by our own domain with no
 * third-party API rate limit, so it is the recommended in-app upgrade source for China hosts.
 */
@Component
public class OfficialSiteReleaseFeed implements ReleaseFeed, SourceAwareFeed {

    static final String DOWNLOAD_URL = "https://jync.qqmu.com/files/jync.jar";
    static final String RELEASE_URL = "https://jync.qqmu.com/changelog.html";

    private final OfficialArtifactManifest manifest;

    @Autowired
    public OfficialSiteReleaseFeed(OfficialArtifactManifest manifest) {
        this.manifest = manifest;
    }

    @Override
    public Release latest() throws Exception {
        return release(requireManifest());
    }

    @Override
    public Release byTag(String tag) throws Exception {
        OfficialArtifactManifest.Manifest manifest = requireManifest();
        String wanted = OfficialArtifactManifest.normalizeVersion(tag);
        if (wanted == null || !wanted.equals(manifest.version())) {
            throw new IllegalStateException(
                    "Official site manifest is for v" + manifest.version()
                            + ", not " + tag);
        }
        return release(manifest);
    }

    @Override
    public Release latestFrom(Source source) throws Exception {
        requireSource(source);
        return latest();
    }

    @Override
    public Release byTagFrom(Source source, String tag) throws Exception {
        requireSource(source);
        return byTag(tag);
    }

    private OfficialArtifactManifest.Manifest requireManifest() {
        OfficialArtifactManifest.Manifest current = manifest.current();
        if (current == null) {
            throw new IllegalStateException(
                    "Official site release-artifact.json is unavailable");
        }
        return current;
    }

    private static void requireSource(Source source) {
        if (source != Source.SITE) {
            throw new IllegalArgumentException(
                    "OfficialSiteReleaseFeed only serves SITE, not " + source);
        }
    }

    private static Release release(OfficialArtifactManifest.Manifest manifest) {
        Asset asset = new Asset(JAR_ASSET_NAME, DOWNLOAD_URL, manifest.sizeBytes(),
                manifest.sha256(), manifest.updatedAt());
        return new Release(manifest.tag(), RELEASE_URL, manifest.updatedAt(), "",
                List.of(asset), Source.SITE);
    }
}
