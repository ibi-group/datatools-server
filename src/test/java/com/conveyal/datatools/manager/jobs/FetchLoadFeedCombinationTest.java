package com.conveyal.datatools.manager.jobs;

import com.conveyal.datatools.DatatoolsTest;
import com.conveyal.datatools.UnitTest;
import com.conveyal.datatools.manager.auth.Auth0Connection;
import com.conveyal.datatools.manager.auth.Auth0UserProfile;
import com.conveyal.datatools.manager.models.FeedSource;
import com.conveyal.datatools.manager.models.FeedVersion;
import com.conveyal.datatools.manager.models.Project;
import com.conveyal.datatools.manager.persistence.Persistence;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.time.Duration;
import java.util.Date;
import java.util.List;

import static com.conveyal.datatools.TestUtils.createFeedVersionFromGtfsZip;
import static com.conveyal.datatools.manager.models.FeedRetrievalMethod.MANUALLY_UPLOADED;
import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static com.mongodb.client.model.Filters.eq;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the various combinations of {@link FetchSingleFeedJob} and {@link LoadFeedJob} cases.
 */
public class FetchLoadFeedCombinationTest extends UnitTest {
    private static final Auth0UserProfile user = Auth0UserProfile.createTestAdminUser();
    private static Project project;
    private static final String FETCH_PATH = "/dev/schedules/google_transit.zip";

    private static WireMockServer wireMockServer;
    private FeedSource feedSource;

    /**
     * Prepare and start a testing-specific web server
     */
    @BeforeAll
    public static void setUp() throws IOException {
        // start server if it isn't already running
        DatatoolsTest.setUp();
        Auth0Connection.setAuthDisabled(true);

        // Create a project and feed sources.
        project = new Project();
        project.name = String.format("Test %s", new Date());
        Persistence.projects.create(project);

        // This sets up a mock server that accepts requests and sends predefined responses to mock a GTFS file download.
        wireMockServer = new WireMockServer(
            options()
                .dynamicPort()
                .usingFilesUnderDirectory("src/test/resources/com/conveyal/datatools/gtfs/")
        );
        wireMockServer.start();
    }

    @AfterAll
    public static void tearDown() {
        Auth0Connection.setAuthDisabled(Auth0Connection.getDefaultAuthDisabled());
        wireMockServer.stop();
        if (project != null) {
            project.delete();
        }
    }

    @BeforeEach
    public void setUpEach() throws IOException {
        wireMockServer.resetAll();
        feedSource = new FeedSource("Feed source", project.id, MANUALLY_UPLOADED);
        feedSource.url = new URL("http", "127.0.0.1", wireMockServer.port(), FETCH_PATH);
        Persistence.feedSources.create(feedSource);

        // Create wiremock stub for gtfs download.
        wireMockServer.stubFor(
            get(urlPathEqualTo(FETCH_PATH))
                .willReturn(
                    aResponse()
                        .withBodyFile("bart_new_lite.zip")
                )
        );
    }

    /**
     * Refetching should be allowed in the following scenario:
     * 1. Feed is fetched as Version 1.
     * 2. Another feed version is uploaded as Version 2.
     * 3. Feed is refetched as Version 3.
     */
    @Test
    void shouldRefetchAfterFetchAndManualUpload() {
        // Simulate the first job for the initial fetch.
        fetch();

        // Assert Version 1 is created.
        assertVersionCount(1);

        // Create the second job for manual upload.
        FeedVersion uploadedFeedVersion = createFeedVersionFromGtfsZip(feedSource, "bart_old_lite.zip");
        new LoadFeedJob(uploadedFeedVersion, user, true).run();

        // Assert Version 2 is created.
        assertVersionCount(2);

        // Simulate the third job for the refetch.
        fetch();

        // Assert Version 3 is created.
        assertVersionCount(3);
    }

    /**
     * Refetching should not happen when doing two successive fetches (existing functionality).
     * 1. Feed is fetched as Version 1.
     * 2. Feed is refetched but no version is created, because either
     *    304 NOT MODIFIED was returned, or the exact same file was downloaded again.
     */
    @Test
    void shouldNotLoadVersionIdenticalToPrevious() {
        // Simulate the first fetch.
        fetch();

        // Assert Version 1 is created.
        assertVersionCount(1);

        // Simulate the second fetch with the response as "unchanged".
        fetch();

        // Assert no version 2 is created.
        assertVersionCount(1);

        // Some servers support a 304 (not modified) response,
        // and that should also result in no new version created.
        wireMockServer.stubFor(
            get(urlPathEqualTo(FETCH_PATH))
                .willReturn(
                    aResponse()
                        .withStatus(HttpURLConnection.HTTP_NOT_MODIFIED)
                )
        );

        // Simulate the re-fetch with the response as "unchanged".
        fetch();

        // Assert no version 2 is created.
        assertVersionCount(1);
    }

    @Test
    void timedOutFetchDiscardsPartialDownloadWithoutProcessing() {
        wireMockServer.stubFor(
            get(urlPathEqualTo(FETCH_PATH))
                .willReturn(aResponse()
                .withBodyFile("bart_new_lite.zip")
                .withChunkedDribbleDelay(40, 4_000))
        );

        FetchSingleFeedJob job = new FetchSingleFeedJob(feedSource, user, true, Duration.ofSeconds(2));
        job.run();

        assertTrue(job.status.completed);
        assertTrue(job.status.error);
        assertTrue(job.status.message.contains("Download timed out for feed " + feedSource.name));
        assertNull(job.getFeedVersionId());
        assertTrue(job.getSubJobs().isEmpty());
        assertVersionCount(0);
        assertNull(Persistence.feedSources.getById(feedSource.id).lastFetched);
        File[] remainingFiles = FeedVersion.feedStore.getFeedFile(feedSource.id).getParentFile()
            .listFiles((directory, filename) -> filename.contains(feedSource.id));
        assertNotNull(remainingFiles);
        assertEquals(0, remainingFiles.length);
    }

    private void fetch() {
        FetchSingleFeedJob job = new FetchSingleFeedJob(feedSource, user, true);
        job.run();
        assertFalse(job.status.error, job.status.message);
    }

    /**
     * Assert feed version count.
     */
    private void assertVersionCount(int size) {
        // Fetch versions.
        List<FeedVersion> versions = Persistence.feedVersions.getFiltered(
            eq("feedSourceId", feedSource.id)
        );
        assertEquals(size, versions.size());
    }

}
