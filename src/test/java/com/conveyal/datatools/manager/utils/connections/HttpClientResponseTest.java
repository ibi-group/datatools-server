package com.conveyal.datatools.manager.utils.connections;

import com.conveyal.datatools.UnitTest;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.time.Duration;
import java.time.Instant;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

class HttpClientResponseTest extends UnitTest {
    private final WireMockServer server = new WireMockServer(options().dynamicPort());

    @BeforeEach
    void startServer() {
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop();
    }

    private URL url(String path) throws MalformedURLException {
        return new URL("http", "127.0.0.1", server.port(), path);
    }

    @Test
    @Timeout(10)
    void timesOutWaitingForHeaders() throws Exception {
        server.stubFor(get("/feed").willReturn(ok().withFixedDelay(6_000)));
        assertTimeout(Duration.ofSeconds(4), () -> assertThrows(SocketTimeoutException.class, () ->
            HttpClientResponse.get(url("/feed"), null, Duration.ofSeconds(1), ConnectionResponse::getResponseCode)
        ));
    }

    @Test
    @Timeout(10)
    void timesOutEvenWhenBodyKeepsArriving() throws Exception {
        byte[] body = new byte[2_000];
        server.stubFor(get("/feed").willReturn(ok().withBody(body).withChunkedDribbleDelay(40, 4_000)));
        assertThrows(SocketTimeoutException.class, () -> HttpClientResponse.get(
            url("/feed"), null, Duration.ofSeconds(2), response -> {
                assertEquals(200, response.getResponseCode());
                try (InputStream stream = response.getInputStream()) {
                    return stream.readAllBytes();
                }
            }
        ));
    }

    @Test
    @Timeout(10)
    void redirectsShareTheDeadline() throws Exception {
        server.stubFor(get("/redirect").willReturn(
            aResponse().withStatus(302).withHeader("Location", "/feed").withFixedDelay(800)
        ));
        server.stubFor(get("/feed").willReturn(ok().withFixedDelay(800)));
        assertThrows(SocketTimeoutException.class, () -> HttpClientResponse.get(
            url("/redirect"), null, Duration.ofMillis(1_200), ConnectionResponse::getResponseCode
        ));
    }

    @Test
    void downloadsFeedAndRetainsLastModified() throws Exception {
        byte[] body = {1, 2, 3};
        String header = "Mon, 01 Jan 2024 00:00:00 GMT";
        long timestamp = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();
        server.stubFor(get("/redirect").willReturn(aResponse().withStatus(302).withHeader("Location", "/feed")));
        server.stubFor(get("/feed").willReturn(ok().withHeader("Last-Modified", header).withBody(body)));
        byte[] downloaded = HttpClientResponse.get(
            url("/redirect"), null, Duration.ofSeconds(5), response -> {
                assertEquals(200, response.getResponseCode());
                assertEquals(timestamp, response.getLastModified().longValue());
                try (InputStream stream = response.getInputStream()) {
                    return stream.readAllBytes();
                }
            }
        );
        assertArrayEquals(body, downloaded);

        server.stubFor(get("/feed").withHeader("If-Modified-Since", equalTo(header)).willReturn(aResponse().withStatus(304)));
        int status = HttpClientResponse.get(
            url("/feed"), timestamp, Duration.ofSeconds(5), ConnectionResponse::getResponseCode
        );
        assertEquals(304, status);
    }
}
