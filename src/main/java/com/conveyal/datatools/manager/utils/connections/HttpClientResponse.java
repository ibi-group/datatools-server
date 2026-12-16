package com.conveyal.datatools.manager.utils.connections;

import org.apache.http.Header;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.utils.DateUtils;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.time.Duration;
import java.util.Date;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * A wrapper around an Apache HttpClient response that implements the ConnectionResponse interface.
 */
public final class HttpClientResponse implements ConnectionResponse {
    private static final ScheduledThreadPoolExecutor TIMEOUTS = new ScheduledThreadPoolExecutor(1, runnable -> {
        Thread thread = new Thread(runnable, "feed-download-timeouts");
        thread.setDaemon(true);
        return thread;
    });

    // Ensure canceled tasks are removed from the executor's queue to prevent memory leaks.
    static {
        TIMEOUTS.setRemoveOnCancelPolicy(true);
    }

    private final CloseableHttpResponse response;
    private final long deadline;

    private HttpClientResponse(CloseableHttpResponse response, long deadline) {
        this.response = response;
        this.deadline = deadline;
    }

    @FunctionalInterface
    public interface ResponseHandler<T> {
        T handle(ConnectionResponse response) throws IOException;
    }

    /**
     * Perform an HTTP GET request to the specified URL with an optional If-Modified-Since header and a timeout.
     * The response is handled by the provided ResponseHandler. Apache HttpClient follows 302, 301 and 303 redirects
     * automatically, but is limited to a single redirect to avoid infinite loops.
     */
    public static <T> T get(URL url, Long modifiedSince, Duration timeout, ResponseHandler<T> handler) throws IOException {
        HttpGet request = new HttpGet(url.toString());
        // Some feed servers reject requests without a browser user agent.
        request.setHeader("User-Agent",
            "Mozilla/5.0 (Windows NT 6.1; WOW64) AppleWebKit/537.11 (KHTML, like Gecko) Chrome/23.0.1271.95 Safari/537.11");
        if (modifiedSince != null) {
            request.setHeader("If-Modified-Since", DateUtils.formatDate(new Date(modifiedSince)));
        }

        try (CloseableHttpClient client = HttpClients
            .custom()
            .useSystemProperties()
            // Follow at most one redirect.
            .setDefaultRequestConfig(RequestConfig.custom().setMaxRedirects(1).build())
            .disableAutomaticRetries()
            .disableContentCompression()
            .build()
        ) {
            long deadline = System.nanoTime() + timeout.toNanos();
            // Abort the request itself so the deadline covers redirects and the whole response body, not just idle reads.
            ScheduledFuture<?> abort = TIMEOUTS.schedule(request::abort, deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            try (CloseableHttpResponse response = client.execute(request)) {
                checkDeadline(deadline);
                return handler.handle(new HttpClientResponse(response, deadline));
            } catch (IOException e) {
                if (System.nanoTime() - deadline >= 0 && !(e instanceof SocketTimeoutException)) {
                    SocketTimeoutException timeoutException = downloadTimedOut();
                    timeoutException.initCause(e);
                    throw timeoutException;
                }
                throw e;
            } finally {
                abort.cancel(false);
            }
        }
    }

    /**
     * Check if the current time has exceeded the specified deadline.
     * If the deadline has been exceeded, a SocketTimeoutException is thrown.
     */
    private static void checkDeadline(long deadline) throws SocketTimeoutException {
        if (System.nanoTime() - deadline >= 0) {
            throw downloadTimedOut();
        }
    }

    /**
     * Create a SocketTimeoutException indicating that the download deadline has been exceeded.
     */
    private static SocketTimeoutException downloadTimedOut() {
        return new SocketTimeoutException("Feed download deadline exceeded");
    }

    @Override
    public int getResponseCode() {
        return response.getStatusLine().getStatusCode();
    }

    @Override
    public InputStream getInputStream() throws IOException {
        InputStream body = response.getEntity() == null ? InputStream.nullInputStream() : response.getEntity().getContent();
        return new FilterInputStream(body) {
            @Override
            public int read() throws IOException {
                checkDeadline(deadline);
                int value = super.read();
                checkDeadline(deadline);
                return value;
            }

            @Override
            public int read(byte[] bytes, int offset, int length) throws IOException {
                checkDeadline(deadline);
                int count = super.read(bytes, offset, length);
                checkDeadline(deadline);
                return count;
            }
        };
    }

    @Override
    public String getResponseMessage() {
        return response.getStatusLine().getReasonPhrase();
    }

    @Override
    public Long getLastModified() {
        Header header = response.getFirstHeader("Last-Modified");
        Date value = header == null ? null : DateUtils.parseDate(header.getValue());
        return value == null ? 0L : value.getTime();
    }
}
