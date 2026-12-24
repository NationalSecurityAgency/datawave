package datawave.core.common.zookeeper;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.apache.commons.io.IOUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the contents of a file from a URL, HDFS, or the local filesystem, based on the scheme of the file's path.
 */
class FileContentReader {

    private static final Logger log = LoggerFactory.getLogger(FileContentReader.class);

    /**
     * The hadoop configuration for reading files from HDFS. Null if no hadoop configuration URLs were given.
     */
    private final Configuration hadoopConfig;

    /**
     * The thread-safe http client for downloading files from URLs.
     */
    private final HttpClient httpClient;

    /**
     * The timeout for download files.
     */
    private final Duration httpRequestTimeout;

    /**
     * Create a new reader.
     *
     * @param hdfsConfigUrls
     *            a comma-delimited list of URLs for hadoop configuration files, required to read files from HDFS. May be null or blank.
     * @param httpConnectionTimeout
     *            the timeout for
     * @throws MalformedURLException
     *             if any of the URLs are invalid
     */
    FileContentReader(String hdfsConfigUrls, long httpConnectionTimeout, TimeUnit httpConnectionTimeoutUnit, long httpRequestTimeout,
                    TimeUnit httpRequestTimeoutUnit) throws MalformedURLException {
        checkArgument(httpConnectionTimeout > 0, "http connection timeout must be greater than 0");
        checkNotNull(httpConnectionTimeoutUnit, "http connection timeout unit cannot be null");
        checkArgument(httpRequestTimeout > 0, "http request timeout must be greater than 0");
        checkNotNull(httpRequestTimeoutUnit, "http request timeout unit cannot be null");

        if (hdfsConfigUrls != null && !hdfsConfigUrls.isBlank()) {
            log.debug("Loading hadoop configurations from URLs '{}'", hdfsConfigUrls);
            this.hadoopConfig = new Configuration();
            for (String url : datawave.util.StringUtils.split(hdfsConfigUrls, ",")) {
                hadoopConfig.addResource(new URL(url));
            }
        } else {
            log.debug("No hadoop configuration URLs provided, HDFS files will not be readable");
            this.hadoopConfig = null;
        }

        this.httpRequestTimeout = Duration.of(httpRequestTimeout, httpRequestTimeoutUnit.toChronoUnit());

        // @formatter:off
        this.httpClient = HttpClient.newBuilder()
                        .connectTimeout(Duration.of(httpConnectionTimeout, httpConnectionTimeoutUnit.toChronoUnit()))
                        .followRedirects(HttpClient.Redirect.NORMAL)
                        .build();
        // @formatter:on
    }

    /**
     * Return the contents of the file on the given path. The path will be examined and handled based on the following schemes:
     * <ul>
     * <li>{@code http://} or {@code https://}: The path will be treated as a URL.</li>
     * <li>{@code hdfs://}: The path will be treated as an HDFS filepath.</li>
     * <li>{@code file://} or none: The path will be treated as a local filepath.</li>
     * </ul>
     *
     * @param path
     *            the path
     * @return the file contents
     * @throws IOException
     *             if the file cannot be read
     */
    byte[] read(String path) throws IOException {
        URI uri = URI.create(path);
        String scheme = uri.getScheme();
        if (scheme != null) {
            if (scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https")) {
                return readFromURL(uri);
            } else if (scheme.equalsIgnoreCase("hdfs")) {
                return readFromHdfs(uri);
            } else if (scheme.equalsIgnoreCase("file")) {
                return readFromLocalFs(uri.getPath());
            } else {
                throw new IOException("Unsupported URI scheme: " + scheme);
            }
        } else {
            return readFromLocalFs(uri.getPath());
        }
    }

    /**
     * Return the contents of the file on the given URL.
     */
    private byte[] readFromURL(URI uri) throws IOException {
        log.debug("Attempting to read file from URL: {}", uri);
        // @formatter:off
        HttpRequest request = HttpRequest.newBuilder()
                        .uri(uri)
                        .timeout(httpRequestTimeout)
                        .GET()
                        .build();
        // @formatter:on

        HttpResponse<byte[]> response;
        try {
            response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while downloading file");
        }

        if (response.statusCode() == 200) {
            return response.body();
        } else {
            throw new IOException("Failed to download file. HTTP status code: " + response.statusCode());
        }
    }

    /**
     * Return the contents of the file on HDFS. The file system is resolved from the full URI, so any host and port in the URI are honored.
     *
     * @throws IOException
     *             if no Hadoop configuration URLs were configured, or if the file cannot be read
     */
    private byte[] readFromHdfs(URI uri) throws IOException {
        log.debug("Attempting to read file from HDFS: {}", uri);
        if (hadoopConfig == null) {
            throw new IOException("HDFS file paths require hdfsConfigUrls to be configured");
        }
        FileSystem fileSystem = FileSystem.get(uri, hadoopConfig);
        try (InputStream is = fileSystem.open(new org.apache.hadoop.fs.Path(uri))) {
            return IOUtils.toByteArray(is);
        }
    }

    /**
     * Return the contents of the file on the local filesystem.
     */
    private byte[] readFromLocalFs(String path) throws IOException {
        log.debug("Attempting to read file from local filesystem: {}", path);
        try (InputStream is = Files.newInputStream(Path.of(path), StandardOpenOption.READ)) {
            return IOUtils.toByteArray(is);
        }
    }
}
