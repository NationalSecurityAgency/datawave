package datawave.core.common.zookeeper;

import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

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
     * Create a new reader.
     *
     * @param hdfsConfigUrls
     *            a comma-delimited list of URLs for hadoop configuration files, required to read files from HDFS. May be null or blank.
     * @throws MalformedURLException
     *             if any of the URLs are invalid
     */
    FileContentReader(String hdfsConfigUrls) throws MalformedURLException {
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
                return readFromURL(path);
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
    private byte[] readFromURL(String path) throws IOException {
        log.debug("Attempting to read file from URL: {}", path);
        URL url = new URL(path);
        try (InputStream is = url.openStream()) {
            return IOUtils.toByteArray(is);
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
