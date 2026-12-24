package datawave.core.common.zookeeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

public class FileContentReaderTest {

    private static String validJsonFile;
    private static byte[] validJsonContents;

    @BeforeAll
    static void beforeAll() throws Exception {
        URL url = FileContentReaderTest.class.getClassLoader().getResource("zkPojoPublisher/valid.json");
        if (url == null) {
            throw new NullPointerException("Null URL returned for zkPojoPublisher/valid.json");
        }
        validJsonFile = Paths.get(url.toURI()).toAbsolutePath().toString();
        validJsonContents = Files.readAllBytes(Paths.get(validJsonFile));
    }

    @DisplayName("Constructor")
    @Nested
    class ConstructorTests {

        @DisplayName("accepts null or blank Hadoop configuration URLs")
        @ParameterizedTest(name = "\"{0}\"")
        @NullAndEmptySource
        @ValueSource(strings = {"   "})
        void noHdfsConfigUrls(String hdfsConfigUrls) {
            assertThatCode(() -> new FileContentReader(hdfsConfigUrls, 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS)).doesNotThrowAnyException();
        }

        @DisplayName("accepts a comma-delimited list of Hadoop configuration URLs")
        @Test
        void multipleHdfsConfigUrls() {
            assertThatCode(() -> new FileContentReader("file:///core-site.xml,file:///hdfs-site.xml", 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS))
                            .doesNotThrowAnyException();
        }

        @DisplayName("throws an exception when a Hadoop configuration URL is malformed")
        @Test
        void malformedHdfsConfigUrl() {
            assertThatThrownBy(() -> new FileContentReader("file:///core-site.xml,not a url", 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS))
                            .isInstanceOf(MalformedURLException.class);
        }

        @DisplayName("throws an IllegalArgumentException when the http connection timeout is not positive")
        @ParameterizedTest(name = "{0}")
        @ValueSource(longs = {0, -1})
        void nonPositiveHttpConnectionTimeout(long timeout) {
            assertThatThrownBy(() -> new FileContentReader(null, timeout, TimeUnit.SECONDS, 15, TimeUnit.SECONDS)).isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("http connection timeout must be greater than 0");
        }

        @DisplayName("throws a NullPointerException when the http connection timeout unit is null")
        @Test
        void nullHttpConnectionTimeoutUnit() {
            assertThatThrownBy(() -> new FileContentReader(null, 15, null, 15, TimeUnit.SECONDS)).isInstanceOf(NullPointerException.class)
                            .hasMessage("http connection timeout unit cannot be null");
        }

        @DisplayName("throws an IllegalArgumentException when the http request timeout is not positive")
        @ParameterizedTest(name = "{0}")
        @ValueSource(longs = {0, -1})
        void nonPositiveHttpRequestTimeout(long timeout) {
            assertThatThrownBy(() -> new FileContentReader(null, 15, TimeUnit.SECONDS, timeout, TimeUnit.SECONDS)).isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("http request timeout must be greater than 0");
        }

        @DisplayName("throws a NullPointerException when the http request timeout unit is null")
        @Test
        void nullHttpRequestTimeoutUnit() {
            assertThatThrownBy(() -> new FileContentReader(null, 15, TimeUnit.SECONDS, 15, null)).isInstanceOf(NullPointerException.class)
                            .hasMessage("http request timeout unit cannot be null");
        }
    }

    @DisplayName("Reading from the local filesystem")
    @Nested
    class LocalFileTests {

        private FileContentReader reader;

        @BeforeEach
        void setUp() throws MalformedURLException {
            reader = new FileContentReader(null, 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS);
        }

        @DisplayName("returns the contents of a file with no scheme")
        @Test
        void noScheme() throws IOException {
            assertThat(reader.read(validJsonFile)).isEqualTo(validJsonContents);
        }

        @DisplayName("returns the contents of a file with the scheme")
        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"file://", "FILE://"})
        void fileScheme(String scheme) throws IOException {
            assertThat(reader.read(scheme + validJsonFile)).isEqualTo(validJsonContents);
        }

        @DisplayName("throws a NoSuchFileException when the file does not exist with")
        @ParameterizedTest(name = "\"{0}\"")
        @ValueSource(strings = {"i/do/not/exist", "/i/do/not/exist", "file:///i/do/not/exist"})
        void nonExistentFile(String path) {
            assertThatThrownBy(() -> reader.read(path)).isInstanceOf(NoSuchFileException.class);
        }
    }

    @DisplayName("Reading from a URL")
    @Nested
    class UrlTests {

        private FileContentReader reader;
        private HttpServer httpServer;
        private String baseUrl;
        private CountDownLatch releaseSlowResponse;

        @BeforeEach
        void setUp() throws IOException {
            reader = new FileContentReader(null, 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS);
            releaseSlowResponse = new CountDownLatch(1);

            // Serve /valid.json with the contents of the valid JSON file, hold /slow.json until the test ends, and respond with 404 for any other path.
            httpServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            httpServer.createContext("/", exchange -> {
                try {
                    if (exchange.getRequestURI().getPath().equals("/valid.json")) {
                        exchange.sendResponseHeaders(200, validJsonContents.length);
                        exchange.getResponseBody().write(validJsonContents);
                    } else if (exchange.getRequestURI().getPath().equals("/slow.json")) {
                        releaseSlowResponse.await(15, TimeUnit.SECONDS);
                        exchange.sendResponseHeaders(200, validJsonContents.length);
                        exchange.getResponseBody().write(validJsonContents);
                    } else {
                        exchange.sendResponseHeaders(404, -1);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    exchange.close();
                }
            });
            httpServer.start();
            baseUrl = "localhost:" + httpServer.getAddress().getPort();
        }

        @AfterEach
        void tearDown() {
            releaseSlowResponse.countDown();
            httpServer.stop(0);
        }

        @DisplayName("returns the contents of a file with the scheme")
        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"http://", "HTTP://"})
        void httpScheme(String scheme) throws IOException {
            assertThat(reader.read(scheme + baseUrl + "/valid.json")).isEqualTo(validJsonContents);
        }

        @DisplayName("throws an IOException when the file does not exist")
        @Test
        void nonExistentFile() {
            String url = "http://" + baseUrl + "/i/do/not/exist.json";
            assertThatThrownBy(() -> reader.read(url)).isInstanceOf(IOException.class).hasMessage("Failed to download file. HTTP status code: 404");
        }

        @DisplayName("throws an HttpTimeoutException when the server does not respond within the http request timeout")
        @Test
        void requestTimeout() throws MalformedURLException {
            FileContentReader shortTimeoutReader = new FileContentReader(null, 15, TimeUnit.SECONDS, 100, TimeUnit.MILLISECONDS);
            assertThatThrownBy(() -> shortTimeoutReader.read("http://" + baseUrl + "/slow.json")).isInstanceOf(HttpTimeoutException.class);
        }

        @DisplayName("throws an HttpConnectTimeoutException when a connection cannot be established within the http connection timeout")
        @Test
        void connectionTimeout() throws IOException {
            FileContentReader shortTimeoutReader = new FileContentReader(null, 100, TimeUnit.MILLISECONDS, 15, TimeUnit.SECONDS);
            List<Socket> backlogSockets = new ArrayList<>();
            // A server socket that never accepts connections. Once its backlog is full, further connection attempts are left pending.
            try (ServerSocket serverSocket = new ServerSocket(0, 1, null)) {
                InetSocketAddress address = new InetSocketAddress("localhost", serverSocket.getLocalPort());
                // Fill the backlog until a connection attempt times out.
                while (true) {
                    Socket socket = new Socket();
                    backlogSockets.add(socket);
                    try {
                        socket.connect(address, 100);
                    } catch (SocketTimeoutException e) {
                        break;
                    }
                }
                assertThatThrownBy(() -> shortTimeoutReader.read("http://localhost:" + serverSocket.getLocalPort() + "/valid.json"))
                                .isInstanceOf(HttpConnectTimeoutException.class);
            } finally {
                for (Socket socket : backlogSockets) {
                    socket.close();
                }
            }
        }
    }

    @DisplayName("Reading from HDFS")
    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class HdfsTests {

        private static final String HDFS_VALID_JSON_FILE = "/zkPojoPublisher/valid.json";

        private Path tempDir;
        private MiniDFSCluster hdfsCluster;
        private String hdfsUri;
        private FileContentReader reader;

        @BeforeAll
        void startHdfs() throws Exception {
            tempDir = Files.createTempDirectory("FileContentReaderTest-hdfs");
            Configuration conf = new Configuration();
            conf.set(MiniDFSCluster.HDFS_MINIDFS_BASEDIR, tempDir.resolve("hdfs").toString());
            hdfsCluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
            hdfsCluster.waitActive();
            hdfsUri = hdfsCluster.getURI().toString();

            // Copy the valid JSON file into HDFS.
            hdfsCluster.getFileSystem().copyFromLocalFile(new org.apache.hadoop.fs.Path(validJsonFile), new org.apache.hadoop.fs.Path(HDFS_VALID_JSON_FILE));

            // Write the cluster's configuration to a file that the reader can load.
            Path configFile = tempDir.resolve("hdfs-site.xml");
            try (OutputStream out = Files.newOutputStream(configFile)) {
                hdfsCluster.getConfiguration(0).writeXml(out);
            }
            reader = new FileContentReader(configFile.toUri().toURL().toString(), 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS);
        }

        @AfterAll
        void stopHdfs() throws IOException {
            if (hdfsCluster != null) {
                hdfsCluster.shutdown();
            }
            if (tempDir != null) {
                FileUtils.deleteDirectory(tempDir.toFile());
            }
        }

        @DisplayName("returns the contents of an existing file")
        @Test
        void existingFile() throws IOException {
            assertThat(reader.read(hdfsUri + HDFS_VALID_JSON_FILE)).isEqualTo(validJsonContents);
        }

        @DisplayName("returns the contents of a file with the uppercase scheme HDFS://")
        @Test
        void uppercaseScheme() throws IOException {
            assertThat(reader.read(hdfsUri.replaceFirst("^hdfs://", "HDFS://") + HDFS_VALID_JSON_FILE)).isEqualTo(validJsonContents);
        }

        @DisplayName("throws a FileNotFoundException when the file does not exist")
        @Test
        void nonExistentFile() {
            assertThatThrownBy(() -> reader.read(hdfsUri + "/i/do/not/exist.json")).isInstanceOf(FileNotFoundException.class)
                            .hasMessageContaining("File does not exist: /i/do/not/exist.json");
        }

        @DisplayName("uses the host from the file's URI rather than the configured file system's host")
        @Test
        void hostFromUriIsUsed() {
            // The file exists on the configured file system, but the URI names a different host. The host must not be dropped from the URI.
            Throwable thrown = catchThrowable(() -> reader.read("hdfs://no-such-host.invalid:8020" + HDFS_VALID_JSON_FILE));
            assertThat(thrown).isNotNull();
            assertThat(ExceptionUtils.getStackTrace(thrown)).contains("no-such-host.invalid");
        }

        @DisplayName("throws an IOException when no Hadoop configuration URLs were given")
        @Test
        void noHdfsConfigUrls() throws MalformedURLException {
            FileContentReader readerWithoutConfig = new FileContentReader(null, 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS);
            assertThatThrownBy(() -> readerWithoutConfig.read(hdfsUri + HDFS_VALID_JSON_FILE)).isInstanceOf(IOException.class)
                            .hasMessage("HDFS file paths require hdfsConfigUrls to be configured");
        }
    }

    @DisplayName("Throws an IOException when the path has an unsupported scheme")
    @Test
    void unsupportedScheme() throws MalformedURLException {
        FileContentReader reader = new FileContentReader(null, 15, TimeUnit.SECONDS, 15, TimeUnit.SECONDS);
        assertThatThrownBy(() -> reader.read("ftp://i/do/not/exist")).isInstanceOf(IOException.class).hasMessage("Unsupported URI scheme: ftp");
    }
}
