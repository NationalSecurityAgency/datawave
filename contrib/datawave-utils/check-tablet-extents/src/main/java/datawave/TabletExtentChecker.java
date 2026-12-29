package datawave;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.accumulo.core.cli.ServerOpts;
import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.client.admin.TableOperations;
import org.apache.accumulo.core.clientImpl.ClientContext;
import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.file.FileOperations;
import org.apache.accumulo.core.file.FileSKVIterator;
import org.apache.accumulo.core.metadata.StoredTabletFile;
import org.apache.accumulo.core.metadata.schema.TabletMetadata;
import org.apache.accumulo.core.metadata.schema.TabletsMetadata;
import org.apache.accumulo.core.spi.crypto.NoCryptoServiceFactory;
import org.apache.accumulo.core.util.RowRangeUtil;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.start.spi.CommandGroup;
import org.apache.accumulo.start.spi.CommandGroups;
import org.apache.accumulo.start.spi.KeywordExecutable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;

import com.beust.jcommander.IStringConverter;
import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;
import com.google.auto.service.AutoService;

/**
 * A utility that will identify tablets that require compaction within a given table for a given range and lists recommended compaction commands.
 */
@AutoService(KeywordExecutable.class)
public final class TabletExtentChecker implements KeywordExecutable {

    /**
     * Converts a string argument to a {@link Text} instance.
     */
    private static class TextConverter implements IStringConverter<Text> {
        @Override
        public Text convert(String s) {
            return s == null ? null : new Text(s);
        }
    }

    /**
     * Represents a set of options that can be parsed and used via {@link TabletExtentChecker#execute(String[])}. ServerOpts provides getSiteConfiguration() to
     * be used to create ServerContext
     */
    public static class Opts extends ServerOpts {
        @Parameter(names = {"-t", "--table"}, description = "The table name", required = true)
        public String tableName = null;

        @Parameter(names = {"-b", "--begin"}, description = "The starting row (exclusive) of the range of tablets to scan", converter = TextConverter.class)
        public Text beginRow = null;

        @Parameter(names = {"-e", "--end"}, description = "The ending row (inclusive) of the range of tablets to scan", converter = TextConverter.class)
        public Text endRow = null;

        @Parameter(names = {"-m", "--merge", "--merge-extents"}, description = "Merges suggested compaction ranges for neighboring compactable tablets")
        public boolean mergeExtents = false;

        @Parameter(names = {"-c", "--compact"}, description = "Compact the tablets")
        public boolean compactTablets = false;

        @Parameter(names = {"-d", "--debug"}, description = "Display tool debug info")
        public boolean debug = false;

        @Parameter(names = {"-q", "--quiet"}, description = "Quiet output - only shows errors")
        public boolean quiet = false;

        /**
         * Parse the given arguments array and populate this {@link Opts}. Prints the usage and exits if the arguments are invalid or help is requested.
         *
         * @param programName
         *            unused, the usage always displays the simple name of {@link TabletExtentChecker}
         * @param args
         *            the arguments to parse
         * @param others
         *            unused
         */
        @Override
        public void parseArgs(String programName, String[] args, Object... others) {
            JCommander commander = JCommander.newBuilder().addObject(this).programName(TabletExtentChecker.class.getSimpleName()).build();

            try {
                commander.parse(args);
            } catch (ParameterException ex) {
                System.err.println("ERROR :" + ex.getMessage());
                commander.usage();
                System.exit(1);
            }

            if (help) {
                commander.usage();
                System.exit(0);
            }
        }
    }

    /**
     * @return the keyword to use this tool on the command line.
     */
    @Override
    public String keyword() {
        return "check-tablets";
    }

    /**
     * @return the command group this tool is listed under on the command line
     */
    @Override
    public CommandGroup commandGroup() {
        return CommandGroups.TABLE;
    }

    /**
     * @return the description of this tablet extent checker tool
     */
    @Override
    public String description() {
        return "Identifies tablets with data outside their extents and if specified, compacts them.";
    }

    public static void main(String[] args) throws AccumuloException, TableNotFoundException, IOException, AccumuloSecurityException {
        new TabletExtentChecker().execute(args);
    }

    /**
     * Parses the user-provided arguments and either prints out recommended compaction commands, or compacts the tablets if {@code --compact} was specified.
     *
     * @param args
     *            the arguments
     * @throws AccumuloException
     *             if an error occurs while communicating with Accumulo
     * @throws TableNotFoundException
     *             if the specified table does not exist
     * @throws IOException
     *             if an error occurs while reading the tablets' files
     * @throws AccumuloSecurityException
     *             if the user does not have permission to compact the table
     */
    @Override
    public void execute(String[] args) throws AccumuloException, TableNotFoundException, IOException, AccumuloSecurityException {
        Opts opts = new Opts();
        opts.parseArgs(TabletExtentChecker.class.getName(), args);
        new CompactionFinder(opts).run();
    }

    /**
     * Finds tablet extents that require compaction, and if directed, compacts them.
     */
    static class CompactionFinder {

        /**
         * The user-supplied options.
         */
        private final Opts opts;

        CompactionFinder(Opts opts) {
            this.opts = opts;
        }

        void run() throws TableNotFoundException, AccumuloException, AccumuloSecurityException, IOException {
            try (ServerContext context = new ServerContext(opts.getSiteConfiguration())) {
                List<Pair<Text,Text>> compactionExtents = findCompactableTablets(context);

                if (compactionExtents.isEmpty()) {
                    print("No candidates suitable for compaction.");
                    return;
                }

                for (Pair<Text,Text> extent : compactionExtents) {
                    compactOrRecommend(context, extent.getLeft(), extent.getRight());
                }
            }
        }

        /**
         * Compacts the given range if {@code --compact} was specified, otherwise prints the command that would compact it.
         *
         * @param context
         *            the context to use when connecting to Accumulo
         * @param startRow
         *            the starting row of the range
         * @param endRow
         *            the end row of the range
         */
        private void compactOrRecommend(ServerContext context, Text startRow, Text endRow)
                        throws TableNotFoundException, AccumuloException, AccumuloSecurityException {
            if (opts.compactTablets) {
                print("Compacting range from " + startRow + "-" + endRow);
                context.tableOperations().compact(opts.tableName, startRow, endRow, true, true);
            } else {
                print("compact -t " + opts.tableName + formatArg("-b", startRow) + formatArg("-e", endRow));
            }
        }

        /**
         * Finds the tablets overlapping the user-provided range that have at least one file whose first or last row is outside the tablet's extent. If
         * {@code --merge-extents} was specified, the extents of neighboring compactable tablets are merged.
         *
         * @param context
         *            the context to use when connecting to Accumulo
         * @return the ranges to compact in tablet order, as pairs of start row (exclusive) and end row (inclusive), where a null row is unbounded. Empty if no
         *         tablets require compaction
         */
        List<Pair<Text,Text>> findCompactableTablets(ServerContext context) throws AccumuloException, TableNotFoundException, IOException {
            List<Pair<Text,Text>> compactionExtents = new ArrayList<>();

            TableId tableId = getTableId(context, opts.tableName);
            ConfigurationCopy tableConf = new ConfigurationCopy(context.tableOperations().getConfiguration(opts.tableName));
            // Fetch the metadata for all tablets in the given table whose extents overlap with the user provided range of tablets to scan.
            try (TabletsMetadata tablets = context.getAmple().readTablets().forTable(tableId).overlapping(opts.beginRow, false, opts.endRow)
                            .fetch(TabletMetadata.ColumnType.PREV_ROW, TabletMetadata.ColumnType.FILES).build()) {
                for (TabletMetadata tablet : tablets) {
                    if (tabletRequiresCompaction(context, tableConf, tablet)) {
                        KeyExtent extent = tablet.getExtent();
                        compactionExtents.add(Pair.of(extent.prevEndRow(), extent.endRow()));
                    }
                }
            }
            return opts.mergeExtents ? mergeContiguousExtents(compactionExtents) : compactionExtents;
        }

        /**
         * Merges neighboring extents, i.e. those where the end row of one is the start row of the next. The extents must be in tablet order.
         *
         * @param extents
         *            the tablet extents
         */
        private static List<Pair<Text,Text>> mergeContiguousExtents(List<Pair<Text,Text>> extents) {
            List<Pair<Text,Text>> merged = new ArrayList<>();
            for (Pair<Text,Text> extent : extents) {
                int last = merged.size() - 1;
                // The end row is only null for the last tablet in the table, which is never followed by another extent.
                if (last >= 0 && merged.get(last).getRight().equals(extent.getLeft())) {
                    merged.set(last, Pair.of(merged.get(last).getLeft(), extent.getRight()));
                } else {
                    merged.add(extent);
                }
            }
            return merged;
        }

        /**
         * Returns whether the given tablet requires compaction.
         *
         * @return true if the tablet requires compaction or false otherwise
         */
        private boolean tabletRequiresCompaction(ServerContext context, ConfigurationCopy tableConf, TabletMetadata tablet) throws IOException {
            // A tablet may reference the same file multiple times with different fenced ranges. Only the distinct paths are needed.
            Set<Path> allFiles = tablet.getFiles().stream().map(StoredTabletFile::getPath).collect(Collectors.toSet());
            for (Path file : allFiles) {
                if (hasRowsOutsideExtent(context, tableConf, file, tablet.getExtent())) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Return whether the first or last row of the given file is outside the given extent.
         */
        private boolean hasRowsOutsideExtent(ServerContext context, ConfigurationCopy tableConf, Path file, KeyExtent extent) throws IOException {
            FileSystem ns = FileSystem.get(file.toUri(), context.getHadoopConf());
            try (FileSKVIterator openReader = FileOperations.getInstance().newReaderBuilder()
                            .forFile(StoredTabletFile.of(file), ns, ns.getConf(), NoCryptoServiceFactory.NONE).withTableConfiguration(tableConf)
                            .seekToBeginning().build()) {

                FileSKVIterator.FileRange fileRange = openReader.getFileRange();
                if (fileRange.empty) {
                    return false;
                }

                Text first = fileRange.rowRange.getStartKey().getRow();
                // The end key of a file's row range is exclusive, and is the last row with a zero byte appended.
                Text last = new Text(RowRangeUtil.stripZeroTail(fileRange.rowRange.getEndKey().getRowData()).toArray());

                debug("Extent: " + extent);
                debug("First row: " + first);
                debug("Last row: " + last);

                return !extent.contains(first) || !extent.contains(last);
            }
        }

        /**
         * Return the given value formatted as an argument snippet if the value is not null.
         *
         * @param arg
         *            the argument option
         * @param value
         *            the value
         * @return the formatted arg to value command snippet if the value is not null, otherwise returns an empty string
         */
        private static String formatArg(String arg, Text value) {
            return value == null ? "" : " " + arg + " " + value;
        }

        /**
         * Return the table ID for the given table
         *
         * @param context
         *            the context to use when connecting to Accumulo
         * @param tableName
         *            the table name
         * @return the table ID
         */
        private static TableId getTableId(ClientContext context, String tableName) {
            TableOperations tableOperations = context.tableOperations();
            if (tableOperations.exists(tableName)) {
                return TableId.of(tableOperations.tableIdMap().get(tableName));
            } else {
                throw new IllegalArgumentException("Table " + tableName + " does not exist");
            }
        }

        /**
         * Print the given message to the console if {@code --quiet} was not specified.
         *
         * @param message
         *            the message
         */
        void print(String message) {
            if (!opts.quiet) {
                System.out.println(message);
            }
        }

        /**
         * Print the given message to the console if {@code --debug} was specified and {@code --quiet} was not.
         *
         * @param message
         *            the message
         */
        void debug(String message) {
            if (!opts.quiet && opts.debug) {
                System.out.println(message);
            }
        }
    }
}
