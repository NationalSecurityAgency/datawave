# Tablet Extent Checker

Finds tablets whose files contain data outside the tablet's extent, and either prints the commands to compact them or compacts them for you.

This happens because splitting a tablet does not rewrite its files. The new tablets keep referencing the original files, including rows that now belong to other tablets, until a compaction rewrites them.

## Quick start

```bash
# Build (requires JDK 17)
mvn clean install -DskipTests

# Install
cp target/check-tablet-extents.jar "$ACCUMULO_HOME/lib/"

# List recommended compactions for a table. This does not change anything.
accumulo table check-tablets -t myTable
```

## Build

Run Maven from this directory with JDK 17:

```bash
mvn clean install -DskipTests
```

This creates `target/check-tablet-extents.jar`. Leave out `-DskipTests` to run the tests, which start a small local Accumulo cluster and take a few minutes.

## Install

Copy the jar to Accumulo's `lib` directory on the host where you will run the tool:

```bash
cp target/check-tablet-extents.jar "$ACCUMULO_HOME/lib/"
```

The tool connects using the `accumulo.properties` file on Accumulo's classpath. To use a different file, pass its `file://` URL:

```bash
ACCUMULO_JAVA_OPTS="-Daccumulo.properties=file:///path/to/accumulo.properties" \
    accumulo table check-tablets -t myTable
```

## Run

```bash
accumulo table check-tablets -t <table> [options]
```

You can also run it by class name: `accumulo datawave.TabletExtentChecker -t <table> [options]`.

### Options

| Option | Description |
|---|---|
| `-t`, `--table` | **Required.** The table to check. |
| `-b`, `--begin` | Start row of the range to check (exclusive). Defaults to the start of the table. |
| `-e`, `--end` | End row of the range to check (inclusive). Defaults to the end of the table. |
| `-m`, `--merge`, `--merge-extents` | Combine neighboring tablets into a single compaction range. |
| `-c`, `--compact` | Compact the tablets instead of printing commands. |
| `-d`, `--debug` | Also print the tablet extent and the first and last row of each file examined. |
| `-q`, `--quiet` | Print only errors. |
| `-o <key>=<value>` | Override an `accumulo.properties` setting. Can be repeated. |
| `-h`, `--help` | Show the help. |

### What to know before using them

- **`--compact` starts immediately.** There is no confirmation prompt. Run the tool without it first to see what would be compacted.
- `--compact` waits for each compaction to finish before starting the next, so it can take a long time on large tables.
- `--merge-extents` means fewer, larger compactions. If every tablet needs compaction, the result is one compaction of the whole table.
- `--begin` and `--end` select whole tablets. Any tablet that overlaps the range is checked, so a recommended compaction can extend past the rows you gave.
- `--quiet` also hides the recommended commands and `--debug` output, so it is mainly useful with `--compact`. Accumulo's own log messages still appear.

## Examples

These examples use a table named `chop_test`, split at `2500`, `5000` and `7500`, where every tablet needs compaction. Accumulo's log messages are left out of the output.

### List recommended compactions

```console
$ accumulo table check-tablets -t chop_test
compact -t chop_test -e 2500
compact -t chop_test -b 2500 -e 5000
compact -t chop_test -b 5000 -e 7500
compact -t chop_test -b 7500
```

Run the commands you want in the Accumulo shell, or use `--compact` to have the tool do it.

### Combine neighboring tablets

```console
$ accumulo table check-tablets -t chop_test --merge-extents
compact -t chop_test
```

### Check part of a table

```console
$ accumulo table check-tablets -t chop_test -b 2500 -e 7500
compact -t chop_test -b 2500 -e 5000
compact -t chop_test -b 5000 -e 7500
```

### Compact the tablets

In this output, `null` means the start or end of the table.

```console
$ accumulo table check-tablets -t chop_test --compact
Compacting range from null-2500
Compacting range from 2500-5000
Compacting range from 5000-7500
Compacting range from 7500-null
```

Run the tool again to confirm that nothing is left to compact:

```console
$ accumulo table check-tablets -t chop_test
No candidates suitable for compaction.
```

### See why a tablet was recommended

```console
$ accumulo table check-tablets -t chop_test -b 2500 -e 5000 --debug
Extent: 1;5000;2500
First row: 0000
Last row: 9999
compact -t chop_test -b 2500 -e 5000
```

Extents are shown as `<table id>;<end row>;<previous end row>`. This tablet covers rows after `2500` up to `5000`, but its file contains rows `0000` to `9999`, so it needs compaction. The tool stops checking a tablet at the first file with data outside its extent, so not every file may be listed.
