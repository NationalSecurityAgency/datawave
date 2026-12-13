package datawave.ingest.mapreduce.job;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.accumulo.core.data.Key;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.util.IndexedSortable;
import org.apache.hadoop.util.QuickSort;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import datawave.ingest.mapreduce.job.BulkIngestKeyCodec.Layout;

/**
 * The ordering contract of every {@link BulkIngestKeyCodec} layout (plan section 1): the raw comparator sorts serialized records exactly as
 * {@link BulkIngestKey#compareTo} sorts the keys - table name (unsigned bytes), then row, family, qualifier, visibility (unsigned), timestamp descending,
 * deleted first - and returns 0 exactly for equal keys. The LEGACY codec is the oracle; each check also compares against {@code compareTo} directly.
 * <p>
 * The population is adversarial: component bytes from {0x00, 0x01, 0x02, 0x7F, 0x80, 0xFE, 0xFF, 'a', 'b'}, lengths around 0, the one byte vint limit (127/128)
 * and the 16 bit HEADER64 lane limit (65535/65536), components that are prefixes of each other, a byte moved across a component boundary, table names where a
 * name written inline is a prefix of a dictionary name and vice versa (including names with 0x00 and 0xFF bytes), extreme timestamps and deleted flags, and
 * families of records equal but for one field.
 * <p>
 * This class also hosts the population and helpers the round-trip and configuration tests use.
 */
public class BulkIngestKeyCodecOrderTest {

    // ------------------------------------------------------------------------------------------------------------------
    // tables and dictionaries
    // ------------------------------------------------------------------------------------------------------------------

    static final String A127 = "a".repeat(127);

    /** names that can be configured in {@code job.output.table.names}; their bytes are their UTF-8 encoding */
    static final String[] CONFIGURABLE = {"DatawaveMetadata", "dateIndex", "edge", "errorShard", "shard", "shardIndex", "shardReverseIndex", "a", "ab", "abc",
            "b", "t\u0000x", "xé", "ÿ", "z\u0000", A127};

    /** configurable names left out of the {@link Dict#MISSING_SOME} dictionary */
    static final Set<String> MISSING = Set.of("ab", "shard", "t\u0000x", "dateIndex", A127);

    /**
     * names never in any dictionary, as raw bytes (ISO-8859-1, so each char U+00XX is the byte XX). Several are not valid UTF-8, so no configuration could name
     * them; each is a prefix or an extension of a configurable name.
     */
    static final String[] UNCONFIGURED = {"", // empty
            "xÃ", // 78 C3: a prefix of "xé" (78 C3 A9)
            "Ã", // C3: a prefix of "ÿ" (C3 BF)
            "ÿ", // FF
            "ÿÿ", //
            "shardÿ", // "shard" is a prefix
            "t\u0000ÿ", // greater than "t\0x"
            "t\u0000", // a prefix of "t\0x"
            "\u0000", //
            "z\u0000\u0000", // "z\0" is a prefix
            "z\u0000\u0001", //
            "sha", "shardI", "shardIndexX", "edge\u0000", "aa", "c", "Shard", "shardindex", "a".repeat(126), "a".repeat(128)};

    static final byte[] SHARD = utf8("shard");
    static final byte[] SHARD_INDEX = utf8("shardIndex");
    static final byte[] SHARD_FF = raw("shardÿ");

    /** every table name used by the population */
    static final byte[][] TABLES;
    /** for each table, the other tables it is a prefix of or that are a prefix of it */
    static final byte[][][] RELATED;

    static {
        List<byte[]> tables = new ArrayList<>();
        for (String s : CONFIGURABLE) {
            tables.add(utf8(s));
        }
        for (String s : UNCONFIGURED) {
            tables.add(raw(s));
        }
        TABLES = tables.toArray(new byte[0][]);
        RELATED = new byte[TABLES.length][][];
        for (int i = 0; i < TABLES.length; i++) {
            List<byte[]> related = new ArrayList<>();
            for (int j = 0; j < TABLES.length; j++) {
                if (i != j && (isPrefix(TABLES[i], TABLES[j]) || isPrefix(TABLES[j], TABLES[i]))) {
                    related.add(TABLES[j]);
                }
            }
            RELATED[i] = related.toArray(new byte[0][]);
        }
    }

    /** the dictionary variants every layout is checked under */
    enum Dict {
        /** every configurable name */
        ALL,
        /** some configurable names, including some that are prefixes or extensions of others, are missing */
        MISSING_SOME,
        /** no dictionary: every table inline */
        EMPTY;

        List<String> names() {
            List<String> names = new ArrayList<>();
            for (String s : CONFIGURABLE) {
                if (this == ALL || (this == MISSING_SOME && !MISSING.contains(s))) {
                    names.add(s);
                }
            }
            return names;
        }

        BulkIngestTableDictionary dictionary() {
            return this == EMPTY ? BulkIngestTableDictionary.EMPTY : BulkIngestTableDictionary.of(names());
        }
    }

    static Stream<Arguments> codecs() {
        return Stream.of(Layout.values()).flatMap(l -> Stream.of(Dict.values()).map(d -> Arguments.of(l, d)));
    }

    // ------------------------------------------------------------------------------------------------------------------
    // records
    // ------------------------------------------------------------------------------------------------------------------

    static final byte[] ALPHABET = {0x00, 0x01, 0x02, 0x7F, (byte) 0x80, (byte) 0xFE, (byte) 0xFF, 'a', 'b'};
    static final long[] TIMESTAMPS = {Long.MIN_VALUE, Long.MIN_VALUE + 1, -1L, 0L, 1L, -112L, -113L, 127L, 128L, Long.MAX_VALUE - 1, Long.MAX_VALUE,
            1796860800000L};

    /** a key with its fields held separately, so checks do not depend on the code under test */
    static final class Rec {
        final BulkIngestKey bik;
        final byte[] table;
        final byte[][] parts;
        final long ts;
        final boolean deleted;

        Rec(byte[] table, byte[][] parts, long ts, boolean deleted, boolean slack) {
            this.table = table.clone();
            this.parts = new byte[4][];
            for (int i = 0; i < 4; i++) {
                this.parts[i] = parts[i].clone();
            }
            this.ts = ts;
            this.deleted = deleted;
            this.bik = new BulkIngestKey(text(table, slack), new Key(parts[0], parts[1], parts[2], parts[3], ts, deleted, true));
        }

        Rec withTable(byte[] t, boolean slack) {
            return new Rec(t, parts, ts, deleted, slack);
        }

        Rec withPart(int f, byte[] p) {
            byte[][] c = parts.clone();
            c[f] = p;
            return new Rec(table, c, ts, deleted, false);
        }

        Rec withParts(byte[][] c) {
            return new Rec(table, c, ts, deleted, false);
        }

        Rec withTimestamp(long t) {
            return new Rec(table, parts, t, deleted, false);
        }

        Rec withDeleted(boolean d) {
            return new Rec(table, parts, ts, d, false);
        }

        Rec copy() {
            return new Rec(table, parts, ts, deleted, true);
        }

        boolean fieldsEqual(Rec o) {
            return Arrays.equals(table, o.table) && Arrays.equals(parts[0], o.parts[0]) && Arrays.equals(parts[1], o.parts[1])
                            && Arrays.equals(parts[2], o.parts[2]) && Arrays.equals(parts[3], o.parts[3]) && ts == o.ts && deleted == o.deleted;
        }

        @Override
        public String toString() {
            return "table=" + hex(table) + " row=" + hex(parts[0]) + " cf=" + hex(parts[1]) + " cq=" + hex(parts[2]) + " cv=" + hex(parts[3]) + " ts=" + ts
                            + " deleted=" + deleted;
        }
    }

    static Rec rec(byte[] table, String row, String cf, String cq, String cv, long ts, boolean deleted) {
        return new Rec(table, new byte[][] {raw(row), raw(cf), raw(cq), raw(cv)}, ts, deleted, false);
    }

    static Rec rec(byte[] table, byte[][] parts) {
        return new Rec(table, parts, 10L, false, false);
    }

    /**
     * A Text holding {@code b}; with {@code slack} its backing array is longer than its length and holds junk past it, so code that reads
     * {@link Text#getBytes()} past {@link Text#getLength()} is caught.
     */
    static Text text(byte[] b, boolean slack) {
        if (!slack) {
            return new Text(b);
        }
        byte[] longer = Arrays.copyOf(b, b.length + 7);
        Arrays.fill(longer, b.length, longer.length, (byte) 'z');
        Text t = new Text(longer);
        t.set(b);
        return t;
    }

    static byte[] utf8(String s) {
        return s.getBytes(UTF_8);
    }

    /** ISO-8859-1: every char U+00XX is the byte XX */
    static byte[] raw(String s) {
        return s.getBytes(ISO_8859_1);
    }

    static byte[] fill(int len, byte b) {
        byte[] out = new byte[len];
        Arrays.fill(out, b);
        return out;
    }

    static byte[] append(byte[] p, byte b) {
        byte[] out = Arrays.copyOf(p, p.length + 1);
        out[p.length] = b;
        return out;
    }

    static boolean isPrefix(byte[] prefix, byte[] of) {
        return prefix.length <= of.length && Arrays.equals(prefix, 0, prefix.length, of, 0, prefix.length);
    }

    static String hex(byte[] b) {
        return hex(b, 0, b.length);
    }

    static String hex(byte[] b, int off, int len) {
        if (len > 48) {
            return hex(b, off, 16) + "..(" + len + " bytes).." + hex(b, off + len - 8, 8);
        }
        StringBuilder sb = new StringBuilder(len * 2 + 2).append('[');
        for (int i = off; i < off + len; i++) {
            sb.append(Character.forDigit((b[i] >> 4) & 0xF, 16)).append(Character.forDigit(b[i] & 0xF, 16));
        }
        return sb.append(']').toString();
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the population
    // ------------------------------------------------------------------------------------------------------------------

    static final class Population {
        /** curated edge cases; every pair is checked */
        final List<Rec> handPicked = new ArrayList<>();
        /** random base records, each followed by its near neighbours; every pair within a family is checked */
        final List<Rec> families = new ArrayList<>();
        /** [from, to) into {@link #families} */
        final List<int[]> familyBounds = new ArrayList<>();
        /** records with a component around 65535/65536 bytes; every pair is checked */
        final List<Rec> huge = new ArrayList<>();

        /** handPicked, families, huge */
        List<Rec> all() {
            List<Rec> all = new ArrayList<>(handPicked.size() + families.size() + huge.size());
            all.addAll(handPicked);
            all.addAll(families);
            all.addAll(huge);
            return all;
        }
    }

    private static Population population;

    static synchronized Population population() {
        if (population == null) {
            population = buildPopulation();
        }
        return population;
    }

    private static Population buildPopulation() {
        Population p = new Population();
        handPicked(p.handPicked);
        Random rand = new Random(20261210L);
        for (int base = 0; base < 200; base++) {
            int from = p.families.size();
            family(rand, randomRec(rand), p.families);
            p.familyBounds.add(new int[] {from, p.families.size()});
        }
        huge(p.huge);
        return p;
    }

    private static void handPicked(List<Rec> l) {
        byte[] sometimes = SHARD; // in the dictionary only in ALL
        byte[][] tables = {SHARD_INDEX, sometimes, SHARD_FF};

        // every table: the table decides, or with the same table the key decides
        for (byte[] t : TABLES) {
            l.add(rec(t, "r", "f", "q", "v", 10, false));
            l.add(rec(t, "", "", "", "", 10, false));
            l.add(rec(t, "r", "f", "q", "v", 10, true));
        }

        // a byte moved across the table/row boundary
        l.add(rec(utf8("a"), "bc", "f", "q", "v", 10, false));
        l.add(rec(utf8("ab"), "c", "f", "q", "v", 10, false));
        l.add(rec(utf8("abc"), "", "f", "q", "v", 10, false));
        l.add(rec(raw("aa"), "a", "f", "q", "v", 10, false));
        l.add(rec(utf8("a"), "aa", "f", "q", "v", 10, false));

        // a byte moved across each component boundary, with and without 0x00 at the boundary
        String[][] moved = {{"ab", "c", "", ""}, {"a", "bc", "", ""}, {"abc", "", "", ""}, {"", "abc", "", ""}, {"x", "ab", "c", ""}, {"x", "a", "bc", ""},
                {"x", "abc", "", ""}, {"x", "", "abc", ""}, {"x", "y", "ab", "c"}, {"x", "y", "a", "bc"}, {"x", "y", "abc", ""}, {"x", "y", "", "abc"},
                {"a\u0000", "b", "", ""}, {"a", "\u0000b", "", ""}, {"a", "", "\u0000b", ""}, {"a\u0000", "", "b", ""}, {"a", "", "", "\u0000"},
                {"a\u0000", "", "", ""}, {"a", "\u0000", "", ""}, {"a", "", "\u0000", ""}};
        for (byte[] t : tables) {
            for (String[] m : moved) {
                l.add(rec(t, m[0], m[1], m[2], m[3], 10, false));
            }
        }

        // 0x00/0x01/0xFF around the MEMCMP escape, in the row and in the visibility
        String[] zeroish = {"a", "a\u0000", "a\u0000\u0000", "a\u0001", "a\u0000\u0001", "a\u0000ÿ", "aÿ", "aÿÿ", "\u0000", "", "\u0001", "ÿ",
                "\u0000ÿ\u0000\u0001"};
        for (byte[] t : tables) {
            for (String z : zeroish) {
                l.add(rec(t, z, "f", "q", "v", 10, false));
            }
        }
        for (String z : zeroish) {
            l.add(rec(SHARD_INDEX, "r", "f", "q", z, 10, false));
        }

        // visibilities of different lengths where the shorter is the greater, across the one byte vint limit
        String[] cvs = {"b", "aa", "a", "ba", "", "\u0000", "\u0000\u0000", "\u0000ÿ", "\u0001", "a".repeat(127), "a".repeat(128), "b".repeat(127),
                "a".repeat(126) + "b", "b".repeat(128), "a".repeat(127) + "\u0000"};
        for (byte[] t : new byte[][] {SHARD_INDEX, SHARD_FF}) {
            for (String cv : cvs) {
                l.add(rec(t, "r", "f", "q", cv, 10, false));
            }
        }

        // row/cf/cq lengths across the one byte vint limit
        for (int f = 0; f < 3; f++) {
            for (int len : new int[] {126, 127, 128, 129}) {
                byte[][] c = {raw("x"), raw("x"), raw("x"), raw("x")};
                c[f] = fill(len, (byte) 'a');
                l.add(rec(SHARD_INDEX, c));
                c = c.clone();
                c[f] = append(fill(len - 1, (byte) 'a'), (byte) 'b');
                l.add(rec(SHARD_FF, c));
            }
        }

        // timestamps and deleted flags: equal but for the trailer
        for (byte[] t : tables) {
            for (long ts : TIMESTAMPS) {
                l.add(rec(t, "r", "f", "q", "v", ts, false));
                l.add(rec(t, "r", "f", "q", "v", ts, true));
            }
        }

        // exact duplicates, as distinct objects
        int n = l.size();
        for (int i = 0; i < n; i += 7) {
            l.add(l.get(i).copy());
        }
    }

    static Rec randomRec(Random rand) {
        byte[] table;
        switch (rand.nextInt(4)) {
            case 0:
                table = SHARD_INDEX;
                break;
            case 1:
                table = SHARD;
                break;
            default:
                table = TABLES[rand.nextInt(TABLES.length)];
        }
        byte[][] c = new byte[4][];
        for (int i = 0; i < 4; i++) {
            c[i] = randomBytes(rand, randomLength(rand));
        }
        long ts = rand.nextInt(3) == 0 ? rand.nextLong() : TIMESTAMPS[rand.nextInt(TIMESTAMPS.length)];
        return new Rec(table, c, ts, rand.nextInt(4) == 0, rand.nextBoolean());
    }

    static int randomLength(Random rand) {
        int x = rand.nextInt(20);
        if (x < 3) {
            return 126 + rand.nextInt(4); // 126..129
        }
        if (x < 6) {
            return 0;
        }
        return rand.nextInt(7);
    }

    static byte[] randomBytes(Random rand, int n) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) {
            b[i] = ALPHABET[rand.nextInt(ALPHABET.length)];
        }
        return b;
    }

    private static byte otherByte(Random rand, byte b) {
        byte o;
        do {
            o = ALPHABET[rand.nextInt(ALPHABET.length)];
        } while (o == b);
        return o;
    }

    /** {@code base} and its near neighbours: each differs from it in exactly one field, so pairs share as much as possible */
    static void family(Random rand, Rec base, List<Rec> out) {
        out.add(base);
        out.add(base.copy());
        int ti = indexOfTable(base.table);
        byte[][] related = RELATED[ti];
        out.add(base.withTable(related.length > 0 ? related[rand.nextInt(related.length)] : TABLES[rand.nextInt(TABLES.length)], rand.nextBoolean()));
        out.add(base.withTable(TABLES[rand.nextInt(TABLES.length)], false));
        for (int f = 0; f < 4; f++) {
            byte[] p = base.parts[f];
            if (p.length > 0) {
                out.add(base.withPart(f, Arrays.copyOf(p, p.length - 1)));
                byte[] q = p.clone();
                q[q.length - 1] = otherByte(rand, q[q.length - 1]);
                out.add(base.withPart(f, q));
            }
            out.add(base.withPart(f, append(p, ALPHABET[rand.nextInt(ALPHABET.length)])));
            out.add(base.withPart(f, append(p, (byte) 0)));
        }
        for (int f = 0; f < 3; f++) {
            // a byte moved across a component boundary: the same concatenation, split differently
            byte[] p = base.parts[f];
            byte[] next = base.parts[f + 1];
            if (p.length > 0) {
                byte[][] c = base.parts.clone();
                c[f] = Arrays.copyOf(p, p.length - 1);
                byte[] n = new byte[next.length + 1];
                n[0] = p[p.length - 1];
                System.arraycopy(next, 0, n, 1, next.length);
                c[f + 1] = n;
                out.add(base.withParts(c));
            }
            if (next.length > 0) {
                byte[][] c = base.parts.clone();
                c[f] = append(p, next[0]);
                c[f + 1] = Arrays.copyOfRange(next, 1, next.length);
                out.add(base.withParts(c));
            }
        }
        out.add(base.withTimestamp(base.ts + 1));
        out.add(base.withTimestamp(base.ts - 1));
        long ts;
        do {
            ts = TIMESTAMPS[rand.nextInt(TIMESTAMPS.length)];
        } while (ts == base.ts);
        out.add(base.withTimestamp(ts));
        out.add(base.withDeleted(!base.deleted));
    }

    private static int indexOfTable(byte[] t) {
        for (int i = 0; i < TABLES.length; i++) {
            if (Arrays.equals(TABLES[i], t)) {
                return i;
            }
        }
        throw new IllegalArgumentException(hex(t));
    }

    /** records with a row, family, qualifier or visibility of 65535 or 65536 bytes (HEADER64's EXT limit), deep shared prefixes */
    private static void huge(List<Rec> l) {
        byte[] r = raw("r");
        byte[] f = raw("f");
        byte[] q = raw("q");
        byte[] v = raw("v");
        for (int comp = 0; comp < 4; comp++) {
            for (int len : new int[] {65535, 65536}) {
                for (byte last : new byte[] {'a', 'b', 0x00, (byte) 0xFF}) {
                    byte[][] c = {r, f, q, v};
                    byte[] big = fill(len, (byte) 'a');
                    big[len - 1] = last;
                    c[comp] = big;
                    l.add(rec(SHARD_INDEX, c));
                }
            }
        }
        // a byte moved across a boundary next to a huge component
        l.add(rec(SHARD_INDEX, new byte[][] {fill(65536, (byte) 'a'), new byte[0], q, v}));
        l.add(rec(SHARD_INDEX, new byte[][] {fill(65535, (byte) 'a'), raw("a"), q, v}));
        l.add(rec(SHARD_INDEX, new byte[][] {r, fill(65536, (byte) 'a'), new byte[0], v}));
        l.add(rec(SHARD_INDEX, new byte[][] {r, fill(65535, (byte) 'a'), raw("a"), v}));
        // two huge components
        l.add(rec(SHARD_INDEX, new byte[][] {fill(65535, (byte) 'a'), fill(65536, (byte) 'a'), q, v}));
        l.add(rec(SHARD_INDEX, new byte[][] {fill(65536, (byte) 'a'), fill(65535, (byte) 'a'), q, v}));
        // equal but for the trailer, past the limit
        Rec ext = rec(SHARD_INDEX, new byte[][] {fill(65536, (byte) 'a'), f, q, v});
        l.add(ext.withTimestamp(9));
        l.add(ext.withTimestamp(Long.MIN_VALUE));
        l.add(ext.withDeleted(true));
        l.add(ext.copy());
        // other tables: sometimes known, always inline, empty name
        for (byte[] t : new byte[][] {SHARD, SHARD_FF, new byte[0], utf8("a")}) {
            l.add(ext.withTable(t, false));
            l.add(rec(SHARD_INDEX, new byte[][] {fill(65535, (byte) 'a'), f, q, v}).withTable(t, false));
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // encoding
    // ------------------------------------------------------------------------------------------------------------------

    static byte[] serialize(BulkIngestKeyCodec codec, BulkIngestKey k) {
        DataOutputBuffer out = new DataOutputBuffer();
        try {
            codec.write(k, out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return Arrays.copyOf(out.getData(), out.getLength());
    }

    /** serialized records: record i is {@code buf[i][off[i] .. off[i] + len[i])} */
    static final class Encoded {
        final byte[][] buf;
        final int[] off;
        final int[] len;

        Encoded(byte[][] buf, int[] off, int[] len) {
            this.buf = buf;
            this.off = off;
            this.len = len;
        }

        int compare(BulkIngestKeyCodec codec, int i, int j) {
            return codec.compare(buf[i], off[i], len[i], buf[j], off[j], len[j]);
        }

        byte[] bytes(int i) {
            return Arrays.copyOfRange(buf[i], off[i], off[i] + len[i]);
        }
    }

    /** each record in its own array, at offset 0 */
    static Encoded standalone(BulkIngestKeyCodec codec, List<Rec> recs) {
        int n = recs.size();
        byte[][] buf = new byte[n][];
        int[] off = new int[n];
        int[] len = new int[n];
        for (int i = 0; i < n; i++) {
            buf[i] = serialize(codec, recs.get(i).bik);
            len[i] = buf[i].length;
        }
        return new Encoded(buf, off, len);
    }

    /** every record in one array, as in Hadoop's map output buffer, each preceded by 1-13 junk bytes so offsets and alignments vary */
    static Encoded shared(BulkIngestKeyCodec codec, List<Rec> recs, long seed) {
        Random rand = new Random(seed);
        DataOutputBuffer out = new DataOutputBuffer();
        int n = recs.size();
        int[] off = new int[n];
        int[] len = new int[n];
        try {
            for (int i = 0; i < n; i++) {
                junk(out, rand, 1 + rand.nextInt(13));
                off[i] = out.getLength();
                codec.write(recs.get(i).bik, out);
                len[i] = out.getLength() - off[i];
            }
            junk(out, rand, 16);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        byte[][] buf = new byte[n][];
        Arrays.fill(buf, out.getData());
        return new Encoded(buf, off, len);
    }

    private static void junk(DataOutputBuffer out, Random rand, int n) throws IOException {
        for (int i = 0; i < n; i++) {
            int x = rand.nextInt(3);
            out.writeByte(x == 0 ? 0x00 : x == 1 ? 0xFF : rand.nextInt(256));
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the checks
    // ------------------------------------------------------------------------------------------------------------------

    private BulkIngestKeyCodec saved;

    @BeforeEach
    public void saveCodec() {
        saved = BulkIngestKeyCodec.current();
    }

    @AfterEach
    public void restoreCodec() {
        BulkIngestKeyCodec.installForTesting(saved);
    }

    private static final BulkIngestKeyCodec LEGACY = BulkIngestKeyCodec.create(Layout.LEGACY, BulkIngestTableDictionary.EMPTY);

    /** checks one pair: the codec in both directions, the legacy oracle, compareTo, equals */
    private static final class PairChecker {
        final String label;
        final BulkIngestKeyCodec codec;
        final List<Rec> recs;
        final Encoded enc;
        final Encoded legacy;
        int checked;

        PairChecker(String label, BulkIngestKeyCodec codec, List<Rec> recs, Encoded enc, Encoded legacy) {
            this.label = label;
            this.codec = codec;
            this.recs = recs;
            this.enc = enc;
            this.legacy = legacy;
        }

        void check(int i, int j) {
            Rec a = recs.get(i);
            Rec b = recs.get(j);
            int want = Integer.signum(a.bik.compareTo(b.bik));
            int got = Integer.signum(enc.compare(codec, i, j));
            int rev = Integer.signum(enc.compare(codec, j, i));
            int leg = Integer.signum(legacy.compare(LEGACY, i, j));
            boolean equal = a.fieldsEqual(b);
            checked++;
            if (got != want || rev != -want || leg != want || (want == 0) != equal || a.bik.equals(b.bik) != equal) {
                fail(label + " " + codec + ": records " + i + " and " + j + ": codec.compare(a,b)=" + got + " codec.compare(b,a)=" + rev + " legacy=" + leg
                                + " compareTo=" + want + " fieldsEqual=" + equal + " equals=" + a.bik.equals(b.bik) + "\n  a: " + a + "\n  b: " + b
                                + "\n  a bytes: " + hex(enc.buf[i], enc.off[i], enc.len[i]) + "\n  b bytes: " + hex(enc.buf[j], enc.off[j], enc.len[j]));
            }
        }

        void allPairs(int from, int to) {
            for (int i = from; i < to; i++) {
                for (int j = i; j < to; j++) {
                    check(i, j);
                }
            }
        }

        void randomPairs(Random rand, int n) {
            for (int k = 0; k < n; k++) {
                check(rand.nextInt(recs.size()), rand.nextInt(recs.size()));
            }
        }
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void pairsAgreeWithCompareToAndLegacy(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        Population p = population();

        List<Rec> hand = p.handPicked;
        PairChecker handPicked = new PairChecker("handPicked", codec, hand, standalone(codec, hand), standalone(LEGACY, hand));
        handPicked.allPairs(0, hand.size());

        List<Rec> fam = p.families;
        PairChecker families = new PairChecker("families", codec, fam, standalone(codec, fam), standalone(LEGACY, fam));
        for (int[] bounds : p.familyBounds) {
            families.allPairs(bounds[0], bounds[1]);
        }

        List<Rec> mixed = new ArrayList<>(hand);
        mixed.addAll(fam);
        new PairChecker("random", codec, mixed, standalone(codec, mixed), standalone(LEGACY, mixed)).randomPairs(new Random(7), 60_000);

        // guards against a generator change that quietly shrinks the population
        assertTrue(handPicked.checked > 50_000, "hand-picked pairs: " + handPicked.checked);
        assertTrue(families.checked > 50_000, "family pairs: " + families.checked);
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void hugeComponentsAgreeWithCompareToAndLegacy(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        Population p = population();
        List<Rec> recs = new ArrayList<>(p.huge);
        // and against small records of the same tables
        for (int i = 0; i < p.handPicked.size(); i += 5) {
            recs.add(p.handPicked.get(i));
        }
        PairChecker checker = new PairChecker("huge", codec, recs, standalone(codec, recs), standalone(LEGACY, recs));
        for (int i = 0; i < p.huge.size(); i++) {
            for (int j = i; j < recs.size(); j++) {
                checker.check(i, j);
            }
        }
        assertTrue(p.huge.size() >= 40, "huge records: " + p.huge.size());
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void comparesInsideOneSharedBufferAtVaryingOffsets(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        Population p = population();
        List<Rec> all = p.all();
        PairChecker checker = new PairChecker("shared buffer", codec, all, shared(codec, all, 11), shared(LEGACY, all, 13));
        int hand = p.handPicked.size();
        checker.allPairs(0, hand);
        for (int[] bounds : p.familyBounds) {
            checker.allPairs(hand + bounds[0], hand + bounds[1]);
        }
        int hugeFrom = hand + p.families.size();
        checker.allPairs(hugeFrom, all.size());
        checker.randomPairs(new Random(17), 60_000);
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void rawSortMatchesObjectSort(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        List<Rec> shuffled = population().all();
        Collections.shuffle(shuffled, new Random(23));

        Encoded enc = shared(codec, shuffled, 29);
        int n = shuffled.size();
        int[] slot = new int[n];
        for (int i = 0; i < n; i++) {
            slot[i] = i;
        }
        new QuickSort().sort(new IndexedSortable() {
            @Override
            public int compare(int i, int j) {
                return enc.compare(codec, slot[i], slot[j]);
            }

            @Override
            public void swap(int i, int j) {
                int t = slot[i];
                slot[i] = slot[j];
                slot[j] = t;
            }
        }, 0, n);

        List<Rec> byObject = new ArrayList<>(shuffled);
        byObject.sort((a, b) -> a.bik.compareTo(b.bik));

        for (int i = 0; i < n; i++) {
            Rec raw = shuffled.get(slot[i]);
            Rec obj = byObject.get(i);
            if (raw.bik.compareTo(obj.bik) != 0) {
                fail(codec + ": position " + i + " of " + n + " holds\n  " + raw + "\n  expected (compareTo order)\n  " + obj);
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // over-long lengths: the comparator must take each record's extent from the record, not from l1/l2
    // ------------------------------------------------------------------------------------------------------------------

    enum Trail {
        ZEROS, ONES, OTHER_RECORD, PARTNER;

        Trail complement() {
            switch (this) {
                case ZEROS:
                    return ONES;
                case ONES:
                    return ZEROS;
                case OTHER_RECORD:
                    return PARTNER;
                default:
                    return OTHER_RECORD;
            }
        }
    }

    /** {@code n} bytes of the trailing kind; OTHER_RECORD and PARTNER repeat that record's serialized bytes */
    private static byte[] trailing(Trail t, int n, byte[] other, byte[] partner) {
        byte[] out = new byte[n];
        switch (t) {
            case ZEROS:
                break;
            case ONES:
                Arrays.fill(out, (byte) 0xFF);
                break;
            default:
                byte[] src = t == Trail.OTHER_RECORD ? other : partner;
                for (int i = 0; i < n; i++) {
                    out[i] = src[i % src.length];
                }
        }
        return out;
    }

    private static int defaultTrailLength(Trail t, byte[] other, byte[] partner) {
        switch (t) {
            case OTHER_RECORD:
                return other.length;
            case PARTNER:
                return partner.length;
            default:
                return 16;
        }
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    /**
     * Compares {@code a} and {@code b} with l1, l2, or both running past the record into trailing bytes, and with the shorter record padded so l1 == l2; every
     * answer must have the sign of {@code want}.
     */
    private static void checkOverLong(BulkIngestKeyCodec codec, Rec ra, Rec rb, byte[] a, byte[] b, byte[] other, int want) {
        for (Trail t : Trail.values()) {
            byte[] aPad = concat(a, trailing(t, defaultTrailLength(t, other, b), other, b));
            byte[] bPad = concat(b, trailing(t, defaultTrailLength(t, other, a), other, a));
            Trail c = t.complement();
            byte[] bPadC = concat(b, trailing(c, defaultTrailLength(c, other, a), other, a));
            expect(codec, want, "l1 over-long by " + t, ra, rb, aPad, a.length, aPad.length, b, b.length, b.length);
            expect(codec, want, "l2 over-long by " + t, ra, rb, a, a.length, a.length, bPad, b.length, bPad.length);
            expect(codec, want, "both over-long by " + t + "/" + c, ra, rb, aPad, a.length, aPad.length, bPadC, b.length, bPadC.length);
            if (a.length < b.length) {
                byte[] eq = concat(a, trailing(t, b.length - a.length, other, b));
                expect(codec, want, "l1 padded by " + t + " to l2", ra, rb, eq, a.length, eq.length, b, b.length, b.length);
            } else if (b.length < a.length) {
                byte[] eq = concat(b, trailing(t, a.length - b.length, other, a));
                expect(codec, want, "l2 padded by " + t + " to l1", ra, rb, a, a.length, a.length, eq, b.length, eq.length);
            }
        }
    }

    private static void expect(BulkIngestKeyCodec codec, int want, String how, Rec ra, Rec rb, byte[] a, int recLenA, int l1, byte[] b, int recLenB, int l2) {
        int got = Integer.signum(codec.compare(a, 0, l1, b, 0, l2));
        if (got != want) {
            fail(codec + ": " + how + ": compare=" + got + ", expected " + want + " (exact lengths " + recLenA + ", " + recLenB + "; passed " + l1 + ", " + l2
                            + ")\n  a: " + ra + "\n  b: " + rb + "\n  a bytes: " + hex(a, 0, l1) + "\n  b bytes: " + hex(b, 0, l2));
        }
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void overLongLengthDoesNotChangeOrder(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        Population p = population();
        List<Rec> recs = new ArrayList<>(p.handPicked);
        int familyRecs = p.familyBounds.get(40)[0];
        recs.addAll(p.families.subList(0, familyRecs));
        Encoded enc = standalone(codec, recs);
        Random rand = new Random(31);

        int hand = p.handPicked.size();
        List<int[]> pairs = new ArrayList<>();
        for (int i = 0; i < hand; i++) {
            for (int j = i + 1; j < hand; j++) {
                pairs.add(new int[] {i, j});
            }
        }
        for (int f = 0; f < 40; f++) {
            int[] bounds = p.familyBounds.get(f);
            for (int i = bounds[0]; i < bounds[1]; i++) {
                for (int j = i + 1; j < bounds[1]; j++) {
                    pairs.add(new int[] {hand + i, hand + j});
                }
            }
        }
        int checked = 0;
        for (int[] pair : pairs) {
            Rec a = recs.get(pair[0]);
            Rec b = recs.get(pair[1]);
            int want = Integer.signum(a.bik.compareTo(b.bik));
            if (want == 0) {
                continue;
            }
            byte[] other = enc.bytes(rand.nextInt(recs.size()));
            checkOverLong(codec, a, b, enc.bytes(pair[0]), enc.bytes(pair[1]), other, want);
            checkOverLong(codec, b, a, enc.bytes(pair[1]), enc.bytes(pair[0]), other, -want);
            checked++;
        }

        // the general (EXT/INLINE) path: huge records equal but for their trailer, or for one length
        List<Rec> huge = p.huge;
        Encoded hugeEnc = standalone(codec, huge);
        for (int i = 0; i < huge.size(); i++) {
            for (int j = i + 1; j < huge.size(); j++) {
                int want = Integer.signum(huge.get(i).bik.compareTo(huge.get(j).bik));
                if (want != 0) {
                    byte[] a = hugeEnc.bytes(i);
                    byte[] b = hugeEnc.bytes(j);
                    for (Trail t : new Trail[] {Trail.ZEROS, Trail.ONES}) {
                        byte[] aPad = concat(a, trailing(t, 16, null, null));
                        byte[] bPad = concat(b, trailing(t, 16, null, null));
                        expect(codec, want, "l1 over-long by " + t, huge.get(i), huge.get(j), aPad, a.length, aPad.length, b, b.length, b.length);
                        expect(codec, want, "l2 over-long by " + t, huge.get(i), huge.get(j), a, a.length, a.length, bPad, b.length, bPad.length);
                    }
                    checked++;
                }
            }
        }
        assertTrue(checked > 10_000, "checked " + checked + " pairs");
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void overLongLengthDoesNotChangeEquality(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        Population p = population();
        List<Rec> recs = new ArrayList<>(p.handPicked);
        recs.addAll(p.families.subList(0, p.familyBounds.get(20)[0]));
        recs.addAll(p.huge.subList(0, 4));
        Encoded enc = standalone(codec, recs);
        Random rand = new Random(37);
        for (int i = 0; i < recs.size(); i++) {
            Rec a = recs.get(i);
            Rec b = a.copy();
            byte[] x = enc.bytes(i);
            byte[] y = serialize(codec, b.bik);
            byte[] other = enc.bytes(rand.nextInt(recs.size()));
            expect(codec, 0, "exact lengths", a, b, x, x.length, x.length, y, y.length, y.length);
            for (Trail t : Trail.values()) {
                byte[] xPad = concat(x, trailing(t, defaultTrailLength(t, other, y), other, y));
                byte[] yPad = concat(y, trailing(t, defaultTrailLength(t, other, x), other, x));
                Trail c = t.complement();
                byte[] yPadC = concat(y, trailing(c, defaultTrailLength(c, other, x), other, x));
                expect(codec, 0, "l1 over-long by " + t, a, b, xPad, x.length, xPad.length, y, y.length, y.length);
                expect(codec, 0, "l2 over-long by " + t, a, b, x, x.length, x.length, yPad, y.length, yPad.length);
                // MEMCMP takes no extent from the record: two equal records compared with both lengths past their ends compare the trailing bytes.
                // Documented as unsupported (MapReduce always passes exact key lengths); HEADER64 and LEGACY parse the record and are exact.
                if (layout != Layout.MEMCMP) {
                    expect(codec, 0, "both over-long by " + t + "/" + c, a, b, xPad, x.length, xPad.length, yPadC, y.length, yPadC.length);
                }
            }
        }
    }

    /**
     * The same table written inline on one side and by id on the other. A job never writes both (writer and reader share one dictionary), but a record written
     * before the job's codec was installed - every table inline - would meet records written after it: names must compare equal and the rest of the key decide,
     * so equal keys compare 0. Also checks that the reader reads the inline record back.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(value = Layout.class, names = {"HEADER64", "MEMCMP"})
    public void sameTableInlineAndByIdComparesByKey(Layout layout) throws IOException {
        List<String> names = Dict.ALL.names();
        BulkIngestKeyCodec reader = BulkIngestKeyCodec.create(layout, BulkIngestTableDictionary.of(names));
        Population p = population();
        List<Rec> recs = new ArrayList<>(p.handPicked);
        recs.addAll(p.families.subList(0, p.familyBounds.get(30)[0]));
        recs.addAll(p.huge);
        byte[][] byId = new byte[recs.size()][];
        for (int i = 0; i < recs.size(); i++) {
            byId[i] = serialize(reader, recs.get(i).bik);
        }
        long equalPairs = 0;
        long pairs = 0;
        for (String name : names) {
            List<String> without = new ArrayList<>(names);
            without.remove(name);
            BulkIngestKeyCodec writer = BulkIngestKeyCodec.create(layout, BulkIngestTableDictionary.of(without));
            byte[] table = utf8(name);
            for (int i = 0; i < recs.size(); i++) {
                Rec a = recs.get(i);
                if (!Arrays.equals(a.table, table)) {
                    continue;
                }
                byte[] inline = serialize(writer, a.bik);
                assertNotEquals(inline.length, byId[i].length, "expected " + a + " to be written inline by the writer and by id by the reader");

                BulkIngestKey read = new BulkIngestKey();
                DataInputBuffer in = new DataInputBuffer();
                in.reset(inline, inline.length);
                reader.read(read, in);
                assertEquals(0, read.compareTo(a.bik), "inline record read back by the reader");

                for (int j = 0; j < recs.size(); j++) {
                    Rec b = recs.get(j);
                    int want = Integer.signum(a.bik.compareTo(b.bik));
                    byte[] known = byId[j];
                    int got = Integer.signum(reader.compare(inline, 0, inline.length, known, 0, known.length));
                    int back = Integer.signum(reader.compare(known, 0, known.length, inline, 0, inline.length));
                    if (got != want || back != -want) {
                        fail(reader + ": inline vs by-id compare=" + got + " / reversed " + back + ", expected " + want + "\n  a (inline): " + a
                                        + "\n  b (by id): " + b);
                    }
                    pairs++;
                    if (want == 0) {
                        equalPairs++;
                    }
                }
            }
        }
        assertTrue(pairs > 100_000, "checked " + pairs + " pairs");
        assertTrue(equalPairs > 100, "checked " + equalPairs + " equal pairs");
    }

    /** the population itself: guards against a generator change that silently drops the cases the class documents */
    @Test
    public void populationCoversTheAdversarialCases() {
        Population p = population();
        List<Rec> all = p.all();
        Set<Integer> lengths = new HashSet<>();
        Set<Long> timestamps = new HashSet<>();
        boolean deleted = false;
        for (Rec r : all) {
            for (byte[] part : r.parts) {
                lengths.add(part.length);
            }
            timestamps.add(r.ts);
            deleted |= r.deleted;
        }
        for (int len : new int[] {0, 127, 128, 65535, 65536}) {
            assertTrue(lengths.contains(len), "component length " + len);
        }
        for (long ts : TIMESTAMPS) {
            assertTrue(timestamps.contains(ts), "timestamp " + ts);
        }
        assertTrue(deleted);
        // inline names that are prefixes of dictionary names, and the reverse, in every non-empty dictionary
        for (Dict d : new Dict[] {Dict.ALL, Dict.MISSING_SOME}) {
            Set<Text> known = new HashSet<>();
            for (String name : d.names()) {
                known.add(new Text(utf8(name)));
            }
            boolean inlinePrefixOfKnown = false;
            boolean knownPrefixOfInline = false;
            for (byte[] t1 : TABLES) {
                for (byte[] t2 : TABLES) {
                    if (t1 != t2 && isPrefix(t1, t2)) {
                        boolean known1 = known.contains(new Text(t1));
                        boolean known2 = known.contains(new Text(t2));
                        inlinePrefixOfKnown |= !known1 && known2;
                        knownPrefixOfInline |= known1 && !known2;
                    }
                }
            }
            assertTrue(inlinePrefixOfKnown, d + ": an inline name that is a prefix of a known one");
            assertTrue(knownPrefixOfInline, d + ": a known name that is a prefix of an inline one");
        }
    }
}
