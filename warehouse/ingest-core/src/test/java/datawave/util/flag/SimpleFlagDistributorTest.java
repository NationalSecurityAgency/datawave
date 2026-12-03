package datawave.util.flag;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.Set;

import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.util.flag.config.FlagDataTypeConfig;
import datawave.util.flag.processor.SimpleFlagDistributor;
import datawave.util.flag.processor.SizeValidator;

public class SimpleFlagDistributorTest {

    private static final long BLOCK_SIZE = 128;
    private static final SizeValidator ANY_SIZE = (fc, files) -> true;

    private SimpleFlagDistributor distributor;

    @BeforeEach
    public void setup() {
        FlagDataTypeConfig fc = new FlagDataTypeConfig();
        fc.setMaxFlags(4);
        distributor = new SimpleFlagDistributor();
        distributor.setup(fc);
    }

    @Test
    public void testFilesWithinMaxFlags() {
        for (int i = 0; i < 6; i++) {
            distributor.addInputFile(inputFile("file" + i, i, 1));
        }

        assertEquals(4, distributor.next(ANY_SIZE).size());
        assertEquals(2, distributor.next(ANY_SIZE).size());
        assertFalse(distributor.hasNext(false));
    }

    @Test
    public void testFileLargerThanMaxFlagsIsFlaggedOnItsOwn() {
        // each file is estimated at 5 maps, which is more than maxFlags (4)
        InputFile first = inputFile("first", 1, 5);
        InputFile second = inputFile("second", 2, 5);
        distributor.addInputFile(first);
        distributor.addInputFile(second);
        for (int i = 0; i < 3; i++) {
            distributor.addInputFile(inputFile("small" + i, 3 + i, 1));
        }

        assertEquals(Collections.singleton(first), distributor.next(ANY_SIZE));
        assertEquals(Collections.singleton(second), distributor.next(ANY_SIZE));

        assertTrue(distributor.hasNext(false));
        assertEquals(3, distributor.next(ANY_SIZE).size());
        assertFalse(distributor.hasNext(false));
    }

    @Test
    public void testFileLargerThanMaxFlagsAfterSmallerFilesIsFlaggedNext() {
        InputFile small0 = inputFile("small0", 1, 1);
        InputFile small1 = inputFile("small1", 2, 1);
        // estimated at 5 maps, which is more than maxFlags (4)
        InputFile large = inputFile("large", 3, 5);
        distributor.addInputFile(small0);
        distributor.addInputFile(small1);
        distributor.addInputFile(large);
        // enough files stay queued after the first flag that the large file is not just taken with the rest
        for (int i = 0; i < 3; i++) {
            distributor.addInputFile(inputFile("later" + i, 4 + i, 1));
        }

        // the small files are flagged without the large file, which then gets a flag of its own
        assertEquals(Set.of(small0, small1), distributor.next(ANY_SIZE));
        assertEquals(Collections.singleton(large), distributor.next(ANY_SIZE));

        assertTrue(distributor.hasNext(false));
        assertEquals(3, distributor.next(ANY_SIZE).size());
        assertFalse(distributor.hasNext(false));
    }

    private static InputFile inputFile(String name, long timestamp, int maps) {
        return new InputFile("folder", new Path("/input/" + name), BLOCK_SIZE, BLOCK_SIZE * maps, timestamp, "/base");
    }
}
