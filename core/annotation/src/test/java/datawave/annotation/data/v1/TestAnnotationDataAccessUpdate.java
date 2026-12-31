package datawave.annotation.data.v1;

import static datawave.annotation.test.v1.AnnotationTestDataUtil.generateTestAnnotation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.Optional;
import java.util.Set;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.security.Authorizations;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import datawave.annotation.protobuf.v1.Annotation;
import datawave.annotation.util.v1.AnnotationUtils;

@ExtendWith(MockitoExtension.class)
class TestAnnotationDataAccessUpdate {

    @Mock
    private AccumuloClient client;

    @Mock
    private Scanner scanner;

    @Mock
    private BatchWriter writer;

    @Test
    void testUpdateWritesReferenceWithoutLookingUpTarget() throws Exception {
        Authorizations authorizations = new Authorizations("PUBLIC");
        AnnotationDataAccess dao = new AnnotationDataAccess(client, Set.of(authorizations), "truthmark", "truthmarkSource", new AccumuloAnnotationSerializer(),
                        new AccumuloAnnotationSourceSerializer());
        when(client.createScanner("truthmark", authorizations)).thenReturn(scanner);
        when(scanner.iterator()).thenReturn(Collections.emptyIterator());
        when(client.createBatchWriter("truthmark")).thenReturn(writer);

        Annotation annotation = generateTestAnnotation();
        String targetId = "target-in-annotation-table";
        Annotation expected = AnnotationUtils.injectAllHashes(AnnotationUtils.injectUpdateReference(annotation, targetId));

        Optional<Annotation> result = dao.updateAnnotation(targetId, annotation);

        assertThat(result).contains(expected);
        assertThat(expected.getAnnotationId()).isNotBlank().isNotEqualTo(targetId);
        assertThat(annotation.getMetadataMap()).doesNotContainKey(AnnotationUtils.UPDATE_REFERENCE);
        // Only the new annotation's id conflict check scans the table; the target is never read.
        verify(client).createScanner("truthmark", authorizations);
        verify(writer).addMutation(any(Mutation.class));
        verify(writer).close();
    }
}
