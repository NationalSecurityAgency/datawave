package datawave.query.function.serializer;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Output;

import datawave.query.attributes.Document;

/**
 * Transform the Document into a Kryo-serialized version. Ordering of Attributes is <b>not</b> guaranteed across serialization.
 */
public class KryoDocumentSerializer extends DocumentSerializer {

    private final Kryo kryo = new Kryo();
    // Retain the buffer's peak capacity, as the previous byte-array stream did.
    private final Output output = new Output(4096, -1);

    public KryoDocumentSerializer() {
        this(false, false);
    }

    public KryoDocumentSerializer(boolean reducedResponse) {
        this(reducedResponse, false);
    }

    public KryoDocumentSerializer(boolean reducedResponse, boolean compress) {
        super(reducedResponse, compress);
    }

    @Override
    public byte[] serialize(Document doc) {
        output.clear();
        doc.write(kryo, output);
        // Each result owns its bytes so subsequent calls can safely reuse the buffer.
        return output.toBytes();
    }

}
