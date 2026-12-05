package sql.types.tnumber;

import types.TFloat;

public class TFloatSerializerSnapshot
        extends TNumberSerializerSnapshot<TFloat> {

    public TFloatSerializerSnapshot() {
        super(() -> TFloatSerializer.INSTANCE);
    }
}