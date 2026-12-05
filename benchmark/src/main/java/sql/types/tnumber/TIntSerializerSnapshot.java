package sql.types.tnumber;

import types.TInt;

public class TIntSerializerSnapshot
        extends TNumberSerializerSnapshot<TInt> {

    public TIntSerializerSnapshot() {
        super(() -> TIntSerializer.INSTANCE);
    }
}