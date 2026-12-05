package sql.udf.tnumber;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.TypeInference;
import types.TFloat;
import types.TInt;
import types.TNumber;

import javax.naming.OperationNotSupportedException;

public class TNumberAdd extends ScalarFunction {

    // tint + integer → tint
    public TNumber eval(TNumber t, Integer i) throws Exception {
        if (t == null || i == null) return null;
        if (!(t instanceof TInt tint)) throw new OperationNotSupportedException("Operand not supported");
        return (TNumber) tint.tAdd(i);
    }

    // tfloat + float → tfloat
    public TNumber eval(TNumber t, Float f) throws Exception {
        if (t == null || f == null) return null;
        if (!(t instanceof TFloat tfloat)) throw new OperationNotSupportedException("Operand not supported");
        return (TNumber) tfloat.tAdd(f);
    }

    // tint + tint → tint  /  tfloat + tfloat → tfloat
    public TNumber eval(TNumber t, TNumber t2) throws Exception {
        return t == null || t2 == null ? null : (TNumber) t.tAdd(t2);
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(InputTypeStrategies.or(
                        // tint + integer
                        InputTypeStrategies.sequence(
                                InputTypeStrategies.explicit(TNumberTypeInferenceSupport.TINT_TYPE),
                                InputTypeStrategies.explicit(DataTypes.INT())
                        ),
                        // tfloat + float
                        InputTypeStrategies.sequence(
                                InputTypeStrategies.explicit(TNumberTypeInferenceSupport.TFLOAT_TYPE),
                                InputTypeStrategies.explicit(DataTypes.FLOAT())
                        ),
                        // tint + tint
                        InputTypeStrategies.sequence(
                                InputTypeStrategies.explicit(TNumberTypeInferenceSupport.TINT_TYPE),
                                InputTypeStrategies.explicit(TNumberTypeInferenceSupport.TINT_TYPE)
                        ),
                        // tfloat + tfloat
                        InputTypeStrategies.sequence(
                                InputTypeStrategies.explicit(TNumberTypeInferenceSupport.TFLOAT_TYPE),
                                InputTypeStrategies.explicit(TNumberTypeInferenceSupport.TFLOAT_TYPE)
                        )
                ))
                .outputTypeStrategy(callContext -> {
                    if (callContext.getArgumentDataTypes().get(0)
                            .equals(TNumberTypeInferenceSupport.TINT_TYPE)) {
                        return java.util.Optional.of(TNumberTypeInferenceSupport.TINT_TYPE);
                    }
                    return java.util.Optional.of(TNumberTypeInferenceSupport.TFLOAT_TYPE);
                })
                .build();
    }
}