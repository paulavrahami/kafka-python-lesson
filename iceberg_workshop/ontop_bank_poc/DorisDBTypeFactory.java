package workshop.ontop;

import com.google.inject.assistedinject.Assisted;
import com.google.inject.assistedinject.AssistedInject;
import it.unibz.inf.ontop.model.type.DBTermType;
import it.unibz.inf.ontop.model.type.RDFDatatype;
import it.unibz.inf.ontop.model.type.TermType;
import it.unibz.inf.ontop.model.type.TermTypeAncestry;
import it.unibz.inf.ontop.model.type.TypeFactory;
import it.unibz.inf.ontop.model.type.impl.MySQLDBTypeFactory;
import it.unibz.inf.ontop.model.type.impl.StringDBTermType;

/**
 * Narrow Ontop 5.5.0 adapter for Doris's string CAST syntax.
 *
 * MySQLDBTypeFactory uses "CHAR CHARACTER SET utf8" for its default TEXT cast;
 * Doris 4.1.5 rejects CHARACTER in that position. Only the default string cast
 * target changes to STRING. JDBC metadata, quoted identifiers, source-column
 * types, numeric/date behavior, serializers and function symbols stay MySQL.
 *
 * Enable only in the explicitly named experiment mode with:
 * it.unibz.inf.ontop.model.type.DBTypeFactory=workshop.ontop.DorisDBTypeFactory
 *
 * This is a workshop adapter, not an upstream-supported Doris dialect. Other
 * MySQL-specific SQL expressions can still require separate compatibility work.
 */
public final class DorisDBTypeFactory extends MySQLDBTypeFactory {
    private final DBTermType dorisStringType;

    @AssistedInject
    public DorisDBTypeFactory(@Assisted TermType rootTermType,
                              @Assisted TypeFactory typeFactory) {
        super(rootTermType, typeFactory);
        dorisStringType = new DorisStringDBTermType(rootTermType.getAncestry(),
                typeFactory.getXsdStringDatatype());
    }

    @Override
    public DBTermType getDBStringType() {
        return dorisStringType;
    }

    // StringDBTermType's constructors are protected in Ontop 5.5.0. A subclass
    // permits reuse of all its string/RDF equality and escaping semantics.
    private static final class DorisStringDBTermType extends StringDBTermType {
        private DorisStringDBTermType(TermTypeAncestry ancestry, RDFDatatype xsdString) {
            super("TEXT", "STRING", ancestry, xsdString);
        }
    }
}
