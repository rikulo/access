library dbtool_test;

import "package:access/dbtool.dart";
import "package:test/test.dart";

void main() {
  String sqlOf(SqlType type)
  => type is ReferenceType ? type.toSqlStringBy(true): type.toSqlString();

  test('OID columns are collate "C" whatever the constraint', () {
    expect(sqlOf(Oid()), 'text collate "C" not null primary key');
    expect(sqlOf(Id()), 'text collate "C" not null');
    expect(sqlOf(Reference("T")), 'text collate "C" not null');
    expect(sqlOf(Reference("T", constraint: nullable)),
        'text collate "C" null');
    expect(sqlOf(UnboundReference(constraint: nullable)),
        'text collate "C" null');
    expect(sqlOf(OidArray()), 'text[] collate "C" not null');
  });

  test('a given collation is kept, not doubled', () {
    expect(sqlOf(Reference("T", constraint: notNullCollateC)),
        'text collate "C" not null');
    expect(sqlOf(UnboundReference(constraint: 'not null COLLATE "en_US"')),
        'text not null COLLATE "en_US"');
  });
}
