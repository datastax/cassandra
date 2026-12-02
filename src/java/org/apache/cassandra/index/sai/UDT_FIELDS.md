# Restrictions on the fields of UDT and tuple columns

## 1. Summary

CQL `SELECT` statements can restrict a field of a user-defined type (UDT) or tuple column, at any nesting
depth, directly in the `WHERE` clause:

```
CREATE TYPE geo (lat double, lon double);
CREATE TYPE address (street text, city text, zip int, loc frozen<geo>, tags set<text>);
CREATE TYPE person (name text, age int, home frozen<address>);

CREATE TABLE users (
    id int PRIMARY KEY,
    addr frozen<address>,                    -- a frozen UDT
    p person,                                -- a non-frozen UDT
    t tuple<text, int, double>               -- a tuple
);

SELECT * FROM users WHERE addr.city = 'Rome' AND p.age > 40 ALLOW FILTERING;
SELECT * FROM users WHERE t.field2 IN (1, 2) ALLOW FILTERING;
SELECT * FROM users WHERE addr.loc.lat IS NOT NULL ALLOW FILTERING;
```

No index serves these restrictions: they are filtered, so they need `ALLOW FILTERING`. The examples of this
document use the schema above.

The goal is to give the applications that migrate from DSE Search a CQL form for their queries on the fields
of UDT and tuple columns.

## 2. Background

### 2.1 DSE Search

DSE Search maps a UDT or tuple column to a Solr field of type `TupleField` and every leaf to a field named by
its dotted path (`addr.city`, `p.home.loc.lat`); tuple components are `field1`, `field2`, ... Queries use
`solr_query` with the tuple parser: `{!tuple}addr.city:Rome`, ranges (`addr.zip:[0 TO 5]`), `addr.city:*` for
"has a value". CQL has no predicate on UDT fields in DSE.

### 2.2 Before this change

A whole frozen UDT or tuple column could be restricted as a literal (`=`, `IN`), a non-frozen UDT column not
at all, and there was no notion of a field in the `WHERE` grammar, in `RowFilter` or in the SAI query planner,
which groups expressions by column.

## 3. User-facing design

A field is restricted like a column, with `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `CONTAINS` and
`NOT CONTAINS` (on collection fields) and `IS NOT NULL`. Bind markers take the type of the field. The
restrictions on the fields of partition key, clustering and static columns are supported. Field restrictions
are accepted only in `SELECT`, not in `UPDATE`, `DELETE` or materialized views; `SELECT DISTINCT` refuses them
on clustering columns.

- The components of a tuple have no names in CQL: a path names them `field1`, `field2`, ... (1-based), the
  names DSE Search gives them, so the queries of an application migrating from DSE keep their paths. A number
  (`t.2`) is not an identifier, and a subscript (`t[2]`) is the syntax of the restrictions on the entries of
  a map (`m['k'] = v`). `fieldN` only resolves against a tuple, so it can't clash with a UDT field of that
  name.
- The values are compared as those of a column of the type of the field. `=` always compares the values.
- A field without a value (unset, null, or in a null column) satisfies no restriction, `!=` and `NOT IN`
  included, except `NOT CONTAINS`, as a null collection column does.
- `IS NOT NULL` selects the rows where the field has a value: present and not null in a frozen value, a live
  cell in a non-frozen UDT. An empty value is a value. `IS NULL` is not supported.
- `LIKE` and `:` are parsed on fields and refused: they need an index.
- The ranges whose lower bound is above the upper one select nothing, as on columns.
- A path can't cross a collection: `addrs.city` on a `list<frozen<address>>` is refused.

## 4. Architecture

### 4.1 `FieldPath`

`org.apache.cassandra.cql3.FieldPath` is an immutable list of steps from a column type to a field, each the
position of a UDT field or tuple component. It resolves a list of names against a column type, gives the type
of the field and its CQL specification (the receiver of bind markers), renders the CQL form, and reads the
value of the field in a row. Values are reached without copying: frozen UDTs and tuples are located by offsets
in the serialized value (a shorter value, written before an `ALTER TYPE ... ADD`, yields nulls for the missing
trailing fields); the first step of a non-frozen UDT reads the cell of the field.

Paths use positions, not names, so they are not affected by `ALTER TYPE ... RENAME`. The wire form (used by
`RowFilter`) is the step count, then per step a tag byte and the position; a path has at most 64 steps and
must match the receiver's column type.

### 4.2 CQL layer

- Grammar: an optional field path after the column name in the relations (`relationType`, `LIKE`, `IN` /
  `NOT IN`, `CONTAINS` / `NOT CONTAINS`, `IS NOT NULL`).
- `SingleColumnRelation` carries the field names next to `mapKey`; the receiver is the specification of the
  field.
- `SingleRestriction.fieldPath()` keys the restrictions: `RestrictionSet` merges AND-ed restrictions only
  when their paths are equal, so `addr.city = ? AND addr.zip = ?` coexist. A restriction on a field of a
  primary key column goes to the index/filtering restrictions, never to the key restrictions.
  `FieldIsNotNullRestriction` is the `IS NOT NULL` outside views.
- Index selection: `Index.supportsExpression(column, path, operator)` defaults to "no path and the column
  operator is supported", so the indexes on whole columns (SAI on a frozen UDT, legacy 2i, custom indexes)
  never claim a field expression. `IndexRegistry.getBestIndexFor` and `getAnalyzerFor` get path overloads,
  and `Index.isOnField` tells the indexes on a field for the error messages. No index implements them yet:
  they are the API an index on a field has to implement.

### 4.3 `RowFilter`

One new expression kind, `FIELD`: `FieldExpression(column, path, operator, value, analyzer)`, a
`SimpleExpression` on the value of a field, with a CQL form for logging and tracing. `IS NOT NULL` is a
`FIELD` expression with `IS_NOT` and an empty value. Wire: column, operator, path, value. Deserialization
refuses a path that doesn't match the type of the column and an operator the field doesn't support.

The empty-range detection of the filter keeps its bounds per column and field. `isMutableIntersection` counts
each field of a non-frozen UDT as a target of its own (different cells), with the fields nested in it, and
the fields of a frozen value as one target with their column.

### 4.4 SAI

A query that SAI serves through an index on another column may also restrict fields. Such a restriction is
an `Operation.RowFilterNode`: it doesn't restrict the keys, and its filter evaluates the `RowFilter`
expression itself on each row, as a query without index does.

## 5. Compatibility and upgrades

- No messaging version, SSTable format or SAI on-disk version change.
- Mixed versions: field restrictions are to be used only once every node has the feature. A `SELECT` with a
  field restriction that reaches a replica without the feature fails: the replica refuses the unknown
  `RowFilter` kind, and the client gets a read failure, never wrong results. Documented in `NEWS.txt`.
- cqlsh completes the field paths and the operators on fields in `SELECT`.

## 6. Limitations

- No index serves the restrictions on fields.
- `IS NULL` on fields (and columns).
- Map-entry restrictions on fields (`addr.m['k'] = 'v'`) and `CONTAINS KEY` on fields.
- `ORDER BY` and `GROUP BY` on fields.
- The fields of the elements of collections of UDTs or tuples.

## 7. Testing

- `FieldPathTest`: resolution, types, value extraction, wire form.
- `RowFilterTest`: wire round trips, refused expressions, evaluation.
- `SelectSingleColumnRelationTest` and `UdtFieldFilteringTest`: the restrictions in CQL, on frozen and
  non-frozen UDTs, tuples and nested fields, on key, static and regular columns, with the data in the
  memtables, flushed and compacted, alone and next to a restriction served by an SAI index.
- `FieldRestrictionsRandomizedTest`: random rows and random restrictions, checked against a model.
- `FieldRestrictionsDistributedTest` (in-JVM): filtering over replicas that disagree.
- cqlsh completion tests, offline and against a live node.
