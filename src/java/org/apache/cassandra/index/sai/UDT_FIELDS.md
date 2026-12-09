# SAI indexes on the fields of UDT and tuple columns

## 1. Summary

SAI can index one field of a user-defined type (UDT) or tuple column, at any nesting depth, including the
fields of the elements of lists and sets of UDTs or tuples, and CQL `SELECT` statements can restrict
those fields directly in the `WHERE` clause:

```
CREATE TYPE geo (lat double, lon double);
CREATE TYPE address (street text, city text, zip int, loc frozen<geo>, tags set<text>);
CREATE TYPE fullname (first text, last text);
CREATE TYPE person (name text, age int, home frozen<address>, names frozen<list<frozen<fullname>>>);

CREATE TABLE users (
    id int PRIMARY KEY,
    addr frozen<address>,                    -- a frozen UDT
    p person,                                -- a non-frozen UDT
    t tuple<text, int, double>,              -- a tuple
    addrs list<frozen<address>>,             -- a list of UDTs
    ts list<frozen<tuple<text, int>>>        -- a list of tuples
);

CREATE INDEX ON users (addr.city) USING 'sai';
CREATE INDEX ON users (p.age) USING 'sai';
CREATE INDEX ON users (addrs.zip) USING 'sai';
SELECT * FROM users WHERE addr.city = 'Rome' AND p.age > 40;
SELECT * FROM users WHERE addrs CONTAINS (zip >= 150);                    -- some element
SELECT * FROM users WHERE addrs CONTAINS (city = 'Rome' AND zip = 100);   -- the same element
SELECT * FROM users WHERE t.field2 IN (1, 2) ALLOW FILTERING;
SELECT * FROM users WHERE addr.loc.lat IS NOT NULL ALLOW FILTERING;
```

The goal is to give the applications that migrate from DSE Search a CQL form for their queries on the fields
of UDT and tuple columns, and indexes to serve them.

Design principles:

1. **One ordinary SAI index per field.** An index on `addr.city` is an SAI index whose terms are the values
   of that field: it has its own name, options, analyzer, memtable index and on-disk components, with the
   same formats as an index on a column. There is no SSTable or SAI on-disk format change; the `RowFilter`
   wire format gets two new expression kinds (4.4), without a messaging version change.
2. **The results don't depend on the indexes.** Every operator but `:` compares the values of the field, with
   an index, with `ALLOW FILTERING` or both, and the coordinator can re-apply it when it reconciles the
   replicas. The exceptions are the values an index doesn't hold (6).
3. **Collections are visible, not hidden.** The fields of the elements of a collection are restricted in a
   group on the collection, `addrs CONTAINS (...)`, which means "some element satisfies the conditions"; a path
   through a collection (`addrs.city`) is an index target, not a restriction.

The examples of this document use the schema above. The user documentation is
`doc/modules/cassandra/pages/developing/cql/indexing/sai/udt-tuple-fields.adoc`.

## 2. Background

### 2.1 DSE Search

DSE Search maps a UDT or tuple column to a Solr field of type `TupleField` and every leaf to a field named by
its dotted path (`addr.city`, `p.home.loc.lat`); tuple components are `field1`, `field2`, ... Queries use
`solr_query` with the tuple parser: `{!tuple}addr.city:Rome`, ranges (`addr.zip:[0 TO 5]`), `addr.city:*` for
"has a value". CQL has no predicate on UDT fields in DSE.

### 2.2 Before this change

A whole frozen UDT or tuple column could be restricted, and indexed by SAI, as a literal (`=`, `IN`), a
non-frozen UDT column not at all, and there was no notion of a field in index targets, in the `WHERE` grammar,
in `RowFilter` or in the SAI query planner, which groups expressions by column.

## 3. User-facing design

### 3.1 Index targets

The target is the column name followed by the path to the field:

| target | meaning | a query it serves |
|---|---|---|
| `addr.city`, `p.age` | a field of a frozen or non-frozen UDT | `WHERE addr.city = 'Rome'`, `WHERE p.age > 40` |
| `p.home.loc.lat` | a nested field, any depth | `WHERE p.home.loc.lat >= 1.0` |
| `t.field2` | a tuple component | `WHERE t.field2 IN (1, 2)` |
| `addrs.city`, `values(addrs).city` | a field of the elements of a list or set (the same index) | `WHERE addrs CONTAINS (city = 'Rome')` (some element is in Rome) |
| `addr.tags` | a collection field: its values | `WHERE addr.tags CONTAINS 'y'` |
| `full(addr.tags)` | a frozen collection field as a whole | `WHERE addr.tags = {'x', 'y'}` |

- A path crosses the elements of one list or set: `addrs.city` is the `city` of every element of `addrs`.
  Nested collections are refused: a path can't cross a second collection (a list of UDTs that hold a list of
  UDTs, a `list<frozen<list<frozen<address>>>>`).
- Maps are refused: a path can't end with a field of map type (`addr.m`) nor cross a map of UDTs or tuples
  (`m.city`), and `CONTAINS (...)` isn't supported on maps. DSE Search refuses maps of UDTs too.
- `keys()` and `entries()` on a field are refused, as are the fields of vector or `duration` type and the
  field targets with any index class other than SAI.
- The index definition stores its target in the `target` option, as the indexes on columns do, in a canonical
  CQL form: the field names (quoted when they need it), `values()` only around a collection field indexed by
  its values (`values(addrs).city` is stored as `addrs.city`), and `full()`. `DESCRIBE` shows that form, and its statement recreates the same index. The names are
  resolved to the positions of the fields when the target is parsed (at `CREATE INDEX` and every time the
  schema is loaded); the index, the row filter and the messages between nodes only use the positions.
- Default index name: `<table>_<column>_<fields>_idx` (`users_addr_city_idx`).
- The usual SAI options apply to the type of the field. Analyzers are refused on collection fields,
  `index_analyzer` and `query_analyzer` on the fields inside collections, and
  `equals_behaviour_when_analyzed` on every field index (4.6).
- `ALTER TYPE ... ADD` needs nothing: positions are stable, and the values written before the change have no
  value for the new field. `ALTER TYPE ... RENAME` of a field on the path of an index target is refused: drop
  the index first.
- There is no "index all fields" shorthand: each field has its own index, with its own cost, counted by the
  `sai_indexes_per_table` guardrails.

### 3.2 Restrictions on fields

A field is restricted like a column, with `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `LIKE`, `:` (with
an analyzer), `CONTAINS` and `NOT CONTAINS` (on collection fields) and `IS NOT NULL`. Bind markers take the
type of the field. The restrictions on the fields of partition key, clustering and static columns are supported. Field restrictions
are accepted only in `SELECT`, not in `UPDATE`, `DELETE` or materialized views; `SELECT DISTINCT` refuses them
on clustering columns.

- The components of a tuple have no names in CQL: a path names them `field1`, `field2`, ... (1-based), the
  names DSE Search gives them, so the queries of an application migrating from DSE keep their paths. A number
  (`t.2`) is not an identifier, and a subscript (`t[2]`) is the syntax of the restrictions on the entries of
  a map (`m['k'] = v`). `fieldN` only resolves against a tuple, so it can't clash with a UDT field of that
  name.
- The values are compared as those of a column of the type of the field. `=` always compares the values:
  unlike on columns, it is never turned into `:` by an index with an analyzer.
- An index without an analyzer serves `=`, `IN`, `!=`, `NOT IN`, the ranges, `LIKE`, `IS NOT NULL` and, on
  the values of a collection field, `CONTAINS` and `NOT CONTAINS`. An index with an analyzer serves `:` only
  (and `IS NOT NULL`, see 4.6). A field can have one of each.
- A restriction that no index serves needs `ALLOW FILTERING` and gives the same rows as the index would. The
  error names the fields without index.
- A field without a value (unset, null, or in a null column) satisfies no restriction, `!=` and `NOT IN`
  included, except `NOT CONTAINS`, as a null collection column does.
- `IS NOT NULL` selects the rows where the field has a value: present and not null in a frozen value, a live
  cell in a non-frozen UDT. An empty value is a value. `IS NULL` is not supported.
- `LIKE` and `:` need an index on the field.
- The ranges whose lower bound is above the upper one select nothing, as on columns.

### 3.3 Fields inside collections

A path through a collection is not accepted as a restriction: `addrs.city = 'Rome'` is refused, with a
message that gives the group form. `CONTAINS` keeps operating on the collection, and the fields of its
elements are named inside the parentheses (3.4). Internally the conditions of a group are still expressions
on the absolute path (`addrs.city`), which is how the indexes are found; on such a path a positive expression
is satisfied when **some** element satisfies it, and a negation (`!=`, `NOT IN`, `NOT CONTAINS`) when **no**
element does, so it includes the rows without elements. The only expressions on a path through a collection
that reach the replicas outside a group are the negations of 3.4.

### 3.4 The fields of the elements: `CONTAINS (...)`

```
INSERT INTO users (id, addrs) VALUES (1, [{city: 'Rome', zip: 200}, {city: 'Milan', zip: 100}]);
INSERT INTO users (id, addrs) VALUES (2, [{city: 'Rome', zip: 100}]);

-- some element in Rome, some element with zip 100: rows 1 and 2
SELECT id FROM users WHERE addrs CONTAINS (city = 'Rome') AND addrs CONTAINS (zip = 100);
-- one element in Rome with zip 100: row 2
SELECT id FROM users WHERE addrs CONTAINS (city = 'Rome' AND zip = 100);

SELECT id FROM users WHERE addrs CONTAINS (city = 'Rome' AND (zip >= 150 OR loc.lat < 2) AND zip != 100);
SELECT id FROM users WHERE addrs NOT CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING;
-- a collection inside a UDT
SELECT id FROM users WHERE p.names CONTAINS (first = 'Bilbo' AND last = 'Baggins');
-- a list of tuples
SELECT id FROM users WHERE ts CONTAINS (field1 = 'foo' AND field2 = 2);
```

- `CONTAINS (...)` is satisfied by the rows where some element satisfies the whole group;
  `NOT CONTAINS (...)` by the rows where no element does.
- The names inside the group are relative to the element, at any depth, so conditions on different
  nesting levels combine (DSE can't). The group accepts the operators of 3.2 with `AND`, `OR` and
  parentheses; groups can't be nested. There is no new keyword: the parser tries the group before the term,
  and a term in parentheses (a tuple literal, a type cast) is never a WHERE expression.
- The collection of a group must have UDTs or tuples as elements, and is reached through UDTs and tuples
  only (`p.names CONTAINS (...)`); the paths inside the group don't cross another collection. A collection
  field of the element is restricted as a whole (`addrs CONTAINS (tags CONTAINS 'x')`).
- Inside an element, an unset field satisfies no condition, `!=` included (DSE's `NOT zip:100` matches the
  elements without `zip`; see 6).
- A `NOT IN` with an empty list restricts nothing, as outside the groups: a group left without conditions is
  satisfied by any element.
- Groups are independent from each other and from the restrictions outside them: two groups on one
  collection may be satisfied by different elements, as `c CONTAINS a AND c CONTAINS b` and DSE's separate
  `q` / `fq` clauses. The two bounds of a range on one element go in the same group.
- A group needs no `ALLOW FILTERING` when an index serves one positive condition of its top-level `AND`
  (or all the conditions of an `OR`). `NOT CONTAINS (...)` needs `ALLOW FILTERING`, except a group with a
  single `=`, `IN` or `CONTAINS`: it is the negation of that relation on the absolute path ("no element
  matches"), which the index on the field serves.

Alternatives considered for the syntax: implicit paths through the collection (`addrs.city = 'Rome'`),
rejected in the discussion of CASSANDRA-21928 because they make a projection of the collection look like a
column, and with implicit grouping as in DSE (AND-ed conditions on one collection mean the same element)
independent conditions can't be written; a partial literal `addrs CONTAINS {city: 'Rome', zip: 100}`,
rejected because that literal means equality with a whole element today and can't express ranges or `OR`;
`ANY addrs SATISFIES (...)` (N1QL), two new keywords for the same power; a keyword after `CONTAINS`
(`CONTAINS ELEMENT (...)`), not needed since no term is a WHERE expression.

## 4. Architecture

### 4.1 `FieldPath`

`org.apache.cassandra.cql3.FieldPath` is an immutable list of steps from a column type to a field:
`Field(position)` (a UDT field or tuple component) and `Elements` (the elements of a list or set, inserted
implicitly when a step crosses a collection of UDTs or tuples). It resolves a list
of names against a column type, gives the type of the field and its CQL specification (the receiver of bind
markers), renders the CQL form, and visits the values of the path in a row or in a serialized value:
`collectValues` (all the values) and `anyValue` (stop at the first value deciding a predicate). Non-frozen
collections iterate their cells; frozen collections are walked in their serialized form. Values are reached without copying: frozen UDTs and tuples are located by offsets
in the serialized value (a shorter value, written before an `ALTER TYPE ... ADD`, yields nulls for the missing
trailing fields); the first step of a non-frozen UDT reads the cell of the field.

Paths use positions, not names, so they are not affected by `ALTER TYPE ... RENAME`. The wire form (used by
`RowFilter`) is the step count, then per step a tag byte and the position; a path has at most 64 steps and
must match the receiver's column type.

### 4.2 Index definition and build

`IndexContext` gets a `FieldPath` (null for the existing indexes) and uses the type of the field as its
validator, so the term encoding, comparators, analyzers, memtable index, SSTable writers and readers are those
of an index on a column of that type. The value extraction walks the path; an index on the values of a
collection field has several terms per row, as an index on a collection column. A null or unset field produces
no term; an empty string is a term, as on columns.

Writes to non-frozen UDTs go through the memtable update path with the reconciled row, so `UPDATE ... SET
p.age = 41` re-extracts the field from the merged cells. Each SSTable indexes the cells it holds; stale terms
in older SSTables are removed by the usual post-filter on the merged row.

`TargetParser` returns the column, the index type and the path; `CreateIndexStatement` applies the existing
validations to the field (duration, `full()` only on a frozen collection); `StorageAttachedIndex.validateOptions`
validates the options and the analyzer against the type of the field and checks duplicates on the (column,
type, path) triple. `Index.isOnFieldOf` lets `ALTER TYPE ... RENAME` find the indexes on a field. The SAI
system views `system_views.indexes` and `system_views.sai_column_indexes` expose the path (`field_path`) and
the canonical `target` next to the unchanged `column_name`.

### 4.3 CQL layer

- Grammar: an optional field path after the column name in the index target and in the relations (`relationType`, `LIKE`, `IN` /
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
  and `Index.isOnField` tells the indexes on a field for the error messages. SAI matches the path exactly.

### 4.4 `RowFilter`

Two new expression kinds, each with a CQL form for logging and tracing:

- `FIELD`: `FieldExpression(column, path, operator, value, analyzer)`, a `SimpleExpression` on the values of
  a path (one for a single field, "some" or "none" for a path through collections). `IS NOT NULL` is a
  `FIELD` expression with `IS_NOT` and an empty value. Wire: column, operator, path, value. Deserialization
  refuses a path that doesn't match the type of the column and an operator the field doesn't support.
- `ELEMENT_MATCH`: `ElementMatchExpression(column, prefix, negated, FilterElement)`, whose conditions are
  `FieldExpression`s with paths *relative* to the element type, evaluated on each element as a single-cell
  value; `anyValue` stops at the first matching element. Wire: column, operator (`CONTAINS` or
  `NOT_CONTAINS`), prefix, then the `FilterElement` (so the `AND` / `OR` nesting is that of the `WHERE`
  clause). Deserialization refuses a prefix that doesn't reach a collection of UDTs or tuples, conditions on
  other columns or of other kinds, and relative paths that don't match the element type.

The empty-range detection of the filter keeps its bounds per column and field. `isMutableIntersection` counts
each field of a non-frozen UDT as a target of its own (different cells), with the fields nested in it, each
expression on a field inside a non-frozen collection as a target of its own, and the fields of a frozen value
as one target with their column. The empty-range detection skips the paths through collections.

The filtering without index, the SAI post-filter and the coordinator's replica filtering protection all
evaluate these expressions with the same code: the results of an index-served query are those of the same
query with `ALLOW FILTERING` on a table without indexes (the "twin table" oracle of the tests).

### 4.5 SAI query planning and execution

- A restriction on a field that no index serves (no index on the field, or an index that doesn't support the
  operator) is an `Operation.RowFilterNode`: it doesn't restrict the keys, and its filter evaluates the
  `RowFilter` expression itself on each row, as a query without index does.
- For the restrictions served by an index, `Operation.analyzeGroup` groups and merges expressions by
  `(column, path)`, so the bounds on two fields of a column are never combined; `plan/Expression` compares
  the path; `FilterTree` evaluates each expression with its own `IndexContext`, which extracts its own field.
- A field behaves as a column: ranges merge into one expression, `!=` becomes exclusions of the previous
  expression of the same context.
- `IS NOT NULL` is a `RANGE` without bounds (all the terms, whatever their order and type), post-filtered as
  "has a value". It is merged into the previous expression of the field when there is one.
- A path through collections never merges bounds (each bound is an index scan, intersected): a merged range
  would require one element inside both bounds and return fewer rows than the filtering. The only merge is
  that of the AND-ed `!=` of a `NOT IN`.
- `!=` / `NOT IN` on a path through collections means "no element equals", which the two-half-ranges plan of
  the columns can't express (it misses the rows without values). It is served as `NOT CONTAINS` is: all the
  keys of a source minus the keys with an equal term, then the post-filter, by indexes without analyzer. The
  subtraction is unsafe when an index holds a term the live row no longer has; the guards are those of
  `NOT CONTAINS` on collection columns (a separate patch): a source that may have expired terms doesn't
  subtract its keys, and a deletion that may shadow terms disables the subtraction, which falls back to a scan
  plus post-filter.
- `CONTAINS (...)`: the planner turns a group into the AND / OR of its *positive* conditions on the
  absolute paths (`candidates()`), each "some element", a superset of the rows satisfying the group; negative
  conditions are left out of an `AND`, and an `OR` with a negative condition has no candidates. The group is
  an `Operation.ElementNode` whose plan is that of the candidates and whose filter, `FilterTree.ElementFilter`,
  evaluates the `ElementMatchExpression` itself on each candidate row. No change to the postings format: the
  alternative, element ordinals in the postings with a positional intersection, needs a new on-disk version
  to save some false-positive reads; the query trace reports the rows the group rejected.
  `NOT CONTAINS (...)` has no candidates (subtracting a superset would drop rows): it is a filter over the
  other restrictions or a full scan with `ALLOW FILTERING`, except the groups with a single `=`, `IN` or
  `CONTAINS`, which the CQL layer rewrites to the `!=`, `NOT IN` or `NOT CONTAINS` on the path.

### 4.6 Analyzers

- An index with an analyzer on a field (any of `case_sensitive: false`, `normalize`, `ascii`, `index_analyzer`,
  `query_analyzer`) serves `:` only (`IndexContext.supports`). `=`, `IN`, ranges, `!=`, `NOT IN` and `LIKE`
  compare the values of the field: they are served by an index without analyzer on the field, or filtered.
  So the option `equals_behaviour_when_analyzed` has no meaning on a field index and is refused, and a field
  with an analyzed and a raw index is never ambiguous.
- The reason: on columns, `=` served by an analyzed index gives the analyzed result, and the same `=` filtered
  the raw one. A field index is new, so it doesn't have to keep that behaviour.
- Analyzers are refused on collection fields (`addr.tags`, `full(addr.tags)`).
- `index_analyzer` and `query_analyzer` are refused on the fields inside collections: SAI would match each
  token of the operand of a `:` in some element, possibly a different one per token, while the filter requires
  all the tokens in one element, so the results would depend on the consistency level. The normalizing
  options analyze each element value, consistently on both paths.
- `IS NOT NULL` is served by the field indexes without `index_analyzer` or `query_analyzer`: the normalizing
  options index every value, the empty string included, while a tokenizer may produce no token for a value.
  It is not served by an index on the values of a collection field (an empty collection has no term). On text
  fields it relies on the fix, in a separate patch, that indexes the empty strings written by updates to rows
  in the memtable.

## 5. Compatibility and upgrades

- No messaging version, SSTable format or SAI on-disk version change, and no version gate on `CREATE INDEX`.
  A field index is written with the SAI version of its SSTable, as any index; its files are ordinary literal
  or numeric index files whose meaning comes from the index definition.
- Mixed versions: field indexes and field restrictions are to be used only once every node has the feature,
  by design; nothing enforces it. A field index created earlier makes the nodes without the feature fail to
  load it ("Unable to parse targets for index ..."), until they are upgraded or the index is dropped. A
  `SELECT` with a field restriction that reaches a replica without the feature fails: the replica refuses the
  unknown `RowFilter` kind, and the client gets a read failure, never wrong results. Before downgrading, drop
  the field indexes. Documented in `NEWS.txt`.
- An index on a whole frozen UDT or tuple column keeps serving `=` on whole values; it can coexist with field
  indexes on the same column.
- cqlsh completes the field paths and the operators on fields in `SELECT`, the field targets in
  `CREATE INDEX`, and the `CONTAINS (...)` groups.

## 6. Limitations

- A value whose term exceeds the maximum term size of the index (8 KiB by default; for an analyzed index, the
  size of the analyzed value) is not indexed, as on columns: the write logs a warning, and the queries served
  by the index, `IS NOT NULL` included, miss the row, while `ALLOW FILTERING` without index returns it.
- An empty value of a type other than the strings (an `int` from `blobAsInt(0x)`) is not indexed: `IS NOT
  NULL` served by the index misses the row, while the filter returns it.
- Maps: the fields of map type (`addr.m`), the fields of the keys or values of a map of UDTs or tuples
  (`m.city`) and `CONTAINS (...)` on a map.
- Analyzers on collection fields; vector and `duration` fields.
- `ORDER BY` (including ANN and BM25) on fields.
- `IS NULL` on fields (and columns).
- `GROUP BY` on fields.
- Nested collections: nested groups (`a CONTAINS (b CONTAINS (...))`) and paths through more than one
  collection, also as index targets. Returning the matching elements rather than whole rows.
- Inside a group, an unset field doesn't satisfy `!=` (DSE's `NOT f:v` does); `addrs CONTAINS
  (x != 23)` is the DSE form, `addrs NOT CONTAINS (x = 23)` is "no element equals". On collections,
  `NOT CONTAINS (f IS NOT NULL)` gives "no element has the field".
- As the indexes on collection columns, an index on a field inside a non-frozen collection loses a value that
  two elements of a row have when one of the two is removed or overwritten while the row is in the memtable:
  the queries served by the index miss the row, the filtering returns it. It is a problem of the write path
  of the collection indexes, to be fixed there.
- The negations on non-frozen collections (`NOT CONTAINS`, `NOT CONTAINS (...)`) are
  evaluated by each replica on its own data: when the replicas hold different elements of a row, a row that
  matches once reconciled can be rejected by every replica, as for `NOT CONTAINS` on collection columns.

## 7. Testing

- `FieldPathTest`: resolution, types, value extraction, wire form.
- `RowFilterTest`: wire round trips, refused expressions, evaluation. `OperationTest` and `ExpressionTest`:
  the planning of the expressions on fields.
- `UdtFieldIndexDDLTest`: accepted and refused targets and options, naming, `DESCRIBE`, `ALTER TYPE`, builds
  after flush and compaction.
- `UdtCollectionFieldQueryTest` and `UdtElementMatchQueryTest`: the fields inside lists and sets, and
  the groups. `DseSearchUdtCompatibilityTest`: the scenarios of DSE's own UDT and tuple search tests and the
  behaviour recorded on a DSE 6.9 node, each CQL query annotated with its `solr_query`.
- `UdtFieldQueryTest`, `UdtFieldIsNotNullTest`, `UdtFieldFilteringTest`, `SelectSingleColumnRelationTest`: the
  restrictions in CQL, on frozen and non-frozen UDTs, tuples and nested fields, on key, static and regular
  columns, with the data in the memtables, flushed and compacted, with and without indexes. Every query runs
  on the indexed table and, with `ALLOW FILTERING`, on a copy without indexes: the results must be equal.
- `FieldRestrictionsRandomizedTest`: random rows and random restrictions, checked against a model.
  `UdtFieldIndexRandomizedTest`: the same with indexes on a random subset of the fields, on several on-disk
  versions of SAI and on SSTables of two versions.
- `IndexesSystemViewTest`: the path and the target in the virtual tables.
- `FieldRestrictionsDistributedTest` and `UdtFieldIndexDistributedTest` (in-JVM, 3 nodes): QUORUM and ALL from
  every coordinator, replica filtering protection with newer values on some replicas, paging.
- cqlsh completion tests, offline and against a live node.
