/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db.rows;

import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import com.google.common.collect.Iterables;

import org.apache.cassandra.db.marshal.ValueAccessor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Digest;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.redaction.Redaction;

/**
 * Base abstract class for {@code Row} implementations.
 *
 * Unless you have a very good reason not to, every row implementation
 * should probably extend this class.
 */
public abstract class AbstractRow implements Row
{
    public Unfiltered.Kind kind()
    {
        return Unfiltered.Kind.ROW;
    }

    @Override
    public boolean hasLiveData(long nowInSec, boolean enforceStrictLiveness)
    {
        if (primaryKeyLivenessInfo().isLive(nowInSec))
            return true;
        else if (enforceStrictLiveness)
            return false;
        return Iterables.any(cells(), cell -> cell.isLive(nowInSec));
    }

    public boolean isStatic()
    {
        return clustering() == Clustering.STATIC_CLUSTERING;
    }

    public void digest(Digest digest)
    {
        digest.updateWithByte(kind().ordinal());
        clustering().digest(digest);

        deletion().digest(digest);
        primaryKeyLivenessInfo().digest(digest);

        apply(ColumnData::digest, digest);
    }

    private <V> void validateClustering(TableMetadata metadata, Clustering<V> clustering)
    {
        ValueAccessor<V> accessor = clustering.accessor();
        for (int i = 0; i < clustering.size(); i++)
        {
            V value = clustering.get(i);
            if (value != null)
            {
                try
                {
                    metadata.comparator.subtype(i).validate(value, accessor);
                }
                catch (Exception e)
                {
                    throw new MarshalException("comparator #" + i + " '" + metadata.comparator.subtype(i) + "' in '" + metadata + "' didn't validate", e);
                }
            }
        }
    }

    public void validateData(TableMetadata metadata)
    {
        validateClustering(metadata, clustering());

        primaryKeyLivenessInfo().validate();
        if (deletion().time().localDeletionTime() < 0)
            throw new MarshalException("A local deletion time should not be negative in '" + metadata + "'");

        apply(cd -> cd.validate());
    }

    public boolean hasInvalidDeletions()
    {
        if (primaryKeyLivenessInfo().isExpiring() && (primaryKeyLivenessInfo().ttl() < 0 || primaryKeyLivenessInfo().localExpirationTime() < 0))
            return true;
        if (!deletion().time().validate())
            return true;
        for (ColumnData cd : this)
            if (cd.hasInvalidDeletions())
                return true;
        return false;
    }

    public String toString()
    {
        return Iterables.toString(this);
    }

    @Override
    public String toString(TableMetadata metadata, boolean includeClusterKeys, boolean fullDetails, Redaction redaction)
    {
        StringBuilder sb = new StringBuilder();
        sb.append("Row");
        if (fullDetails)
            appendLivenessInfo(sb);
        sb.append(": ");
        if (includeClusterKeys)
            sb.append(clustering().toString(metadata, redaction));
        else
            sb.append(clustering().toCQLString(metadata, redaction));
        sb.append(" | ");
        boolean isFirst = true;
        for (ColumnData cd : this)
        {
            if (isFirst) isFirst = false; else sb.append(", ");
            if (fullDetails)
                appendFullDetailsColumn(sb, cd, redaction);
            else
                appendCompactColumn(sb, cd, redaction);
        }
        return sb.toString();
    }

    private void appendLivenessInfo(StringBuilder sb)
    {
        sb.append("[info=").append(primaryKeyLivenessInfo());
        if (!deletion().isLive())
            sb.append(" del=").append(deletion());
        sb.append(" ]");
    }

    private void appendFullDetailsColumn(StringBuilder sb, ColumnData cd, Redaction redaction)
    {
        if (cd.column().isSimple())
        {
            sb.append(((Cell<?>) cd).toString(redaction));
        }
        else
        {
            ComplexColumnData complexData = (ComplexColumnData) cd;
            if (!complexData.complexDeletion().isLive())
                sb.append("del(").append(cd.column().name).append(")=").append(complexData.complexDeletion());
            for (Cell<?> cell : complexData)
                sb.append(", ").append(cell.toString(redaction));
        }
    }

    private void appendCompactColumn(StringBuilder sb, ColumnData cd, Redaction redaction)
    {
        sb.append(cd.column().name).append('=');
        if (cd.column().isSimple())
        {
            Cell<?> cell = (Cell<?>) cd;
            if (cell.isTombstone())
                sb.append("<tombstone>");
            else
                sb.append(Cells.valueString(cell, redaction));
        }
        else
        {
            appendCompactComplexColumn(sb, (ComplexColumnData) cd, redaction);
        }
    }

    private void appendCompactComplexColumn(StringBuilder sb, ComplexColumnData complexData, Redaction redaction)
    {
        Function<Cell<?>, String> transform = cellTransform(complexData.column(), redaction);
        sb.append(StreamSupport.stream(complexData.spliterator(), false)
                               .map(transform)
                               .collect(Collectors.joining(", ", "{", "}")));
    }

    private Function<Cell<?>, String> cellTransform(ColumnMetadata column, Redaction redaction)
    {
        if (column.type.isCollection())
        {
            CollectionType ct = (CollectionType) column.type;
            return cell -> String.format("%s -> %s",
                                         ct.nameComparator().getString(cell.path().get(0), ByteBufferAccessor.instance, redaction),
                                         Cells.valueString(cell, ct.valueComparator(), redaction));
        }
        if (column.type.isUDT())
        {
            UserType ut = (UserType) column.type;
            return cell -> {
                Short fId = ut.nameComparator().getSerializer().deserialize(cell.path().get(0));
                return String.format("%s -> %s",
                                     ut.fieldNameAsString(fId),
                                     Cells.valueString(cell, ut.fieldType(fId), redaction));
            };
        }
        return cell -> "";
    }

    @Override
    public boolean equals(Object other)
    {
        if(!(other instanceof Row))
            return false;

        Row that = (Row)other;
        if (!this.clustering().equals(that.clustering())
             || !this.primaryKeyLivenessInfo().equals(that.primaryKeyLivenessInfo())
             || !this.deletion().equals(that.deletion()))
            return false;

        return Iterables.elementsEqual(this, that);
    }

    @Override
    public int hashCode()
    {
        int hash = Objects.hash(clustering(), primaryKeyLivenessInfo(), deletion());
        for (ColumnData cd : this)
            hash += 31 * cd.hashCode();
        return hash;
    }
}
