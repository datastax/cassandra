/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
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

package org.apache.cassandra.index.sai.disk.v1;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class IndexWriterConfigTest
{
    @Test
    public void defaultsTest()
    {
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), new HashMap<>());

        assertThat(config.getMaximumNodeConnections()).isEqualTo(16);
        assertThat(config.getConstructionBeamWidth()).isEqualTo(100);
        assertThat(config.getSimilarityFunction()).isEqualTo(VectorSimilarityFunction.COSINE);
    }

    @Test
    public void maximumNodeConnectionsTest()
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.MAXIMUM_NODE_CONNECTIONS, "10");
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getMaximumNodeConnections()).isEqualTo(10);

        options.put(IndexWriterConfig.MAXIMUM_NODE_CONNECTIONS, "-1");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Maximum number of connections for index test cannot be <= 0 or > 512, was -1");

        options.put(IndexWriterConfig.MAXIMUM_NODE_CONNECTIONS, Integer.toString(IndexWriterConfig.MAXIMUM_MAXIMUM_NODE_CONNECTIONS + 1));
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Maximum number of connections for index test cannot be <= 0 or > 512, was " + (IndexWriterConfig.MAXIMUM_MAXIMUM_NODE_CONNECTIONS + 1));

        options.put(IndexWriterConfig.MAXIMUM_NODE_CONNECTIONS, "abc");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Maximum number of connections abc is not a valid integer for index test");
    }

    @Test
    public void queueSizeTest()
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.CONSTRUCTION_BEAM_WIDTH, "150");
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getConstructionBeamWidth()).isEqualTo(150);

        options.put(IndexWriterConfig.CONSTRUCTION_BEAM_WIDTH, "-1");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Construction beam width for index test cannot be <= 0 or > 3200, was -1");

        options.put(IndexWriterConfig.CONSTRUCTION_BEAM_WIDTH, Integer.toString(IndexWriterConfig.MAXIMUM_CONSTRUCTION_BEAM_WIDTH + 1));
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Construction beam width for index test cannot be <= 0 or > 3200, was " + (IndexWriterConfig.MAXIMUM_CONSTRUCTION_BEAM_WIDTH + 1));

        options.put(IndexWriterConfig.CONSTRUCTION_BEAM_WIDTH, "abc");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Construction beam width abc is not a valid integer for index test");
    }

    @Test
    public void similarityFunctionTest()
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.SIMILARITY_FUNCTION, "DOT_PRODUCT");
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getSimilarityFunction()).isEqualTo(VectorSimilarityFunction.DOT_PRODUCT);

        options.put(IndexWriterConfig.SIMILARITY_FUNCTION, "euclidean");
        config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getSimilarityFunction()).isEqualTo(VectorSimilarityFunction.EUCLIDEAN);

        options.put(IndexWriterConfig.SIMILARITY_FUNCTION, "blah");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Similarity function BLAH was not recognized for index test. Valid values are: EUCLIDEAN, DOT_PRODUCT, COSINE");
    }

    @Test
    public void alphaTest()
    {
        Map<String, String> options = new HashMap<>();
        // Provide a valid alpha
        options.put(IndexWriterConfig.ALPHA, "1.7");
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getAlpha(999f)).isEqualTo(1.7f);

        // Provide an invalid (negative) alpha
        options.put(IndexWriterConfig.ALPHA, "-5");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Alpha for index test must be > 0, was -5");

        // Provide a non-float alpha
        options.put(IndexWriterConfig.ALPHA, "abc");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Alpha abc is not a valid float for index test");
    }

    @Test
    public void neighborhoodOverflowTest()
    {
        Map<String, String> options = new HashMap<>();
        // Provide a valid neighborhood_overflow
        options.put(IndexWriterConfig.NEIGHBORHOOD_OVERFLOW, "2.3");
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getNeighborhoodOverflow(999f)).isEqualTo(2.3f);

        // Provide invalid (<=0) overflow
        options.put(IndexWriterConfig.NEIGHBORHOOD_OVERFLOW, "0");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Neighborhood overflow for index test must be >= 1.0, was 0");

        // Provide a non-float overflow
        options.put(IndexWriterConfig.NEIGHBORHOOD_OVERFLOW, "abc");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Neighborhood overflow abc is not a valid float for index test");
    }

    @Test
    public void enableHierarchyTest()
    {
        Map<String, String> options = new HashMap<>();
        // Provide a valid enable_hierarchy
        options.put(IndexWriterConfig.ENABLE_HIERARCHY, "true");
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.isHierarchyEnabled()).isTrue();

        // Provide an invalid enable_hierarchy
        options.put(IndexWriterConfig.ENABLE_HIERARCHY, "foo");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Enable hierarchy must be 'true' or 'false' for index test, was 'foo'");
    }

    @Test
    public void quantizationTest()
    {
        Map<String, String> options = new HashMap<>();
        // PQ unless set
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getQuantization()).isEqualTo(IndexWriterConfig.Quantization.PQ);

        // in any case
        options.put(IndexWriterConfig.QUANTIZATION, "PQ");
        config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getQuantization()).isEqualTo(IndexWriterConfig.Quantization.PQ);

        // ASH takes every similarity function, the default cosine included, in any case
        options.put(IndexWriterConfig.QUANTIZATION, "ASH");
        assertThat(IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options).getQuantization())
        .isEqualTo(IndexWriterConfig.Quantization.ASH);
        options.put(IndexWriterConfig.QUANTIZATION, "ash");
        options.put(IndexWriterConfig.SIMILARITY_FUNCTION, "dot_product");
        config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options);
        assertThat(config.getQuantization()).isEqualTo(IndexWriterConfig.Quantization.ASH);

        // ASH needs at least 2 dimensions
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 1), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("ASH quantization requires vectors of at least 2 dimensions for index test");

        // Provide an invalid quantization
        options.put(IndexWriterConfig.QUANTIZATION, "foo");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 3), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Quantization must be 'pq' or 'ash' for index test, was 'foo'");
    }

    @Test
    public void quantizedBytesTest()
    {
        Map<String, String> options = new HashMap<>();
        // the source model's PQ size unless set
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 768), options);
        assertThat(config.getPreferredCompression(768))
        .isEqualTo(new VectorCompression(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, 768 * Float.BYTES, 192));

        // Provide a valid quantized_bytes
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "96");
        config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 768), options);
        assertThat(config.getPreferredCompression(768))
        .isEqualTo(new VectorCompression(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, 768 * Float.BYTES, 96));

        // quantized_bytes must be between 1 and the vector dimension
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "769");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 768), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_bytes must be between 1 and 768 for index test, was 769");
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "0");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 768), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_bytes must be between 1 and 768 for index test, was 0");

        // Provide an invalid quantized_bytes
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "foo");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 768), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_bytes must be an integer for index test, was 'foo'");

        // CREATE INDEX validation doesn't know the index name
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "769");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions(null, VectorType.getInstance(FloatType.instance, 768), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("quantized_bytes must be between 1 and 768, was 769");

        // quantized_bytes needs PQ quantization
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "96");
        options.put(IndexWriterConfig.QUANTIZATION, "ash");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 768), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_bytes requires quantization 'pq' for index test");
    }

    @Test
    public void quantizationOnNonVectorTest()
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.POSTING_LIST_LVL_SKIP_OPTION, "3");
        options.put(IndexWriterConfig.QUANTIZATION, "pq");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", Int32Type.instance, options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("CQL type int cannot have vector options");

        options.remove(IndexWriterConfig.QUANTIZATION);
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "8");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", Int32Type.instance, options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("CQL type int cannot have vector options");

        // without them, a non-vector index accepts its own options
        options.remove(IndexWriterConfig.QUANTIZED_BYTES);
        assertThat(IndexWriterConfig.fromOptions("test", Int32Type.instance, options).getBkdPostingsSkip()).isEqualTo(3);
    }

    @Test
    public void canRefinePqTest()
    {
        VectorType<?> type = VectorType.getInstance(FloatType.instance, 768);
        VectorCompression pq96 = new VectorCompression(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, 768 * Float.BYTES, 96);
        VectorCompression pq192 = new VectorCompression(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, 768 * Float.BYTES, 192);

        // without quantized_bytes, any PQ codebook can be refined, but not uncompressed vectors
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", type, new HashMap<>());
        assertThat(config.canRefinePq(pq96)).isTrue();
        assertThat(config.canRefinePq(pq192)).isTrue();
        assertThat(config.canRefinePq(VectorCompression.NO_COMPRESSION)).isFalse();

        // with quantized_bytes, only a codebook of that size
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.QUANTIZED_BYTES, "96");
        config = IndexWriterConfig.fromOptions("test", type, options);
        assertThat(config.canRefinePq(pq96)).isTrue();
        assertThat(config.canRefinePq(pq192)).isFalse();
    }

    @Test
    public void quantizedDimsTest()
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.SIMILARITY_FUNCTION, "dot_product");
        options.put(IndexWriterConfig.QUANTIZATION, "ash");
        // ASH codes project to half the dimensions from 256 up, and keep all of them below, unless set
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options);
        assertThat(config.getQuantizedDims(384)).isEqualTo(192);
        assertThat(config.getQuantizedDims(256)).isEqualTo(128);
        assertThat(config.getQuantizedDims(255)).isEqualTo(255);

        // Provide a valid quantized_dims
        options.put(IndexWriterConfig.QUANTIZED_DIMS, "380");
        config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options);
        assertThat(config.getQuantizedDims(384)).isEqualTo(380);

        // quantized_dims must be between 1 and the vector dimension
        options.put(IndexWriterConfig.QUANTIZED_DIMS, "385");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_dims must be between 1 and 384 for index test, was 385");
        options.put(IndexWriterConfig.QUANTIZED_DIMS, "0");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_dims must be between 1 and 384 for index test, was 0");

        // Provide an invalid quantized_dims
        options.put(IndexWriterConfig.QUANTIZED_DIMS, "foo");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_dims must be an integer for index test, was 'foo'");

        // quantized_dims needs ASH quantization
        options.put(IndexWriterConfig.QUANTIZED_DIMS, "380");
        options.put(IndexWriterConfig.QUANTIZATION, "pq");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("quantized_dims requires quantization 'ash' for index test");
    }

    @Test
    public void bitsPerDimTest()
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexWriterConfig.SIMILARITY_FUNCTION, "dot_product");
        options.put(IndexWriterConfig.QUANTIZATION, "ash");
        // 2 bits per projected dimension unless set
        IndexWriterConfig config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options);
        assertThat(config.getBitsPerDim()).isEqualTo(2);

        // Provide a valid bits_per_dim
        options.put(IndexWriterConfig.BITS_PER_DIM, "4");
        config = IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options);
        assertThat(config.getBitsPerDim()).isEqualTo(4);

        // bits_per_dim must be between 1 and 9
        options.put(IndexWriterConfig.BITS_PER_DIM, "10");
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("bits_per_dim must be between 1 and 9 for index test, was 10");

        // CREATE INDEX validation doesn't know the index name
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions(null, VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("bits_per_dim must be between 1 and 9, was 10");

        // bits_per_dim needs ASH quantization
        options.put(IndexWriterConfig.BITS_PER_DIM, "4");
        options.remove(IndexWriterConfig.QUANTIZATION);
        assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", VectorType.getInstance(FloatType.instance, 384), options))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("bits_per_dim requires quantization 'ash' for index test");
    }

    @Test
    public void ashOptionsOnNonVectorTest()
    {
        for (String option : new String[]{ IndexWriterConfig.QUANTIZED_DIMS, IndexWriterConfig.BITS_PER_DIM })
        {
            Map<String, String> options = new HashMap<>();
            options.put(IndexWriterConfig.POSTING_LIST_LVL_SKIP_OPTION, "3");
            options.put(option, "8");
            assertThatThrownBy(() -> IndexWriterConfig.fromOptions("test", Int32Type.instance, options))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("CQL type int cannot have vector options");
        }
    }
}
