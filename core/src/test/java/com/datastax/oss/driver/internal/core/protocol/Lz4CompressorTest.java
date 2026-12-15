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
package com.datastax.oss.driver.internal.core.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.java.junit.dataprovider.DataProvider;
import com.tngtech.java.junit.dataprovider.DataProviderRunner;
import com.tngtech.java.junit.dataprovider.UseDataProvider;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(DataProviderRunner.class)
public class Lz4CompressorTest {
  private final Lz4Compressor compressor = new Lz4Compressor("test");

  @DataProvider
  public static Object[][] bufferTypes() {
    return new Object[][] {{false}, {true}};
  }

  @Test
  @UseDataProvider("bufferTypes")
  public void should_decompress_a_block(boolean direct) throws Exception {
    ByteBuf compressed = compressInt(direct);
    try {
      ByteBuf output = compressor.decompressWithoutLength(compressed, Integer.BYTES);
      try {
        assertThat(output.readableBytes()).isEqualTo(Integer.BYTES);
        assertThat(output.readInt()).isEqualTo(42);
      } finally {
        output.release();
      }
    } finally {
      compressed.release();
    }
  }

  @Test
  @UseDataProvider("bufferTypes")
  public void should_reject_a_block_that_decodes_to_fewer_bytes_than_expected(boolean direct)
      throws Exception {
    ByteBuf compressed = compressInt(direct);
    try {
      assertThatThrownBy(() -> compressor.decompressWithoutLength(compressed, Integer.BYTES + 1))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Uncompressed lengths mismatch");
    } finally {
      compressed.release();
    }
  }

  private ByteBuf compressInt(boolean direct) throws Exception {
    ByteBuf source = direct ? Unpooled.directBuffer() : Unpooled.buffer();
    try {
      return compressor.compressWithoutLength(source.writeInt(42));
    } finally {
      source.release();
    }
  }
}
