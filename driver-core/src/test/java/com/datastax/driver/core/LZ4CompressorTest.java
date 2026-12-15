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
package com.datastax.driver.core;

import static org.assertj.core.api.Assertions.assertThat;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class LZ4CompressorTest {
  private final LZ4Compressor compressor = LZ4Compressor.instance;

  @DataProvider
  public Object[][] bufferTypes() {
    return new Object[][] {{false}, {true}};
  }

  @Test(groups = "unit", dataProvider = "bufferTypes")
  public void should_decompress_a_block(boolean direct) throws Exception {
    ByteBuf compressed = compressInt(direct);
    try {
      ByteBuf output = compressor.decompress(compressed, Integer.BYTES);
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

  @Test(
      groups = "unit",
      dataProvider = "bufferTypes",
      expectedExceptions = IOException.class,
      expectedExceptionsMessageRegExp = ".*Uncompressed lengths mismatch")
  public void should_reject_a_block_that_decodes_to_fewer_bytes_than_expected(boolean direct)
      throws Exception {
    ByteBuf compressed = compressInt(direct);
    try {
      compressor.decompress(compressed, Integer.BYTES + 1).release();
    } finally {
      compressed.release();
    }
  }

  private ByteBuf compressInt(boolean direct) throws Exception {
    ByteBuf source = direct ? Unpooled.directBuffer() : Unpooled.buffer();
    try {
      return compressor.compress(source.writeInt(42));
    } finally {
      source.release();
    }
  }
}
