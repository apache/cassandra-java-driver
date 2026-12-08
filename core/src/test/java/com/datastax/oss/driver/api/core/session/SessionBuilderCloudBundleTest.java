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
package com.datastax.oss.driver.api.core.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import java.io.ByteArrayInputStream;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Checks which URL schemes are accepted for the secure connect bundle, both through the
 * programmatic API and through the {@code basic.cloud.secure-connect-bundle} option.
 */
public class SessionBuilderCloudBundleTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void should_reject_http_url_in_with_cloud_secure_connect_bundle() throws Exception {
    // when
    Throwable t =
        catchThrowable(
            () ->
                CqlSession.builder()
                    .withCloudSecureConnectBundle(new URL("http://localhost:1/creds.zip")));
    // then
    assertThat(t)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'http'")
        .hasMessageContaining("https, file, jar");
  }

  @Test
  public void should_reject_http_url_in_config_option() {
    // when
    Throwable t = buildWithConfigOption("http://localhost:1/creds.zip");
    // then
    assertThat(t)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'http'")
        .hasMessageContaining("https, file, jar");
  }

  @Test
  public void should_reject_other_schemes_in_config_option() {
    for (String value :
        new String[] {
          "HTTP://localhost:1/creds.zip",
          "ftp://localhost:1/creds.zip",
          "jar:http://localhost:1/bundles.jar!/creds.zip"
        }) {
      Throwable t = buildWithConfigOption(value);
      assertThat(t).as(value).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  public void should_accept_https_file_and_jar_urls_in_with_cloud_secure_connect_bundle()
      throws Exception {
    // These calls only register the URL: nothing is fetched until build().
    CqlSession.builder().withCloudSecureConnectBundle(new URL("https://localhost:1/creds.zip"));
    CqlSession.builder().withCloudSecureConnectBundle(new URL("file:///tmp/creds.zip"));
    CqlSession.builder().withCloudSecureConnectBundle(new URL("jar:file:/tmp/b.jar!/creds.zip"));
  }

  @Test
  public void should_not_check_path_and_input_stream_variants() {
    Path path = Paths.get("creds.zip");
    CqlSession.builder().withCloudSecureConnectBundle(path);
    CqlSession.builder().withCloudSecureConnectBundle(new ByteArrayInputStream(new byte[0]));
  }

  @Test
  public void should_accept_https_file_jar_urls_and_bare_path_in_config_option() {
    String missing = temporaryFolder.getRoot().toPath().resolve("missing.zip").toString();
    for (String value :
        new String[] {
          "https://localhost:1/creds.zip",
          "file:" + missing,
          "jar:file:" + missing + "!/creds.zip",
          missing, // bare path
          "relative/missing.zip" // bare relative path
        }) {
      // when: the scheme is accepted, so the build goes on to fetch the bundle, which then fails
      // for an unrelated reason (the file does not exist, the connection is refused)
      Throwable t = buildWithConfigOption(value);
      // then
      assertThat(t).as(value).isNotNull();
      assertThat(t).as(value).isNotInstanceOf(IllegalArgumentException.class);
    }
  }

  private Throwable buildWithConfigOption(String bundle) {
    DriverConfigLoader loader =
        DriverConfigLoader.programmaticBuilder()
            .withString(DefaultDriverOption.CLOUD_SECURE_CONNECT_BUNDLE, bundle)
            .build();
    return catchThrowable(() -> CqlSession.builder().withConfigLoader(loader).build());
  }
}
