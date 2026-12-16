/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.gcp.bigquery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.auth.oauth2.ServiceAccountCredentials;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class TestBigQueryProperties {

  @Test
  public void testInitializeWithValidProperties() {
    Map<String, String> properties =
        Map.of(
            BigQueryProperties.PROJECT_ID, "test-project",
            BigQueryProperties.GCP_LOCATION, "us-central1");
    BigQueryProperties bigQueryProperties = new BigQueryProperties(properties);

    assertThat(bigQueryProperties.projectId()).isEqualTo("test-project");
    assertThat(bigQueryProperties.location()).isEqualTo("us-central1");
  }

  @Test
  public void testInitializeWithDefaultLocation() {
    Map<String, String> properties = Map.of(BigQueryProperties.PROJECT_ID, "test-project");
    BigQueryProperties bigQueryProperties = new BigQueryProperties(properties);

    assertThat(bigQueryProperties.projectId()).isEqualTo("test-project");
    assertThat(bigQueryProperties.location()).isEqualTo("us");
  }

  @Test
  public void testInitializeWithNullProperties() {
    assertThatThrownBy(() -> new BigQueryProperties(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("Properties cannot be null");
  }

  @Test
  public void testInitializeWithoutProjectId() {
    Map<String, String> properties = Map.of(BigQueryProperties.GCP_LOCATION, "us-central1");
    assertThatThrownBy(() -> new BigQueryProperties(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("gcp.bigquery.project-id");
  }

  @Test
  public void testExpandScopesMixedFormats() {
    Map<String, String> properties = Map.of(BigQueryProperties.PROJECT_ID, "test-project");
    BigQueryProperties bigQueryProperties = new BigQueryProperties(properties);

    assertThat(
            bigQueryProperties.expandScopes(
                Arrays.asList(
                    "bigquery",
                    "http://www.googleapis.com/auth/devstorage.read_write",
                    "https://www.googleapis.com/auth/cloud-platform")))
        .containsExactly(
            "https://www.googleapis.com/auth/bigquery",
            "https://www.googleapis.com/auth/devstorage.read_write",
            "https://www.googleapis.com/auth/cloud-platform");
  }

  @Test
  public void testParseCommaSeparatedList() {
    Map<String, String> properties = Map.of(BigQueryProperties.PROJECT_ID, "test-project");
    BigQueryProperties bigQueryProperties = new BigQueryProperties(properties);

    assertThat(bigQueryProperties.parseCommaSeparatedList("a, b, c", null))
        .containsExactly("a", "b", "c");
    assertThat(bigQueryProperties.parseCommaSeparatedList(null, Arrays.asList("default")))
        .containsExactly("default");
    assertThat(bigQueryProperties.parseCommaSeparatedList("", Arrays.asList("default")))
        .containsExactly("default");
  }

  @Test
  public void testCredentialsJsonIsUsedForMetastoreClient() throws Exception {
    BigQueryProperties bigQueryProperties =
        new BigQueryProperties(
            Map.of(
                BigQueryProperties.PROJECT_ID,
                "test-project",
                BigQueryProperties.CREDENTIALS_JSON,
                serviceAccountJson()));

    assertThat(bigQueryProperties.metastoreOptions().getCredentials())
        .isInstanceOfSatisfying(
            ServiceAccountCredentials.class,
            credentials ->
                assertThat(credentials.getClientEmail())
                    .isEqualTo("sink@test-project.iam.gserviceaccount.com"));
  }

  @Test
  public void testInvalidCredentialsJsonFailsWithoutEchoingIt() {
    BigQueryProperties bigQueryProperties =
        new BigQueryProperties(
            Map.of(
                BigQueryProperties.PROJECT_ID, "test-project",
                BigQueryProperties.CREDENTIALS_JSON, "{\"secret-marker\": true}"));

    assertThatThrownBy(bigQueryProperties::metastoreOptions)
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining(BigQueryProperties.CREDENTIALS_JSON)
        .hasMessageNotContaining("secret-marker");
  }

  private static String serviceAccountJson() throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    String pem =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.UTF_8))
                .encodeToString(generator.generateKeyPair().getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----\n";
    return "{\"type\":\"service_account\",\"project_id\":\"test-project\","
        + "\"private_key_id\":\"test-key-id\",\"private_key\":\""
        + pem.replace("\n", "\\n")
        + "\",\"client_email\":\"sink@test-project.iam.gserviceaccount.com\","
        + "\"client_id\":\"1\",\"token_uri\":\"https://oauth2.googleapis.com/token\"}";
  }
}
