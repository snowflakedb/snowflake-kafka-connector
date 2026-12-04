/*
 * Copyright (c) 2024 Snowflake Inc. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.snowflake.kafka.connector;

import com.google.common.collect.ImmutableMap;
import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import com.snowflake.kafka.connector.config.ProxyConfig;
import com.snowflake.kafka.connector.internal.KCLogger;
import com.snowflake.kafka.connector.internal.SnowflakeErrors;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.net.URLConnection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;

/** Various arbitrary helper functions */
public class Utils {

  // Connector version, change every release
  public static final String VERSION = "4.5.0";

  // task id
  public static final String TASK_ID = "task_id";

  public static final String JDK_HTTP_AUTH_TUNNELING = "jdk.http.auth.tunneling.disabledSchemes";

  // mvn repo
  private static final String MVN_REPO =
      "https://repo1.maven.org/maven2/com/snowflake/snowflake-kafka-connector/";

  public static final String TABLE_COLUMN_CONTENT = "RECORD_CONTENT";
  public static final String TABLE_COLUMN_METADATA = "RECORD_METADATA";

  private static final KCLogger LOGGER = new KCLogger(Utils.class.getName());

  /**
   * Check the connector version from Maven repo, report if any update version is available.
   *
   * <p>A URl connection timeout is added in case Maven repo is not reachable in a proxy'd
   * environment. Returning false from this method doesn't have any side effects to start the
   * connector.
   *
   * <p>Version upgrade logic:
   *
   * <ul>
   *   <li>Suggest only version that is newer than current version. If many new versions available
   *       suggest the most recent one.
   *   <li>Never suggest RC (release candidate) versions
   * </ul>
   */
  public static boolean checkConnectorVersion() {
    return checkConnectorVersion(VERSION, fetchAvailableVersionsFromMaven());
  }

  /**
   * Check connector version with provided current version and available versions.
   *
   * @param currentVersionString current version string
   * @param availableVersions list of available version strings from Maven
   */
  static boolean checkConnectorVersion(
      String currentVersionString, List<String> availableVersions) {
    LOGGER.info("Current Snowflake Kafka Connector Version: {}", currentVersionString);
    try {
      SemanticVersion currentVersion = new SemanticVersion(currentVersionString);
      String recommendedVersion = findRecommendedVersion(currentVersion, availableVersions);

      if (recommendedVersion != null) {
        LOGGER.warn(
            "Connector update is available, please upgrade Snowflake Kafka Connector ({} -> {})."
                + " Please check release notes for breaking changes and upgrade procedures before"
                + " installing.",
            currentVersionString,
            recommendedVersion);
      }
      return true;
    } catch (Exception e) {
      LOGGER.warn("can't verify latest connector version\n{}", e.getMessage());
    }
    return false;
  }

  /**
   * Fetch available versions from Maven repository.
   *
   * @return list of available version strings
   */
  static List<String> fetchAvailableVersionsFromMaven() {
    List<String> versions = new ArrayList<>();
    try {
      URLConnection urlConnection = new URL(MVN_REPO).openConnection();
      urlConnection.setConnectTimeout(5000);
      urlConnection.setReadTimeout(5000);
      InputStream input = urlConnection.getInputStream();
      BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(input));

      String line;
      Pattern pattern = Pattern.compile("(\\d+\\.\\d+\\.\\d+(?:-[rR][cC]\\d*)?)");

      while ((line = bufferedReader.readLine()) != null) {
        Matcher matcher = pattern.matcher(line);
        if (matcher.find()) {
          versions.add(matcher.group(1));
        }
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to fetch versions from Maven: {}", e.getMessage());
    }
    return versions;
  }

  /**
   * Find the recommended version to upgrade to based on current version and available versions.
   * Package-private for testing.
   *
   * @param currentVersion the current connector version
   * @param availableVersions list of available version strings
   * @return recommended version string, or null if no upgrade is recommended
   */
  static String findRecommendedVersion(
      SemanticVersion currentVersion, List<String> availableVersions) {
    SemanticVersion highestCompatibleVersion = null;

    for (String versionString : availableVersions) {
      try {
        SemanticVersion version = new SemanticVersion(versionString);

        // Skip RC versions
        if (version.isReleaseCandidate()) {
          continue;
        }

        // Skip versions that are not greater than current
        if (version.compareTo(currentVersion) <= 0) {
          continue;
        }

        // Track the highest compatible version
        if (highestCompatibleVersion == null || version.compareTo(highestCompatibleVersion) > 0) {
          highestCompatibleVersion = version;
        }
      } catch (IllegalArgumentException e) {
        LOGGER.warn("Could not parse version string {}", versionString, e);
      }
    }

    return highestCompatibleVersion != null ? highestCompatibleVersion.toString() : null;
  }

  /**
   * validate whether proxy settings in the config is valid
   *
   * @param config connector configuration
   */
  public static ImmutableMap<String, String> validateProxySettings(Map<String, String> config) {
    Map<String, String> errors =
        new LinkedHashMap<>(
            ProxyConfig.validate(
                config.get(KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_HOST),
                config.get(KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PORT),
                config.get(KafkaConnectorConfigParams.SNOWFLAKE_PROXY_BYPASS_HOSTS),
                config.get(KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_USERNAME),
                config.get(KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PASSWORD)));
    // Kafka Connect ignores config keys it does not know, so a connector still configured with an
    // old name would silently run without its proxy. Reject it, naming the new key. The error is
    // reported against the new key because the old one is no longer a known config.
    RENAMED_PROXY_KEYS.forEach(
        (oldKey, newKey) -> {
          if (ConnectorConfigTools.getProperty(config, oldKey) != null) {
            errors.merge(
                newKey,
                oldKey + " was renamed to " + newKey + " and is no longer read; set " + newKey,
                (existing, added) -> existing + "; " + added);
          }
        });
    return ImmutableMap.copyOf(errors);
  }

  /** Proxy config keys renamed from the old {@code jvm.*} names, by old name. */
  private static final Map<String, String> RENAMED_PROXY_KEYS =
      Map.of(
          "jvm.proxy.host", KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_HOST,
          "jvm.proxy.port", KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PORT,
          "jvm.nonProxy.hosts", KafkaConnectorConfigParams.SNOWFLAKE_PROXY_BYPASS_HOSTS,
          "jvm.proxy.username", KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_USERNAME,
          "jvm.proxy.password", KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PASSWORD);

  /**
   * validates that given name is a valid snowflake object identifier
   *
   * @param objName snowflake object name
   * @return true if given object name is valid
   */
  static boolean isValidSnowflakeObjectIdentifier(String objName) {
    return objName.matches("^[_a-zA-Z]{1}[_$a-zA-Z0-9]+$");
  }

  /**
   * validates that given name is a valid snowflake application name, support '-'
   *
   * @param appName snowflake application name
   * @return true if given application name is valid
   */
  public static boolean isValidSnowflakeApplicationName(String appName) {
    return appName.matches("^[-_a-zA-Z]{1}[-_$a-zA-Z0-9]+$");
  }

  private static final List<String> ICEBERG_CREATE_TABLE_OPTIONS_REJECTED_TOKENS =
      Arrays.asList(";", "--", "/*", "//");

  /**
   * Rejects Iceberg create-table options that contain a statement delimiter or a SQL comment
   * marker. The options are spliced into the CREATE as written, so these tokens could end the
   * statement early or hide the clauses the connector appends after the options. The raw text is
   * checked, including inside quoted strings, because the check does not parse SQL.
   *
   * @param options the value of snowflake.iceberg.create.table.options, may be null
   * @throws IllegalArgumentException naming the first rejected token
   */
  public static void validateIcebergCreateTableOptions(String options) {
    if (options == null) {
      return;
    }
    for (String token : ICEBERG_CREATE_TABLE_OPTIONS_REJECTED_TOKENS) {
      if (options.contains(token)) {
        throw new IllegalArgumentException(
            KafkaConnectorConfigParams.SNOWFLAKE_ICEBERG_CREATE_TABLE_OPTIONS
                + " must not contain ';' or SQL comments ('--', '/*', '//'), found '"
                + token
                + "'");
      }
    }
  }

  /**
   * modify invalid application name in config and return the generated application name
   *
   * @param config input config object
   */
  public static void convertAppName(Map<String, String> config) {
    String appName = config.getOrDefault(KafkaConnectorConfigParams.NAME, "");
    // If appName is empty the following call will throw error
    // Application names are always sanitized for backward compatibility
    String validAppName = deriveTableName(appName, true);

    config.put(KafkaConnectorConfigParams.NAME, validAppName);
  }

  /**
   * Resolve a topic name to a table name. Tries the resolver first; if no mapping matches, falls
   * back to sanitization or pass-through depending on the flag.
   *
   * @param topic input topic name
   * @param resolver topic-to-table resolver
   * @param enableSanitization if true, sanitize invalid identifiers; if false, pass through
   * @return table name
   */
  public static String getTableName(
      String topic, TopicToTableResolver resolver, boolean enableSanitization) {
    if (topic == null || topic.isEmpty()) {
      throw SnowflakeErrors.ERROR_0020.getException("topic name: " + topic);
    }

    String resolved = resolver.resolve(topic);
    if (resolved != null) {
      return resolved;
    }

    return deriveTableName(topic, enableSanitization);
  }

  /**
   * Derive a table name from a topic when no explicit mapping exists.
   *
   * @param topic input topic name
   * @param enableSanitization if true, sanitize invalid identifiers; if false, pass through
   * @return derived table name
   */
  private static String deriveTableName(String topic, boolean enableSanitization) {
    if (topic == null || topic.isEmpty()) {
      throw SnowflakeErrors.ERROR_0020.getException("topic name: " + topic);
    }

    // If sanitization is disabled, pass through the topic name as is
    if (!enableSanitization) {
      return topic;
    }

    // When sanitization is enabled, check if the topic is a valid identifier
    if (Utils.isValidSnowflakeObjectIdentifier(topic)) {
      // Valid identifiers are uppercased when sanitization is enabled
      return topic.toUpperCase(Locale.ROOT);
    }

    // Invalid identifiers are sanitized and uppercased when sanitization is enabled
    final String PLACE_HOLDER = "_";
    int hash = Math.abs(topic.hashCode());

    StringBuilder result = new StringBuilder();

    // remove wildcard regex from topic name to generate table name
    topic = topic.replaceAll("\\.\\*", "");

    int index = 0;
    // first char
    if (topic.substring(index, index + 1).matches("[_a-zA-Z]")) {
      result.append(topic.charAt(index));
      index++;
    } else {
      result.append(PLACE_HOLDER);
    }
    while (index < topic.length()) {
      if (topic.substring(index, index + 1).matches("[_$a-zA-Z0-9]")) {
        result.append(topic.charAt(index));
      } else {
        result.append(PLACE_HOLDER);
      }
      index++;
    }

    result.append(PLACE_HOLDER);
    result.append(hash);

    // Uppercase the sanitized result when sanitization is enabled
    return result.toString().toUpperCase(Locale.ROOT);
  }

  /**
   * Convert a Comma separated key value pairs into a Map
   *
   * <p>A malformed entry is reported by its position only. The entry text is never put in the
   * exception because it may hold secrets (for example a JDBC map value) or line breaks that forge
   * log lines.
   *
   * @param settingName name of the connector config the input came from, used in the error
   * @param input Provided in KC config
   * @return Map
   * @throws SnowflakeKafkaConnectorException (ERROR_0030) if an entry is not {@code key:value}
   */
  public static Map<String, String> parseCommaSeparatedKeyValuePairs(
      String settingName, String input) {
    Map<String, String> pairs = new HashMap<>();
    String[] entries = input.split(",");
    for (int i = 0; i < entries.length; i++) {
      String[] tt = entries[i].split(":");

      if (tt.length != 2 || tt[0].trim().isEmpty() || tt[1].trim().isEmpty()) {
        throw SnowflakeErrors.ERROR_0030.getException(
            String.format(
                "%s: entry %d (of %d, split on ',') is not in key:value form. Expected"
                    + " comma-separated pairs such as k1:v1,k2:v2 with exactly one ':' per entry"
                    + " and a non-empty key and value",
                settingName, i + 1, entries.length));
      }
      pairs.put(tt[0].trim(), tt[1].trim());
    }
    return pairs;
  }

  /**
   * Makes a user-supplied string safe to write to a single log line. Line breaks, carriage returns
   * and tabs become {@code \n}, {@code \r} and {@code \t}, other control characters become a hex
   * escape, and a backslash is doubled so an escaped character cannot be confused with a literal
   * backslash followed by a letter.
   */
  public static String escapeControlCharacters(String value) {
    if (value == null) {
      return null;
    }
    StringBuilder sb = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      switch (c) {
        case '\\':
          sb.append("\\\\");
          break;
        case '\n':
          sb.append("\\n");
          break;
        case '\r':
          sb.append("\\r");
          break;
        case '\t':
          sb.append("\\t");
          break;
        default:
          if (Character.isISOControl(c)) {
            sb.append(String.format("\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
      }
    }
    return sb.toString();
  }

  static final String[] loginPropList = {
    KafkaConnectorConfigParams.SNOWFLAKE_URL_NAME,
    KafkaConnectorConfigParams.SNOWFLAKE_USER_NAME,
    KafkaConnectorConfigParams.SNOWFLAKE_SCHEMA_NAME,
    KafkaConnectorConfigParams.SNOWFLAKE_DATABASE_NAME
  };

  public static boolean isSingleFieldValid(Config result) {
    // if any single field validation failed
    for (ConfigValue v : result.configValues()) {
      if (!v.errorMessages().isEmpty()) {
        return false;
      }
    }
    // if any of url, user, schema, database or password is empty
    // update error message and return false
    boolean isValidate = true;
    final String errorMsg = " must be provided";
    Map<String, ConfigValue> validateMap = validateConfigToMap(result);
    //
    for (String prop : loginPropList) {
      if (validateMap.get(prop).value() == null) {
        updateConfigErrorMessage(result, prop, errorMsg);
        isValidate = false;
      }
    }

    return isValidate;
  }

  public static Map<String, ConfigValue> validateConfigToMap(final Config result) {
    Map<String, ConfigValue> validateMap = new HashMap<>();
    for (ConfigValue v : result.configValues()) {
      validateMap.put(v.name(), v);
    }
    return validateMap;
  }

  public static void updateConfigErrorMessage(Config result, String key, String msg) {
    for (ConfigValue v : result.configValues()) {
      if (v.name().equals(key)) {
        v.addErrorMessage(key + msg);
      }
    }
  }

  // static elements
  // log message tag
  static final String SF_LOG_TAG = "[SF_KAFKA_CONNECTOR]";

  /**
   * the following method wraps log messages with Snowflake tag. For example,
   *
   * <p>[SF_KAFKA_CONNECTOR] this is a log message
   *
   * <p>[SF_KAFKA_CONNECTOR] this is the second line
   *
   * <p>All log messages should be wrapped by Snowflake tag. Then user can filter out log messages
   * output from Snowflake Kafka connector by these tags.
   *
   * @param format log message format string
   * @param vars variable list
   * @return log message wrapped by snowflake tag
   */
  public static String formatLogMessage(String format, Object... vars) {
    return SF_LOG_TAG + " " + formatString(format, vars);
  }

  public static String formatString(String format, Object... vars) {
    for (int i = 0; i < vars.length; i++) {
      // quoteReplacement keeps both '$' and '\\' in the argument literal.
      format = format.replaceFirst("\\{}", Matcher.quoteReplacement(Objects.toString(vars[i])));
    }
    return format;
  }
}
