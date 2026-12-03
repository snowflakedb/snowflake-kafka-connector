package com.snowflake.kafka.connector.internal;

import static org.apache.commons.lang3.StringUtils.isBlank;

import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import com.snowflake.kafka.connector.Utils;
import com.snowflake.kafka.connector.config.AuthenticatorType;
import com.snowflake.kafka.connector.config.ProxyConfig;
import com.snowflake.kafka.connector.config.SinkTaskConfig;
import com.snowflake.kafka.connector.internal.oauth.OAuthAccessTokenFetcher;
import com.snowflake.kafka.connector.internal.oauth.OAuthURL;
import com.snowflake.kafka.connector.internal.spcs.SpcsEnvironment;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Optional;
import java.util.Properties;
import org.apache.kafka.common.config.types.Password;

public class InternalUtils {
  // authenticator type
  public static final String SNOWFLAKE_JWT = "snowflake_jwt";
  // JDBC parameter list
  static final String JDBC_DATABASE = "db";
  static final String JDBC_SCHEMA = "schema";
  static final String JDBC_USER = "user";
  static final String JDBC_PRIVATE_KEY = "privateKey";
  static final String JDBC_SSL = "ssl";
  static final String JDBC_SESSION_KEEP_ALIVE = "client_session_keep_alive";
  static final String JDBC_WAREHOUSE = "warehouse"; // for test only
  static final String JDBC_TOKEN = JdbcPropertyKeys.TOKEN;
  static final String JDBC_QUERY_RESULT_FORMAT = "JDBC_QUERY_RESULT_FORMAT";
  static final String JDBC_MULTI_STATEMENT_COUNT = "MULTI_STATEMENT_COUNT";
  // internal parameters

  private static final KCLogger LOGGER = new KCLogger(InternalUtils.class.getName());

  private static final DateTimeFormatter ISO_DATE_TIME_FORMAT =
      DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

  /**
   * count the size of result set
   *
   * @param resultSet sql result set
   * @return size
   * @throws SQLException when failed to read result set
   */
  static int resultSize(ResultSet resultSet) throws SQLException {
    int size = 0;
    while (resultSet.next()) {
      size++;
    }
    return size;
  }

  static void assertNotEmpty(String name, Object value) {
    if (value == null || (value instanceof String && value.toString().isEmpty())) {
      switch (name.toLowerCase()) {
        case "tablename":
          throw SnowflakeErrors.ERROR_0005.getException();
        case "pipename":
          throw SnowflakeErrors.ERROR_0006.getException();
        case "conf":
          throw SnowflakeErrors.ERROR_0001.getException();
        default:
          throw SnowflakeErrors.ERROR_0003.getException("parameter name: " + name);
      }
    }
  }

  /**
   * convert a timestamp to Date String
   *
   * @param time a long integer representing timestamp
   * @return date string
   */
  static String timestampToDate(long time) {
    String date = ISO_DATE_TIME_FORMAT.format(Instant.ofEpochMilli(time));
    LOGGER.debug("converted date: {}", date);
    return date;
  }

  /**
   * Build JDBC driver properties from a parsed {@link SinkTaskConfig}.
   *
   * @param config parsed sink task configuration
   * @param url target server url
   * @return a Properties instance ready for JDBC
   */
  static Properties makeJdbcDriverProperties(SinkTaskConfig config, SnowflakeURL url) {
    Properties properties = new Properties();

    putIfNotBlank(properties, JDBC_DATABASE, config.getSnowflakeDatabase());
    putIfNotBlank(properties, JDBC_SCHEMA, config.getSnowflakeSchema());
    if (!config.getAuthenticator().suppliesAmbientIdentity()) {
      // Deliberately NOT set when the credential identifies the user itself. Snowflake rejects a
      // session whose asserted user differs from the token's subject:
      //   The user you were trying to authenticate as differs from the user tied to the
      //   access token.
      // The connector has no way to know the generated service user's name, so it must not
      // claim one. Verified against a live SPCS service: sending the placeholder user fails,
      // omitting the user succeeds.
      putIfNotBlank(properties, JDBC_USER, config.getSnowflakeUser());
    }
    putIfNotBlank(properties, JdbcPropertyKeys.ROLE, config.getSnowflakeRole());

    switch (config.getAuthenticator()) {
      case OAUTH:
        properties.put(JdbcPropertyKeys.AUTHENTICATOR, AuthenticatorType.OAUTH.toConfigValue());
        String oauthClientId =
            config.getOauthClientId().orElseThrow(SnowflakeErrors.ERROR_0026::getException);
        Password oauthClientSecret =
            config.getOauthClientSecret().orElseThrow(SnowflakeErrors.ERROR_0027::getException);
        URL oauthUrl =
            config.getOauthTokenEndpoint().isPresent()
                ? OAuthURL.from(config.getOauthTokenEndpoint().get())
                : url;
        properties.put(
            JDBC_TOKEN,
            OAuthAccessTokenFetcher.fetchAccessToken(
                oauthUrl,
                oauthClientId,
                oauthClientSecret,
                config.getOauthRefreshToken(),
                resolveOauthScope(config),
                jdbcHttpClientProperties(config)));
        break;
      case SNOWFLAKE_JWT:
        properties.put(JdbcPropertyKeys.AUTHENTICATOR, SNOWFLAKE_JWT);
        properties.put(
            JDBC_PRIVATE_KEY,
            PrivateKeyTool.parsePrivateKey(
                config
                    .getSnowflakePrivateKey()
                    .orElseThrow(SnowflakeErrors.ERROR_0013::getException),
                config.getSnowflakePrivateKeyPassphrase()));
        break;
      case SPCS:
        // Snowflake-provided service user credentials ("ambient" authentication). The driver has
        // no SPCS mode: as the SPCS documentation prescribes, the container connects with
        // authenticator=oauth and the token from the file Snowflake manages. The token is read
        // here, while properties are assembled, so every new connection uses the current one --
        // Snowflake rewrites the file every few minutes.
        properties.put(JdbcPropertyKeys.AUTHENTICATOR, AuthenticatorType.OAUTH.toConfigValue());
        try {
          properties.put(JDBC_TOKEN, SpcsEnvironment.readToken());
        } catch (IllegalStateException e) {
          // readToken() throws IllegalStateException for an empty or unreadable token. This is an
          // operator-fixable condition (wrong service spec), so wrap it so the caller can handle
          // it as a structured connector error rather than an uncaught runtime exception. The full
          // message from readToken() already explains the cause and the fix.
          throw SnowflakeErrors.ERROR_1001.getException(e);
        }
        break;
      default:
        throw new IllegalStateException("unhandled authenticator: " + config.getAuthenticator());
    }

    properties.put(JDBC_SSL, url.sslEnabled() ? "on" : "off");
    // put values for optional parameters
    properties.put(JDBC_SESSION_KEEP_ALIVE, "true");
    // SNOW-989387 - Set query resultset format to JSON as a workaround
    properties.put(JDBC_QUERY_RESULT_FORMAT, "json");
    // Every connector query is a single statement. Pinning the session to one statement per call
    // makes the server reject stacked statements, and overrides any user or account default.
    properties.put(JDBC_MULTI_STATEMENT_COUNT, "1");
    properties.put(JdbcPropertyKeys.ALLOW_UNDERSCORES_IN_HOST, "true");

    if (!properties.containsKey(JDBC_SCHEMA)) {
      throw SnowflakeErrors.ERROR_0014.getException();
    }
    if (!properties.containsKey(JDBC_DATABASE)) {
      throw SnowflakeErrors.ERROR_0015.getException();
    }
    // Not required when the credential supplies the identity: the user is deliberately omitted
    // above, because the token identifies the user and asserting any other one is rejected.
    if (!config.getAuthenticator().suppliesAmbientIdentity()
        && !properties.containsKey(JDBC_USER)) {
      throw SnowflakeErrors.ERROR_0016.getException();
    }

    return properties;
  }

  private static void putIfNotBlank(Properties properties, String key, String value) {
    if (!isBlank(value)) {
      properties.put(key, value);
    }
  }

  /**
   * Resolves the OAuth scope to send on the JDBC token request, mirroring the streaming SDK's
   * resolution: no scope unless {@code snowflake.oauth.include.scope} is enabled, then the explicit
   * {@code snowflake.oauth.scope} if set, otherwise {@code session:role:{role}} derived from the
   * configured role. Returns empty when scopes are disabled or no scope can be derived, preserving
   * KC v3 behavior (no scope) by default.
   *
   * <p>The derived role is URL-encoded so that reserved characters (e.g. spaces) don't split the
   * scope value, matching the SDK (OAuth scopes are space-delimited per RFC 6749 §3.3). The token
   * fetcher form-encodes the whole value again, so the server form-decodes once to recover {@code
   * session:role:<encoded-role>} as a single token and then URL-decodes the role.
   */
  static Optional<String> resolveOauthScope(SinkTaskConfig config) {
    if (!config.getOauthIncludeScope()) {
      return Optional.empty();
    }
    if (config.getOauthScope().isPresent()) {
      return config.getOauthScope();
    }
    return Optional.ofNullable(config.getSnowflakeRole())
        .filter(role -> !isBlank(role))
        .map(role -> "session:role:" + percentEncode(role));
  }

  /**
   * Percent-encodes a value for use inside a scope token. {@link URLEncoder} follows {@code
   * application/x-www-form-urlencoded} rules (space -> {@code +}); we convert those to {@code %20}
   * so the encoding matches the streaming SDK and is unambiguous once the token fetcher
   * form-encodes the whole scope value a second time.
   */
  private static String percentEncode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
  }

  /**
   * Helper method to decide whether to add any properties related to proxy server. These property
   * is passed on to snowflake JDBC while calling put API, which requires proxyProperties
   *
   * @param config parsed connector configuration
   * @return proxy parameters if needed
   */
  protected static Properties generateProxyParametersIfRequired(SinkTaskConfig config) {
    Properties properties = new Properties();
    // Connection properties apply only to this connector's snowflake.https.proxy.* settings. When
    // those
    // are unset, add nothing so JDBC follows the JVM system properties.
    ProxyConfig proxy = config.getProxyConfig();
    if (proxy.isConfigured()) {
      properties.put(JdbcPropertyKeys.USE_PROXY, "true");
      properties.put(JdbcPropertyKeys.PROXY_HOST, proxy.getHost());
      properties.put(JdbcPropertyKeys.PROXY_PORT, proxy.getPort());

      // nonProxyHosts parameter is not required. Check if it was set or not.
      if (!isBlank(proxy.getNonProxyHosts())) {
        properties.put(JdbcPropertyKeys.NON_PROXY_HOSTS, proxy.getNonProxyHosts());
      }

      if (proxy.hasCredentials()) {
        properties.put(JdbcPropertyKeys.PROXY_USER, proxy.getUsername());
        properties.put(JdbcPropertyKeys.PROXY_PASSWORD, proxy.getPassword());
      }
    }
    return properties;
  }

  /**
   * The properties the JDBC connection gets that decide how the driver reaches the network: the
   * proxy settings and {@code snowflake.jdbc.map}. The OAuth token request uses them to get the
   * same HTTP client as the connection.
   */
  private static Properties jdbcHttpClientProperties(SinkTaskConfig config) {
    Properties properties = generateProxyParametersIfRequired(config);
    properties.putAll(parseJdbcPropertiesMap(config));
    return properties;
  }

  protected static Properties parseJdbcPropertiesMap(SinkTaskConfig config) {
    if (config.getJdbcMap() == null) {
      return new Properties();
    }
    Properties properties = new Properties();
    properties.putAll(
        Utils.parseCommaSeparatedKeyValuePairs(
            KafkaConnectorConfigParams.SNOWFLAKE_JDBC_MAP, config.getJdbcMap()));
    return properties;
  }

  /** Interfaces to define the lambda function to be used by backoffAndRetry */
  public interface backoffFunction {
    Object apply() throws Exception;
  }
}
