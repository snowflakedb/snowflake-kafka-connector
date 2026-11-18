package com.snowflake.kafka.connector.config;

import static org.apache.kafka.common.config.ConfigDef.Importance.*;
import static org.apache.kafka.common.config.ConfigDef.Range.*;
import static org.apache.kafka.common.config.ConfigDef.Type.*;

import com.snowflake.kafka.connector.ConnectorConfigTools;
import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Width;

/** This class is a placeholder for config definition in Apache Kafka specific format */
public class ConnectorConfigDefinition {

  private static final String SNOWFLAKE_LOGIN_INFO_DOC = "Snowflake Login Info";
  private static final String PROXY_INFO_DOC = "Proxy Info";
  private static final String CONNECTOR_CONFIG_DOC = "Connector Config";
  private static final String SNOWFLAKE_METADATA_FLAGS_DOC = "Snowflake Metadata Flags";
  private static final String ERRORS = "ERRORS";

  private static final ConfigDef.Validator NON_EMPTY_STRING_VALIDATOR =
      new ConfigDef.NonEmptyString();
  private static final ConfigDef.Validator TOPIC_TO_TABLE_VALIDATOR = new TopicToTableValidator();
  private static final ConfigDef.Validator STREAMING_CLIENT_PROVIDER_OVERRIDE_MAP_VALIDATOR =
      new CommaSeparatedKeyValueValidator();

  public static ConfigDef getConfig() {
    return new ConfigDef()
        // snowflake login info
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_URL_NAME,
            STRING,
            null,
            NON_EMPTY_STRING_VALIDATOR,
            HIGH,
            "Snowflake account url",
            SNOWFLAKE_LOGIN_INFO_DOC,
            0,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_URL_NAME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_USER_NAME,
            STRING,
            null,
            NON_EMPTY_STRING_VALIDATOR,
            HIGH,
            "Snowflake user name",
            SNOWFLAKE_LOGIN_INFO_DOC,
            1,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_USER_NAME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY,
            PASSWORD,
            "",
            HIGH,
            "Private key for Snowflake user",
            SNOWFLAKE_LOGIN_INFO_DOC,
            2,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY_PASSPHRASE,
            PASSWORD,
            "",
            LOW,
            "Passphrase of private key if encrypted",
            SNOWFLAKE_LOGIN_INFO_DOC,
            3,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY_PASSPHRASE)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_DATABASE_NAME,
            STRING,
            null,
            NON_EMPTY_STRING_VALIDATOR,
            HIGH,
            "Snowflake database name",
            SNOWFLAKE_LOGIN_INFO_DOC,
            4,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_DATABASE_NAME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_SCHEMA_NAME,
            STRING,
            null,
            NON_EMPTY_STRING_VALIDATOR,
            HIGH,
            "Snowflake database schema name",
            SNOWFLAKE_LOGIN_INFO_DOC,
            5,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_SCHEMA_NAME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_ROLE_NAME,
            STRING,
            null,
            NON_EMPTY_STRING_VALIDATOR,
            HIGH,
            "Snowflake role: snowflake.role.name. Required except with"
                + " snowflake.authenticator=spcs, where the service owner role is used.",
            SNOWFLAKE_LOGIN_INFO_DOC,
            6,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_ROLE_NAME)
        // OAuth
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR,
            STRING,
            AuthenticatorType.SNOWFLAKE_JWT.toConfigValue(),
            LOW,
            "Authenticator for JDBC and streaming ingest SDK."
                + " Valid values: snowflake_jwt, oauth, spcs."
                + " Use spcs only when the connector runs inside Snowpark Container Services:"
                + " Snowflake then supplies the credential, so no key pair or OAuth client is"
                + " configured, and snowflake.url.name, snowflake.user.name,"
                + " snowflake.database.name and snowflake.schema.name are filled in from the"
                + " service environment if not set. snowflake.role.name is optional and"
                + " overridden: the session uses the role of the service owner.",
            SNOWFLAKE_LOGIN_INFO_DOC,
            7,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_ID,
            STRING,
            "",
            HIGH,
            "Client id of target OAuth integration",
            SNOWFLAKE_LOGIN_INFO_DOC,
            8,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_ID)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_SECRET,
            PASSWORD,
            "",
            HIGH,
            "Client secret of target OAuth integration",
            SNOWFLAKE_LOGIN_INFO_DOC,
            9,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_SECRET)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_REFRESH_TOKEN,
            PASSWORD,
            "",
            HIGH,
            "Refresh token for OAuth. If empty, client_credentials grant is used.",
            SNOWFLAKE_LOGIN_INFO_DOC,
            10,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_REFRESH_TOKEN)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_TOKEN_ENDPOINT,
            STRING,
            null,
            HIGH,
            "OAuth token endpoint URL. If not set, defaults to the Snowflake account URL.",
            SNOWFLAKE_LOGIN_INFO_DOC,
            11,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_TOKEN_ENDPOINT)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_INCLUDE_SCOPE,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_INCLUDE_SCOPE_DEFAULT,
            LOW,
            "Whether OAuth token requests include a scope parameter. Defaults to false, which sends"
                + " no scope (matching KC v3). Set to true to send a scope: either the explicit "
                + KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_SCOPE
                + " or, if that is unset, session:role:{role} derived from "
                + KafkaConnectorConfigParams.SNOWFLAKE_ROLE_NAME
                + ".",
            SNOWFLAKE_LOGIN_INFO_DOC,
            12,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_INCLUDE_SCOPE)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_SCOPE,
            STRING,
            "",
            LOW,
            "Explicit OAuth scope to request. Only used when "
                + KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_INCLUDE_SCOPE
                + " is true; when it is true and this is unset, the scope defaults to"
                + " session:role:{role}. Has no effect while "
                + KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_INCLUDE_SCOPE
                + " is false (no scope is sent).",
            SNOWFLAKE_LOGIN_INFO_DOC,
            13,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_SCOPE)
        // proxy
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_HOST,
            STRING,
            "",
            LOW,
            "Proxy host for HTTPS traffic to Snowflake (JDBC, OAuth and the streaming SDK). Set"
                + " together with the port. If unset, the JVM's https.proxyHost is used.",
            PROXY_INFO_DOC,
            0,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_HOST)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PORT,
            STRING,
            "",
            LOW,
            "Proxy port, 1 to 65535. Set together with the host.",
            PROXY_INFO_DOC,
            1,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PORT)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_PROXY_BYPASS_HOSTS,
            STRING,
            "",
            LOW,
            "Hosts that bypass the proxy, in the JDK http.nonProxyHosts format: entries separated"
                + " by '|', where '*' matches any characters, for example"
                + " localhost|127.*|*.internal.example.com.",
            PROXY_INFO_DOC,
            2,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_PROXY_BYPASS_HOSTS)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_USERNAME,
            STRING,
            "",
            LOW,
            "Proxy user name for basic authentication. Set together with the password.",
            PROXY_INFO_DOC,
            3,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_USERNAME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PASSWORD,
            PASSWORD,
            "",
            LOW,
            "Proxy password for basic authentication. Set together with the user name.",
            PROXY_INFO_DOC,
            4,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PASSWORD)
        // Metadata
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL_DEFAULT,
            LOW,
            "Flag to control whether there is metadata collected. If set to false, all metadata"
                + " will be dropped",
            SNOWFLAKE_METADATA_FLAGS_DOC,
            0,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_CREATETIME,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL_DEFAULT,
            LOW,
            "Flag to control whether createtime is collected in snowflake metadata",
            SNOWFLAKE_METADATA_FLAGS_DOC,
            1,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_CREATETIME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_TOPIC,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL_DEFAULT,
            LOW,
            "Flag to control whether kafka topic name is collected in snowflake metadata",
            SNOWFLAKE_METADATA_FLAGS_DOC,
            2,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_TOPIC)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_OFFSET_AND_PARTITION,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL_DEFAULT,
            LOW,
            "Flag to control whether kafka partition and offset are collected in snowflake"
                + " metadata",
            SNOWFLAKE_METADATA_FLAGS_DOC,
            3,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_OFFSET_AND_PARTITION)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_METADATA_CONNECTOR_PUSH_TIME,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_METADATA_CONNECTOR_PUSH_TIME_DEFAULT,
            LOW,
            "Flag to control whether ConnectorPushTime is collected in snowflake metadata for"
                + " Snowpipe Streaming",
            SNOWFLAKE_METADATA_FLAGS_DOC,
            4,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_METADATA_CONNECTOR_PUSH_TIME)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_FEATURE_STRUCTURED_HEADERS,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_FEATURE_STRUCTURED_HEADERS_DEFAULT,
            LOW,
            "When true, Kafka record headers are written to RECORD_METADATA:headers preserving"
                + " their converted structured types (objects, arrays, numbers, booleans). When"
                + " false (default), header values are flattened to strings. Enabling this is a"
                + " breaking change for consumers that rely on the legacy string representation.",
            SNOWFLAKE_METADATA_FLAGS_DOC,
            5,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_FEATURE_STRUCTURED_HEADERS)

        // Connector Config
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_VALIDATE_COMPATIBILITY_WITH_CLASSIC,
            BOOLEAN,
            KafkaConnectorConfigParams
                .SNOWFLAKE_STREAMING_VALIDATE_COMPATIBILITY_WITH_CLASSIC_DEFAULT,
            HIGH,
            "When true (default), the connector validates that all settings required for KC v3"
                + " backward compatibility are configured. Set to false to use v4-optimized"
                + " defaults without compatibility checks.",
            CONNECTOR_CONFIG_DOC,
            0,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_VALIDATE_COMPATIBILITY_WITH_CLASSIC)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_TOPICS2TABLE_MAP,
            STRING,
            "",
            TOPIC_TO_TABLE_VALIDATOR,
            LOW,
            "Map of topics to tables (optional). Format : comma-separated tuples, e.g."
                + " <topic-1>:<table-1>,<topic-2>:<table-2>,... ",
            CONNECTOR_CONFIG_DOC,
            1,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_TOPICS2TABLE_MAP)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION,
            STRING,
            KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION_DEFAULT,
            ConfigDef.ValidString.in("client_side", "server_side"),
            HIGH,
            "Data validation mode. 'client_side' enables client-side data validation and schema"
                + " evolution before sending to Snowflake. 'server_side' defers validation and"
                + " schema evolution to the backend for maximum throughput; requires that error"
                + " logging is enabled on the target table.",
            CONNECTOR_CONFIG_DOC,
            2,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION_ENABLE_ERROR_TABLE_ON_EXISTING_TABLES,
            BOOLEAN,
            KafkaConnectorConfigParams
                .SNOWFLAKE_VALIDATION_ENABLE_ERROR_TABLE_ON_EXISTING_TABLES_DEFAULT,
            MEDIUM,
            "When snowflake.validation=server_side, enable ERROR_LOGGING on existing target tables"
                + " that do not have it, so rejected rows are persisted in the table's error table."
                + " The task fails if ERROR_LOGGING cannot be enabled. Set to false to skip this"
                + " step (for example when the connector role lacks the privilege to alter the"
                + " table), in which case rejected rows are not persisted. Tables created by the"
                + " connector always have ERROR_LOGGING enabled.",
            CONNECTOR_CONFIG_DOC,
            3,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION_ENABLE_ERROR_TABLE_ON_EXISTING_TABLES)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION,
            STRING,
            KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION_DEFAULT,
            ConfigDef.ValidString.in("skip", "best_effort", "strict"),
            HIGH,
            "Controls offset migration from KC v3 (Snowpipe Streaming Classic) channels. 'skip'"
                + " (default): do not consult Classic channels. 'best_effort': migrate the offset"
                + " if the Classic channel exists, otherwise fall through to the Kafka consumer"
                + " group offset. 'strict': migrate the offset if the Classic channel exists, fail"
                + " if it does not.",
            CONNECTOR_CONFIG_DOC,
            3,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION_INCLUDE_CONNECTOR_NAME,
            BOOLEAN,
            KafkaConnectorConfigParams
                .SNOWFLAKE_SSV1_OFFSET_MIGRATION_INCLUDE_CONNECTOR_NAME_DEFAULT,
            HIGH,
            "Whether the KC v3 connector included the connector name in its channel names."
                + " Set to true if the v3 connector had"
                + " 'snowflake.streaming.channel.name.include.connector.name=true'."
                + " Only relevant when offset migration is not 'skip'.",
            CONNECTOR_CONFIG_DOC,
            4,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION_INCLUDE_CONNECTOR_NAME)
        .define(
            KafkaConnectorConfigParams.BEHAVIOR_ON_NULL_VALUES,
            STRING,
            ConnectorConfigTools.BehaviorOnNullValues.DEFAULT.toString(),
            ConnectorConfigTools.BehaviorOnNullValues.VALIDATOR,
            LOW,
            "How to handle records with a null value (i.e. Kafka tombstone records)."
                + " Valid options are 'DEFAULT' and 'IGNORE'.",
            CONNECTOR_CONFIG_DOC,
            5,
            Width.NONE,
            KafkaConnectorConfigParams.BEHAVIOR_ON_NULL_VALUES)
        .define(
            KafkaConnectorConfigParams.JMX_OPT,
            BOOLEAN,
            KafkaConnectorConfigParams.JMX_OPT_DEFAULT,
            HIGH,
            "Whether to enable JMX MBeans for custom SF metrics")
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_CLIENT_PROVIDER_OVERRIDE_MAP,
            STRING,
            "",
            STREAMING_CLIENT_PROVIDER_OVERRIDE_MAP_VALIDATOR,
            LOW,
            "Map of Key value pairs representing Streaming Client Properties to Override. These are"
                + " optional and recommended to use ONLY after consulting Snowflake Support. Format"
                + " : comma-separated tuples, e.g.: key1:value1,key2:value2",
            CONNECTOR_CONFIG_DOC,
            6,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_CLIENT_PROVIDER_OVERRIDE_MAP)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_ROWS,
            LONG,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_ROWS_DEFAULT,
            atLeast(0L),
            LOW,
            "Task-level cap on rows accepted by this task's Snowpipe Streaming channels and not yet"
                + " acknowledged by Snowflake, summed across every channel the task owns (which may"
                + " span multiple SDK clients). 0 disables the cap. Checked once at the start of"
                + " every put, before any record of that batch is appended. The SDK values include"
                + " this task's own appends immediately and reflect Snowflake acknowledgements"
                + " within about 100 ms. When the sum is at or above the cap, or a read fails for"
                + " an open channel, the task waits, re-checking every 100 ms for up to 1 second,"
                + " then inserts the whole batch once under the cap, or appends nothing from it"
                + " and rewinds it. Reads failing for more than 5 minutes, with no minute-long"
                + " pause between failures, fail the task. The"
                + " task can exceed the cap by at most one put batch, which is at most the consumer"
                + " max.poll.records rows. The cap applies per task, so a worker running N tasks of"
                + " this connector can hold up to N times the cap. Requires a snowpipe-streaming"
                + " version that publishes per-channel inflight JMX beans, otherwise the task fails"
                + " to start.",
            CONNECTOR_CONFIG_DOC,
            7,
            Width.NONE,
            "Max Task Inflight Rows")
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_MEGABYTES,
            LONG,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_MEGABYTES_DEFAULT,
            atLeast(0L),
            LOW,
            "Task-level cap, in MiB, on bytes accepted by this task's Snowpipe Streaming channels"
                + " and not yet acknowledged by Snowflake, summed across every channel the task"
                + " owns (which may span multiple SDK clients). 0 disables the cap. Checked once at"
                + " the start of every put, before any record of that batch is appended. The SDK"
                + " values include this task's own appends immediately and reflect Snowflake"
                + " acknowledgements within about 100 ms. When the sum is at or above the cap, or a"
                + " read fails for an open channel, the task waits, re-checking every 100 ms for up"
                + " to 1 second, then inserts the whole batch once under the cap, or appends"
                + " nothing from it and rewinds it. Reads failing for more than 5 minutes, with no"
                + " minute-long pause between failures, fail the task. The task can exceed the cap"
                + " by at most the SDK-accounted"
                + " bytes of one put batch of at most max.poll.records records (consumer fetch"
                + " sizes bound compressed Kafka bytes, not SDK-accounted bytes). The cap applies"
                + " per task, so a worker running N tasks of this connector can hold up to N times"
                + " the cap. Requires a snowpipe-streaming version that publishes per-channel"
                + " inflight JMX beans, otherwise the task fails to start.",
            CONNECTOR_CONFIG_DOC,
            8,
            Width.NONE,
            "Max Task Inflight Megabytes")
        .define(
            KafkaConnectorConfigParams.ERRORS_TOLERANCE_CONFIG,
            STRING,
            KafkaConnectorConfigParams.ERRORS_TOLERANCE_DEFAULT,
            ConnectorConfigTools.ErrorTolerance.VALIDATOR,
            LOW,
            "Behavior for tolerating errors during Sink connector's operation. 'NONE' is set as"
                + " default and denotes that it will be fail fast. i.e any error will result in an"
                + " immediate task failure. 'ALL'  skips over problematic records.",
            ERRORS,
            0,
            Width.NONE,
            "Error Tolerance")
        .define(
            KafkaConnectorConfigParams.ERRORS_LOG_ENABLE_CONFIG,
            BOOLEAN,
            KafkaConnectorConfigParams.ERRORS_LOG_ENABLE_DEFAULT,
            LOW,
            "If true, write/log each error along with details of the failed operation and record"
                + " properties to the Connect log. Default is 'false', so that only errors that are"
                + " not tolerated are reported.",
            ERRORS,
            1,
            Width.NONE,
            "Log Errors")
        .define(
            KafkaConnectorConfigParams.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG,
            STRING,
            KafkaConnectorConfigParams.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_DEFAULT,
            LOW,
            "Whether to output conversion errors to the dead letter queue "
                + "By default messages are not sent to the dead letter queue. "
                + "Requires property `errors.tolerance=all`.",
            ERRORS,
            2,
            Width.NONE,
            "Send error records to the Dead Letter Queue (DLQ)")
        .define(
            KafkaConnectorConfigParams.ENABLE_MDC_LOGGING_CONFIG,
            BOOLEAN,
            KafkaConnectorConfigParams.ENABLE_MDC_LOGGING_DEFAULT,
            LOW,
            "Enable MDC context to prepend log messages. Note that this is only available after"
                + " Apache Kafka 2.3",
            CONNECTOR_CONFIG_DOC,
            7,
            Width.NONE,
            "Enable MDC logging")
        .define(
            KafkaConnectorConfigParams.ENABLE_TASK_FAIL_ON_AUTHORIZATION_ERRORS,
            BOOLEAN,
            KafkaConnectorConfigParams.ENABLE_TASK_FAIL_ON_AUTHORIZATION_ERRORS_DEFAULT,
            LOW,
            "If set to true the Connector will fail its tasks when authorization error from"
                + " Snowflake occurred")
        .define(
            KafkaConnectorConfigParams
                .SNOWFLAKE_COMPATIBILITY_ENABLE_AUTOGENERATED_TABLE_NAME_SANITIZATION,
            BOOLEAN,
            KafkaConnectorConfigParams
                .SNOWFLAKE_COMPATIBILITY_ENABLE_AUTOGENERATED_TABLE_NAME_SANITIZATION_DEFAULT,
            LOW,
            "When enabled, auto-generated table names are sanitized (special characters replaced)"
                + " and uppercased for v3 compatibility. When disabled, topic names are passed"
                + " through as-is. Use topic2table.map with quoted identifiers for special"
                + " characters when disabled.",
            CONNECTOR_CONFIG_DOC,
            8,
            Width.NONE,
            KafkaConnectorConfigParams
                .SNOWFLAKE_COMPATIBILITY_ENABLE_AUTOGENERATED_TABLE_NAME_SANITIZATION)
        .define(
            KafkaConnectorConfigParams
                .SNOWFLAKE_COMPATIBILITY_ENABLE_COLUMN_IDENTIFIER_NORMALIZATION,
            BOOLEAN,
            KafkaConnectorConfigParams
                .SNOWFLAKE_COMPATIBILITY_ENABLE_COLUMN_IDENTIFIER_NORMALIZATION_DEFAULT,
            LOW,
            "When enabled, column identifiers are normalized to uppercase for v3 compatibility.",
            CONNECTOR_CONFIG_DOC,
            9,
            Width.NONE,
            KafkaConnectorConfigParams
                .SNOWFLAKE_COMPATIBILITY_ENABLE_COLUMN_IDENTIFIER_NORMALIZATION)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_ENABLE_SCHEMATIZATION,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_ENABLE_SCHEMATIZATION_DEFAULT,
            MEDIUM,
            "When true (default), records are schematized into individual columns. When false,"
                + " records are wrapped into legacy RECORD_CONTENT and RECORD_METADATA VARIANT"
                + " columns for backward compatibility with KC v3.",
            CONNECTOR_CONFIG_DOC,
            10,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_ENABLE_SCHEMATIZATION)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_AUTOCREATE_TABLE_TYPE,
            STRING,
            KafkaConnectorConfigParams.SNOWFLAKE_AUTOCREATE_TABLE_TYPE_DEFAULT.configValue(),
            ConfigDef.ValidString.in("snowflake", "iceberg", "none"),
            MEDIUM,
            "Controls table auto-creation. 'snowflake' (default): auto-create a standard Snowflake"
                + " table if it is missing. 'iceberg': auto-create a Snowflake-managed Iceberg"
                + " table if it is missing. 'none': never auto-create the table (fail fast if it"
                + " is missing); the pipe is still auto-managed by the connector as usual. An"
                + " existing table is always used as-is, regardless of this setting.",
            CONNECTOR_CONFIG_DOC,
            15,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_AUTOCREATE_TABLE_TYPE)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_ICEBERG_CREATE_TABLE_OPTIONS,
            STRING,
            KafkaConnectorConfigParams.SNOWFLAKE_ICEBERG_CREATE_TABLE_OPTIONS_DEFAULT,
            LOW,
            "SQL clauses spliced into the auto-created Iceberg table's CREATE statement after the"
                + " column list (e.g. \"EXTERNAL_VOLUME='v' ICEBERG_VERSION=3 CLUSTER BY (id)\")."
                + " Lets operators set any managed-Iceberg create option without a per-option knob."
                + " Statement delimiters and SQL comments ('--', '/*', '//') are rejected."
                + " Only valid when snowflake.autocreate.table.type=iceberg. Do NOT include"
                + " CATALOG, ENABLE_SCHEMA_EVOLUTION or ERROR_LOGGING -- the"
                + " connector always supplies those. Ignored if the table already exists.",
            CONNECTOR_CONFIG_DOC,
            16,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_ICEBERG_CREATE_TABLE_OPTIONS)
        .define(
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS,
            BOOLEAN,
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS_DEFAULT,
            LOW,
            "Enable caching for Snowflake table existence checks to reduce database queries",
            CONNECTOR_CONFIG_DOC,
            11,
            Width.NONE,
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS)
        .define(
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS_EXPIRE_MS,
            LONG,
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS_EXPIRE_MS_DEFAULT,
            atLeast(KafkaConnectorConfigParams.CACHE_TABLE_EXISTS_EXPIRE_MS_MIN),
            LOW,
            "Cache expiration time in milliseconds for table existence checks. Must be a positive"
                + " number.",
            CONNECTOR_CONFIG_DOC,
            12,
            Width.NONE,
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS_EXPIRE_MS)
        .define(
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS,
            BOOLEAN,
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS_DEFAULT,
            LOW,
            "Enable caching for pipe existence checks to reduce database queries",
            CONNECTOR_CONFIG_DOC,
            13,
            Width.NONE,
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS)
        .define(
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS_EXPIRE_MS,
            LONG,
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS_EXPIRE_MS_DEFAULT,
            atLeast(KafkaConnectorConfigParams.CACHE_PIPE_EXISTS_EXPIRE_MS_MIN),
            LOW,
            "Cache expiration time in milliseconds for pipe existence checks. Must be a positive"
                + " number.",
            CONNECTOR_CONFIG_DOC,
            14,
            Width.NONE,
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS_EXPIRE_MS)
        .define(
            KafkaConnectorConfigParams.SNOWFLAKE_TOPIC2TABLE_MAP_REGEX_REPLACEMENT,
            BOOLEAN,
            KafkaConnectorConfigParams.SNOWFLAKE_TOPIC2TABLE_MAP_REGEX_REPLACEMENT_DEFAULT,
            LOW,
            "When true, table names in snowflake.topic2table.map support regex group replacement"
                + " (e.g. topic(.*):table$1). Default false preserves legacy behavior (no group"
                + " substitution), which is required for table names that contain a literal '$'.",
            CONNECTOR_CONFIG_DOC,
            15,
            Width.NONE,
            KafkaConnectorConfigParams.SNOWFLAKE_TOPIC2TABLE_MAP_REGEX_REPLACEMENT);
  }
}
