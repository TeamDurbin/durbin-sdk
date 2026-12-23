import { readFileSync } from "node:fs";
import { ConfigError } from "./errors";
import { isValidServiceName } from "./naming";

/** librdkafka configuration map, as accepted by @confluentinc/kafka-javascript. */
export type RdKafkaConfig = Record<string, string | number | boolean>;

export interface SaslOptions {
  /** Only SCRAM-SHA-512 is used on the platform. */
  mechanism?: "scram-sha-512";
  username: string;
  password: string;
}

export interface SslOptions {
  /** PEM CA bundle (contents, not a path). Default: system trust store. */
  ca?: string;
}

export interface KafkaOptions {
  /** Broker list. Default: QUEUE_BROKERS (comma-separated). */
  brokers?: string[];
  /** Default: QUEUE_USERNAME + QUEUE_PASSWORD when both are set. */
  sasl?: SaslOptions | false;
  /** true / options → TLS. Default: QUEUE_SSL, otherwise on whenever SASL is used. */
  ssl?: boolean | SslOptions;
}

export interface RegistryOptions {
  /** Confluent-compatible schema registry URL (Karapace or Apicurio). Default: QUEUE_SCHEMA_REGISTRY_URL. */
  url?: string;
  /** Default: QUEUE_SCHEMA_REGISTRY_USERNAME / QUEUE_SCHEMA_REGISTRY_PASSWORD. */
  username?: string;
  password?: string;
}

/** Platform environment. Test traffic shares the broker but every topic and group gets the `test.` prefix. */
export type QueueEnvironment = "prod" | "test";

/** Prefix added on the wire to every topic and consumer group name in the test environment. */
export const TEST_PREFIX = "test.";

export interface QueueConfigOptions {
  /** Name of the service using the SDK, e.g. "durbin-setu-api". Becomes the envelope `source` and the Kafka client.id. */
  service: string;
  /**
   * "test" maps every topic and group to `test.<name>` on Kafka (the test credential can only reach those).
   * Service code, envelope `type`, schema subjects and metric labels keep the plain names.
   * Default: QUEUE_ENV, otherwise "prod".
   */
  environment?: QueueEnvironment;
  /** Tenant used when publish() is not given one. Default: QUEUE_DEFAULT_TENANT or "durbin". */
  defaultTenantId?: string;
  kafka?: KafkaOptions;
  registry?: RegistryOptions;
}

export interface ResolvedConfig {
  service: string;
  environment: QueueEnvironment;
  defaultTenantId: string;
  kafka: {
    brokers: string[];
    sasl: (Required<SaslOptions>) | undefined;
    ssl: SslOptions | undefined;
  };
  registry: { url: string; username?: string; password?: string } | undefined;
}

type Env = Record<string, string | undefined>;

function parseBool(value: string | undefined, name: string): boolean | undefined {
  if (value === undefined || value === "") return undefined;
  const v = value.trim().toLowerCase();
  if (["1", "true", "yes", "on"].includes(v)) return true;
  if (["0", "false", "no", "off"].includes(v)) return false;
  throw new ConfigError(`${name} must be true or false, got "${value}"`);
}

function parseBrokers(value: string | undefined): string[] {
  return (value ?? "")
    .split(",")
    .map((b) => b.trim())
    .filter(Boolean);
}

/**
 * Resolves SDK configuration from explicit options, falling back to environment variables:
 * QUEUE_ENV, QUEUE_BROKERS, QUEUE_USERNAME, QUEUE_PASSWORD, QUEUE_SSL, QUEUE_SSL_CA_PATH,
 * QUEUE_SCHEMA_REGISTRY_URL, QUEUE_SCHEMA_REGISTRY_USERNAME, QUEUE_SCHEMA_REGISTRY_PASSWORD, QUEUE_DEFAULT_TENANT.
 */
export function resolveConfig(options: QueueConfigOptions, env: Env = process.env): ResolvedConfig {
  const { service } = options;
  if (!service || !isValidServiceName(service)) {
    throw new ConfigError(`Invalid service name "${service}": use lowercase letters, digits and "-", e.g. "durbin-setu-api"`);
  }

  const environment = options.environment ?? parseEnvironment(env.QUEUE_ENV);

  const brokers = options.kafka?.brokers ?? parseBrokers(env.QUEUE_BROKERS);
  if (brokers.length === 0) {
    throw new ConfigError("No Kafka brokers configured: pass kafka.brokers or set QUEUE_BROKERS");
  }

  let sasl: ResolvedConfig["kafka"]["sasl"];
  if (options.kafka?.sasl) {
    sasl = { mechanism: "scram-sha-512", ...options.kafka.sasl };
  } else if (options.kafka?.sasl === undefined && (env.QUEUE_USERNAME || env.QUEUE_PASSWORD)) {
    if (!env.QUEUE_USERNAME || !env.QUEUE_PASSWORD) {
      throw new ConfigError("Set both QUEUE_USERNAME and QUEUE_PASSWORD, or neither");
    }
    sasl = { mechanism: "scram-sha-512", username: env.QUEUE_USERNAME, password: env.QUEUE_PASSWORD };
  }
  if (sasl && (!sasl.username || !sasl.password)) {
    throw new ConfigError("kafka.sasl needs both username and password");
  }

  let ssl: SslOptions | undefined;
  const sslOption = options.kafka?.ssl ?? parseBool(env.QUEUE_SSL, "QUEUE_SSL") ?? Boolean(sasl);
  if (sslOption) {
    ssl = typeof sslOption === "object" ? { ...sslOption } : {};
    if (!ssl.ca && env.QUEUE_SSL_CA_PATH) {
      try {
        ssl.ca = readFileSync(env.QUEUE_SSL_CA_PATH, "utf8");
      } catch (cause) {
        throw new ConfigError(`Cannot read QUEUE_SSL_CA_PATH "${env.QUEUE_SSL_CA_PATH}"`, { cause });
      }
    }
  }
  if (sasl && !ssl && env.NODE_ENV === "production") {
    throw new ConfigError("SASL without TLS is not allowed in production: credentials would be sent in clear text");
  }

  const registryUrl = options.registry?.url ?? env.QUEUE_SCHEMA_REGISTRY_URL;
  const registry = registryUrl
    ? {
        url: registryUrl.replace(/\/+$/, ""),
        username: options.registry?.username ?? env.QUEUE_SCHEMA_REGISTRY_USERNAME,
        password: options.registry?.password ?? env.QUEUE_SCHEMA_REGISTRY_PASSWORD,
      }
    : undefined;

  return {
    service,
    environment,
    defaultTenantId: options.defaultTenantId ?? env.QUEUE_DEFAULT_TENANT ?? "durbin",
    kafka: { brokers, sasl, ssl },
    registry,
  };
}

function parseEnvironment(value: string | undefined): QueueEnvironment {
  const v = (value ?? "").trim().toLowerCase();
  if (v === "" || v === "prod" || v === "production") return "prod";
  if (v === "test") return "test";
  throw new ConfigError(`QUEUE_ENV must be "prod" or "test", got "${value}"`);
}

/** The name a topic or consumer group has on Kafka: `test.<name>` in the test environment. */
export function kafkaName(config: Pick<ResolvedConfig, "environment">, name: string): string {
  return config.environment === "test" ? TEST_PREFIX + name : name;
}

/** Inverse of kafkaName(): the plain name used in service code, headers and metrics. */
export function logicalName(config: Pick<ResolvedConfig, "environment">, name: string): string {
  if (config.environment !== "test") return name;
  if (!name.startsWith(TEST_PREFIX)) throw new ConfigError(`Kafka name "${name}" is missing the "${TEST_PREFIX}" prefix of the test environment`);
  return name.slice(TEST_PREFIX.length);
}

/** Connection settings shared by producers, consumers and the admin client. */
export function connectionConfig(config: ResolvedConfig, clientIdSuffix?: string): RdKafkaConfig {
  const { sasl, ssl, brokers } = config.kafka;
  const out: RdKafkaConfig = {
    "bootstrap.servers": brokers.join(","),
    "client.id": clientIdSuffix ? `${config.service}-${clientIdSuffix}` : config.service,
    "security.protocol": sasl ? (ssl ? "sasl_ssl" : "sasl_plaintext") : ssl ? "ssl" : "plaintext",
  };
  if (sasl) {
    out["sasl.mechanisms"] = "SCRAM-SHA-512";
    out["sasl.username"] = sasl.username;
    out["sasl.password"] = sasl.password;
  }
  if (ssl?.ca) out["ssl.ca.pem"] = ssl.ca;
  return out;
}

/** Producer settings fixed by the platform design; services cannot weaken them. */
export const PRODUCER_DEFAULTS: Readonly<RdKafkaConfig> = Object.freeze({
  acks: "all",
  "enable.idempotence": true,
  "compression.type": "zstd",
  "linger.ms": 5,
  "message.max.bytes": 1_048_576,
  // Give up on a delivery after 30 s so callers (relay, retry hand-off) fail and retry instead of hanging.
  "message.timeout.ms": 30_000,
});

export function producerConfig(config: ResolvedConfig, clientIdSuffix = "producer"): RdKafkaConfig {
  return { ...connectionConfig(config, clientIdSuffix), ...PRODUCER_DEFAULTS };
}

export interface ConsumerTuning {
  /** Where a group with no committed offset starts. Default "earliest" (no event is skipped). */
  startFrom?: "earliest" | "latest";
}

/**
 * Consumer settings. The client stores a message's offset only after the handler resolves
 * (a thrown error seeks back to the same message); librdkafka then commits *stored* offsets every second
 * and on close. So an offset is never committed for an event that was not fully handled.
 */
export function consumerConfig(
  config: ResolvedConfig,
  groupId: string,
  tuning: ConsumerTuning = {},
  clientIdSuffix = "consumer",
): RdKafkaConfig {
  return {
    ...connectionConfig(config, clientIdSuffix),
    "group.id": kafkaName(config, groupId),
    "enable.auto.commit": true,
    "auto.commit.interval.ms": 1000,
    "auto.offset.reset": tuning.startFrom ?? "earliest",
    "allow.auto.create.topics": false,
    "partition.assignment.strategy": "cooperative-sticky",
    // A handler must finish within this time or the consumer leaves the group. The SDK never sleeps
    // longer than a few seconds inside a handler: long waits pause the partition instead.
    "max.poll.interval.ms": 300_000,
  };
}
