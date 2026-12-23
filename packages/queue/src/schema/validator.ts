import Ajv, { type ValidateFunction } from "ajv";
import Ajv2019 from "ajv/dist/2019.js";
import Ajv2020 from "ajv/dist/2020.js";
import addFormats from "ajv-formats";
import { SchemaError } from "../errors";
import type { LoggerLike } from "../types";
import { SchemaRegistryClient, subjectFor, type RegisteredSchema } from "./registry";

export interface SchemaValidatorOptions {
  /** How long the "latest" schema of a topic is cached before checking for a newer one. Default 5 min. */
  latestTtlMs?: number;
  logger: LoggerLike;
}

interface Compiled {
  version: number;
  validate: ValidateFunction;
}

type AjvInstance = InstanceType<typeof Ajv>;

/**
 * Validates event `data` against the topic's schema in the registry.
 * Without a registry it does nothing (local development); createQueue refuses that in production.
 */
export class SchemaValidator {
  private readonly latest = new Map<string, { compiled: Compiled | undefined; expires: number }>();
  private readonly versions = new Map<string, Compiled | undefined>();
  private readonly inflight = new Map<string, Promise<Compiled | undefined>>();
  private readonly warned = new Set<string>();
  private readonly ajv: { draft7: AjvInstance; d2019: AjvInstance; d2020: AjvInstance };
  private readonly latestTtlMs: number;
  private readonly logger: LoggerLike;

  constructor(
    private readonly registry: SchemaRegistryClient | undefined,
    options: SchemaValidatorOptions,
  ) {
    this.latestTtlMs = options.latestTtlMs ?? 5 * 60_000;
    this.logger = options.logger;
    const make = <T extends AjvInstance>(A: new (o: object) => T): T => {
      const instance = new A({ allErrors: true, strict: false, validateSchema: true });
      addFormats(instance as never);
      return instance;
    };
    this.ajv = { draft7: make(Ajv), d2019: make(Ajv2019 as never), d2020: make(Ajv2020 as never) };
  }

  get enabled(): boolean {
    return this.registry !== undefined;
  }

  /**
   * Validates data about to be published against the latest schema.
   * Returns the schema version (for the schema-version header), or undefined when validation is off.
   * Throws SchemaError when invalid or when the topic has no registered schema;
   * RegistryUnavailableError when the registry cannot be reached.
   */
  async validateForPublish(topic: string, data: unknown): Promise<number | undefined> {
    if (!this.registry) return undefined;
    const compiled = await this.getLatest(topic);
    if (!compiled) {
      throw new SchemaError(`No schema registered for topic "${topic}" (subject "${subjectFor(topic)}")`);
    }
    this.check(topic, compiled, data);
    return compiled.version;
  }

  /**
   * Validates consumed data against the version the producer used (or the latest if unknown).
   * A topic without a registered schema is accepted with a one-time warning.
   */
  async validateForConsume(topic: string, data: unknown, version?: number): Promise<void> {
    if (!this.registry) return;
    const compiled = version !== undefined ? await this.getVersion(topic, version) : await this.getLatest(topic);
    if (!compiled) {
      if (version !== undefined) {
        throw new SchemaError(`Schema version ${version} of topic "${topic}" is not in the registry`);
      }
      this.warnOnce(topic, `No schema registered for topic "${topic}"; consumed events are not validated`);
      return;
    }
    this.check(topic, compiled, data);
  }

  private check(topic: string, compiled: Compiled, data: unknown): void {
    if (compiled.validate(data)) return;
    const issues = (compiled.validate.errors ?? []).map((e) => `data${e.instancePath} ${e.message ?? "is invalid"}`);
    throw new SchemaError(`Event data does not match schema v${compiled.version} of "${topic}"`, issues);
  }

  private async getLatest(topic: string): Promise<Compiled | undefined> {
    const cached = this.latest.get(topic);
    if (cached && cached.expires > Date.now()) return cached.compiled;
    try {
      const compiled = await this.once(`latest:${topic}`, async () => {
        const schema = await this.registry!.getLatest(subjectFor(topic));
        return schema ? this.compile(schema) : undefined;
      });
      this.latest.set(topic, { compiled, expires: Date.now() + this.latestTtlMs });
      return compiled;
    } catch (err) {
      // Registry down: keep using the last known schema rather than failing.
      if (cached) {
        this.warnOnce(`stale:${topic}`, `Schema registry unavailable; using cached schema for "${topic}"`);
        return cached.compiled;
      }
      throw err;
    }
  }

  private async getVersion(topic: string, version: number): Promise<Compiled | undefined> {
    const key = `${topic}@${version}`;
    if (this.versions.has(key)) return this.versions.get(key);
    const compiled = await this.once(`v:${key}`, async () => {
      const schema = await this.registry!.getVersion(subjectFor(topic), version);
      return schema ? this.compile(schema) : undefined;
    });
    // Versions are immutable: cache hits forever, misses not at all.
    if (compiled) this.versions.set(key, compiled);
    return compiled;
  }

  private once(key: string, load: () => Promise<Compiled | undefined>): Promise<Compiled | undefined> {
    let p = this.inflight.get(key);
    if (!p) {
      p = load().finally(() => this.inflight.delete(key));
      this.inflight.set(key, p);
    }
    return p;
  }

  private compile(registered: RegisteredSchema): Compiled {
    if (registered.schemaType !== "JSON") {
      throw new SchemaError(`Subject "${registered.subject}" holds a ${registered.schemaType} schema; only JSON Schema is supported`);
    }
    const doc = { ...(registered.schema as Record<string, unknown>) };
    const dialect = String(doc.$schema ?? "");
    const ajv = dialect.includes("2020-12") ? this.ajv.d2020 : dialect.includes("2019-09") ? this.ajv.d2019 : this.ajv.draft7;
    // $id must be unique per Ajv instance; versions of one schema share it.
    delete doc.$id;
    try {
      return { version: registered.version, validate: ajv.compile(doc) };
    } catch (cause) {
      throw new SchemaError(`Schema v${registered.version} of "${registered.subject}" does not compile`, [], { cause });
    }
  }

  private warnOnce(key: string, msg: string): void {
    if (this.warned.has(key)) return;
    this.warned.add(key);
    this.logger.warn({ topic: key }, msg);
  }
}
