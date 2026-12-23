import { QueueError } from "../errors";

/** The registry could not be reached or answered with a server error. Retryable. */
export class RegistryUnavailableError extends QueueError {}

/** The registry rejected the request (4xx other than "not found"). */
export class RegistryRequestError extends QueueError {
  constructor(
    message: string,
    readonly status: number,
    readonly errorCode?: number,
  ) {
    super(message);
  }
}

export interface RegisteredSchema {
  subject: string;
  version: number;
  id: number;
  schemaType: string;
  /** Parsed JSON Schema document. */
  schema: object;
}

export interface SchemaRegistryOptions {
  url: string;
  username?: string;
  password?: string;
  /** Per-request timeout. Default 5000 ms. */
  timeoutMs?: number;
  fetch?: typeof fetch;
}

export type CompatibilityLevel =
  | "BACKWARD"
  | "BACKWARD_TRANSITIVE"
  | "FORWARD"
  | "FORWARD_TRANSITIVE"
  | "FULL"
  | "FULL_TRANSITIVE"
  | "NONE";

/** Subject name for a topic's `data` schema (TopicNameStrategy). */
export function subjectFor(topic: string): string {
  return `${topic}-value`;
}

const CONTENT_TYPE = "application/vnd.schemaregistry.v1+json";

/** Client for the Confluent-compatible schema registry REST API (Karapace, Apicurio /apis/ccompat/v7, Confluent). */
export class SchemaRegistryClient {
  private readonly base: string;
  private readonly headers: Record<string, string>;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;

  constructor(options: SchemaRegistryOptions) {
    this.base = options.url.replace(/\/+$/, "");
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.fetchImpl = options.fetch ?? fetch;
    this.headers = { accept: CONTENT_TYPE + ", application/json" };
    if (options.username) {
      const token = Buffer.from(`${options.username}:${options.password ?? ""}`).toString("base64");
      this.headers.authorization = `Basic ${token}`;
    }
  }

  /** Latest version of a subject, or undefined if the subject does not exist. */
  async getLatest(subject: string): Promise<RegisteredSchema | undefined> {
    return this.getVersion(subject, "latest");
  }

  /** A specific version of a subject, or undefined if it does not exist. */
  async getVersion(subject: string, version: number | "latest"): Promise<RegisteredSchema | undefined> {
    const body = await this.request<{ subject: string; version: number; id: number; schemaType?: string; schema: string }>(
      "GET",
      `/subjects/${encodeURIComponent(subject)}/versions/${version}`,
      undefined,
      true,
    );
    if (!body) return undefined;
    return {
      subject: body.subject,
      version: body.version,
      id: body.id,
      schemaType: body.schemaType ?? "AVRO",
      schema: JSON.parse(body.schema) as object,
    };
  }

  async listSubjects(): Promise<string[]> {
    return (await this.request<string[]>("GET", "/subjects")) ?? [];
  }

  /** Registers a JSON Schema (no-op if identical to an existing version). Returns its global id. */
  async register(subject: string, schema: object): Promise<number> {
    const body = await this.request<{ id: number }>("POST", `/subjects/${encodeURIComponent(subject)}/versions`, {
      schemaType: "JSON",
      schema: JSON.stringify(schema),
    });
    return body!.id;
  }

  /** The version of `schema` under `subject`, if already registered. */
  async lookup(subject: string, schema: object): Promise<{ version: number; id: number } | undefined> {
    return this.request<{ version: number; id: number }>(
      "POST",
      `/subjects/${encodeURIComponent(subject)}`,
      { schemaType: "JSON", schema: JSON.stringify(schema) },
      true,
    );
  }

  /** Whether `schema` is compatible with the latest version under the subject's compatibility rule. True if the subject is new. */
  async isCompatible(subject: string, schema: object): Promise<{ compatible: boolean; messages: string[] }> {
    const body = await this.request<{ is_compatible: boolean; messages?: string[] }>(
      "POST",
      `/compatibility/subjects/${encodeURIComponent(subject)}/versions/latest`,
      { schemaType: "JSON", schema: JSON.stringify(schema) },
      true,
    );
    if (!body) return { compatible: true, messages: [] };
    return { compatible: body.is_compatible, messages: body.messages ?? [] };
  }

  async setCompatibility(subject: string, level: CompatibilityLevel): Promise<void> {
    await this.request("PUT", `/config/${encodeURIComponent(subject)}`, { compatibility: level });
  }

  async deleteSubject(subject: string): Promise<void> {
    await this.request("DELETE", `/subjects/${encodeURIComponent(subject)}`, undefined, true);
  }

  private async request<T>(method: string, path: string, body?: unknown, allowNotFound = false): Promise<T | undefined> {
    let res: Response;
    try {
      res = await this.fetchImpl(this.base + path, {
        method,
        headers: body === undefined ? this.headers : { ...this.headers, "content-type": CONTENT_TYPE },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (cause) {
      throw new RegistryUnavailableError(`Schema registry ${method} ${path} failed: ${(cause as Error).message}`, { cause });
    }
    if (res.ok) return (await res.json()) as T;

    const text = await res.text().catch(() => "");
    let errorCode: number | undefined;
    let message = text;
    try {
      const parsed = JSON.parse(text) as { error_code?: number; message?: string };
      errorCode = parsed.error_code;
      message = parsed.message ?? text;
    } catch {
      // not JSON
    }
    // 40401 subject not found, 40402 version not found, 40403 schema not found.
    if (allowNotFound && res.status === 404) return undefined;
    if (res.status >= 500 || res.status === 429) {
      throw new RegistryUnavailableError(`Schema registry ${method} ${path} → ${res.status}: ${message}`);
    }
    throw new RegistryRequestError(`Schema registry ${method} ${path} → ${res.status}: ${message}`, res.status, errorCode);
  }
}
