import { KafkaJS } from "@confluentinc/kafka-javascript";
import { kafkaName, logicalName, producerConfig, type ResolvedConfig } from "./config";
import { QueueError } from "./errors";
import { kafkaLogger } from "./logger";
import type { LoggerLike } from "./types";

export interface OutgoingMessage {
  key: string | Buffer | null;
  value: Buffer;
  headers: Record<string, string | Buffer>;
}

export interface DeliveryReport {
  topic: string;
  partition: number;
  offset?: string;
}

/** Thin wrapper over the Kafka producer: lazy connect, shared by publish(), the outbox relay and retry/DLQ hand-offs. */
export class QueueProducer {
  private producer: KafkaJS.Producer | undefined;
  private connecting: Promise<KafkaJS.Producer> | undefined;
  private closed = false;

  constructor(
    private readonly config: ResolvedConfig,
    private readonly logger: LoggerLike,
  ) {}

  get connected(): boolean {
    return this.producer !== undefined;
  }

  async connect(): Promise<void> {
    await this.get();
  }

  /**
   * Sends messages to one topic and resolves once every broker in the ISR has them (acks=all). Order is kept.
   * `topic` is the plain name; in the test environment the message goes to `test.<topic>`.
   */
  async send(topic: string, messages: OutgoingMessage[]): Promise<DeliveryReport[]> {
    if (messages.length === 0) return [];
    const producer = await this.get();
    const result = await producer.send({ topic: kafkaName(this.config, topic), messages: messages as KafkaJS.Message[] });
    return result.map((r) => ({
      topic: logicalName(this.config, r.topicName),
      partition: r.partition,
      offset: r.offset ?? r.baseOffset ?? undefined,
    }));
  }

  async disconnect(): Promise<void> {
    this.closed = true;
    const producer = this.producer ?? (await this.connecting?.catch(() => undefined));
    this.producer = undefined;
    this.connecting = undefined;
    if (producer) await producer.disconnect();
  }

  private async get(): Promise<KafkaJS.Producer> {
    if (this.closed) throw new QueueError("Queue is stopped: cannot publish");
    if (this.producer) return this.producer;
    if (!this.connecting) {
      this.connecting = (async () => {
        const kafka = new KafkaJS.Kafka({});
        const producer = kafka.producer({
          ...producerConfig(this.config),
          kafkaJS: { logger: kafkaLogger(this.logger, "producer") },
        } as KafkaJS.ProducerConstructorConfig);
        await producer.connect();
        this.producer = producer;
        return producer;
      })().catch((err) => {
        this.connecting = undefined;
        throw err;
      });
    }
    return this.connecting;
  }
}
