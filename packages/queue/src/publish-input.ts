import type { EventActor } from "./envelope";

export interface PublishInput<T = unknown> {
  /**
   * Kafka key: the entity whose order matters (e.g. report.publicId). Events with the same key are
   * handled in order. Pass null only when order truly does not matter.
   */
  key: string | null;
  /** The event payload, validated against the topic's schema. IDs and needed facts only. */
  data: T;
  /** Default: the queue's defaultTenantId. */
  tenantId?: string;
  actor?: EventActor;
  /** Incoming W3C traceparent, so the event joins the caller's trace. */
  traceparent?: string;
  /** Normally generated. Set it only to re-publish the same logical event. */
  eventId?: string;
  occurredAt?: Date;
}

export interface PublishResult {
  eventId: string;
  topic: string;
  partition: number;
  offset?: string;
}
