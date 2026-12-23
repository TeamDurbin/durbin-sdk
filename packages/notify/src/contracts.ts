/**
 * Topics and event payloads shared by producers and the notification service. The JSON Schemas in
 * schemas/ (registered in the Queue Console) are the source of truth on Kafka; tests keep these in step.
 */

/**
 * push: FCM (web, Android, iOS) to the device tokens passed with the recipient.
 * sms is for OTPs only: high priority, on a TRAI DLT-approved template.
 * There is no in-app inbox: each product keeps its own notification history.
 */
export const CHANNELS = ['push', 'email', 'sms'] as const;
export type Channel = (typeof CHANNELS)[number];
/** Every channel is sent by a worker through a provider. */
export type ExternalChannel = Channel;

/** Push goes to at most this many of the recipient's pushTokens: the first ones, so pass them newest first. */
export const MAX_PUSH_DEVICES = 3;
/** Most pushTokens a recipient may carry (the topic schema rejects more). */
export const MAX_PUSH_TOKENS = 10;

export const PRIORITIES = ['high', 'normal'] as const;
export type Priority = (typeof PRIORITIES)[number];

export const TOPICS = {
  /** Shared ingest: any approved service writes requests here. Key tenantId:entityId. */
  requested: 'notif.requested',
  push: 'notif.push',
  pushHigh: 'notif.push.high',
  email: 'notif.email',
  sms: 'notif.sms',
  smsHigh: 'notif.sms.high',
  /** Public delivery status. Key deliveryId. */
  status: 'notif.status',
} as const;
export type Topic = (typeof TOPICS)[keyof typeof TOPICS];

/**
 * Contact details and settings for one recipient. The notification service keeps no user profiles:
 * callers pass these with every request.
 */
export interface Contact {
  email?: string;
  /** E.164, e.g. +919876543210. */
  phone?: string;
  /**
   * FCM registration tokens of the user's devices (web, Android, iOS), newest first, at most 10.
   * Push uses the first 3. Your service keeps them: one row per token, so the last user to sign in on a
   * device owns it; pass only tokens seen in the last 60 days.
   */
  pushTokens?: string[];
  /** BCP 47, e.g. en-IN. Picks the template locale. */
  locale?: string;
  /** IANA time zone, e.g. Asia/Kolkata. Used for quiet hours. */
  tz?: string;
  /** Quiet hours in the recipient's local time, "HH:MM"; set both. Normal-priority sends wait until quietEnd. */
  quietStart?: string;
  quietEnd?: string;
}

export interface Recipient extends Contact {
  userId: string;
}

/** notif.requested · schemas/notif.requested.schema.json */
export interface NotificationRequested {
  eventType: string;
  recipients: Recipient[];
  data: Record<string, unknown>;
  channels?: Channel[];
  priority?: Priority;
  /** ISO 8601 with offset. */
  sendAt?: string;
}

/** notif.push | .push.high | .email | .sms | .sms.high. IDs only: the worker loads the rest. */
export interface ChannelSend {
  deliveryId: string;
  notificationId: string;
  userId: string;
  channel: ExternalChannel;
  attempt?: number;
}

export const PUBLIC_STATUSES = [
  'sent', 'delivered', 'opened', 'clicked', 'failed', 'bounced', 'cancelled', 'suppressed', 'dead_lettered',
] as const;
export type PublicStatus = (typeof PUBLIC_STATUSES)[number];

/** notif.status · public event for other services. */
export interface StatusEvent {
  deliveryId: string;
  notificationId: string;
  /** eventId of the notif.requested event (what send() returned). */
  requestEventId: string;
  eventType: string;
  /** Service that sent the request (its queue service name). */
  requestSource?: string;
  userId: string;
  channel: Channel;
  /** The request's priority: high for OTP and security. */
  priority?: Priority;
  status: PublicStatus;
  provider?: string;
  reason?: string;
  /** Push only: device tokens FCM reported as no longer valid. Delete them on your side. */
  invalidTokens?: string[];
  at: string;
}
