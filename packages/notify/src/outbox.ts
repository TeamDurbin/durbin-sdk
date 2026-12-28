// @teamdurbin/notify/outbox — sends inside your own database transaction. Needs @teamdurbin/queue.
export {
  createNotifier, Notifier,
  type NotifierOptions, type StandaloneNotifierOptions, type SharedQueueNotifierOptions,
  type SendInput, type StatusSubscribeOptions,
} from './notifier';
export { NotifyError, type SendResult } from './request';
// What a service needs for its migrations and pg pool, so it does not have to import @teamdurbin/queue.
export { OUTBOX_TABLE_SQL, OUTBOX_INDEX_SQL, PROCESSED_EVENTS_SQL, pgTransactionRunner } from '@teamdurbin/queue';
