import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnApplicationShutdown,
} from '@nestjs/common';
import { Consumer, Kafka } from 'kafkajs';
import { Gauge } from 'prom-client';
import { getKafkaTopic, KAFKA_TOPICS } from '../../common/constants';
import { AppConfigService } from '../../config/config.service';
import { MetricsService } from '../../observability/metrics.service';
import { KAFKA_CLIENT } from '../kafka.module';
import { ConsumerStatusService } from '../status/consumer-status.service';
import { DlqPublisher } from './dlq-publisher';
import { EventProcessor } from './event-processor';

const STARTUP_MAX_ATTEMPTS = 5;
const STARTUP_BASE_BACKOFF_MS = 2000;
const STARTUP_MAX_BACKOFF_MS = 30000;

const NON_RETRIABLE_KAFKA_TYPES = new Set([
  'SASL_AUTHENTICATION_FAILED',
  'TOPIC_AUTHORIZATION_FAILED',
  'GROUP_AUTHORIZATION_FAILED',
  'INVALID_CONFIG',
  'UNSUPPORTED_SASL_MECHANISM',
]);

const RETRIABLE_KAFKA_TYPES = new Set([
  'UNKNOWN_TOPIC_OR_PARTITION',
  'LEADER_NOT_AVAILABLE',
  'COORDINATOR_NOT_AVAILABLE',
  'GROUP_COORDINATOR_NOT_AVAILABLE',
  'NOT_COORDINATOR',
  'NETWORK_EXCEPTION',
  'REQUEST_TIMED_OUT',
]);

const RETRIABLE_NETWORK_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'ETIMEDOUT',
  'ECONNRESET',
  'EAI_AGAIN',
]);

const RETRIABLE_KAFKA_ERROR_NAMES = new Set([
  'KafkaJSConnectionError',
  'KafkaJSBrokerNotFound',
  'KafkaJSRequestTimeoutError',
  'KafkaJSNumberOfRetriesExceeded',
]);

@Injectable()
export class KafkaEventConsumer
  implements OnApplicationBootstrap, OnApplicationShutdown
{
  private readonly logger = new Logger(KafkaEventConsumer.name);
  private consumer?: Consumer;
  private isRunning = false;
  private isShuttingDown = false;
  private retryTimer?: ReturnType<typeof setTimeout>;
  private retryResolve?: () => void;
  private readonly eventLagSeconds: Gauge<string>;

  constructor(
    private readonly configService: AppConfigService,
    @Inject(KAFKA_CLIENT) private readonly kafka: Kafka,
    private readonly metricsService: MetricsService,
    private readonly consumerStatusService: ConsumerStatusService,
    private readonly eventProcessor: EventProcessor,
    private readonly dlqPublisher: DlqPublisher,
  ) {
    const registry = this.metricsService.getRegistry();
    const existing = registry.getSingleMetric(
      'event_lag_seconds',
    ) as Gauge<string>;
    this.eventLagSeconds =
      existing ||
      new Gauge({
        name: 'event_lag_seconds',
        help: 'Event lag in seconds between occurred_at and processing time',
        labelNames: ['topic'],
        registers: [registry],
      });
  }

  async onApplicationBootstrap(): Promise<void> {
    if (!this.configService.kafkaConsumerEnabled) {
      this.logger.log('Kafka consumer is disabled via config.');
      this.consumerStatusService.setConsumerState(false);
      return;
    }

    if (!this.kafka) {
      this.logger.warn(
        'Kafka client is not configured; skipping consumer start.',
      );
      this.consumerStatusService.setConsumerState(false);
      return;
    }

    await this.start();
  }

  async onApplicationShutdown(): Promise<void> {
    this.isShuttingDown = true;
    this.cancelPendingRetry();
    this.isRunning = false;
    this.consumerStatusService.setConsumerState(false);
    await this.cleanupConnections();
  }

  async start(): Promise<void> {
    if (!this.kafka || this.isShuttingDown) {
      return;
    }

    const prefix = this.configService.kafkaTopicPrefix || '';
    const topics = [
      getKafkaTopic(KAFKA_TOPICS.PRODUCT_EVENTS, prefix),
      getKafkaTopic(KAFKA_TOPICS.SKU_EVENTS, prefix),
      getKafkaTopic(KAFKA_TOPICS.CATEGORY_EVENTS, prefix),
      getKafkaTopic(KAFKA_TOPICS.CATALOG_EVENTS, prefix),
      getKafkaTopic(KAFKA_TOPICS.RATING_EVENTS, prefix),
    ];

    const baseBackoffMs =
      process.env.NODE_ENV === 'test' ? 10 : STARTUP_BASE_BACKOFF_MS;

    for (let attempt = 1; attempt <= STARTUP_MAX_ATTEMPTS; attempt++) {
      if (this.isShuttingDown) {
        return;
      }
      try {
        await this.connectAndSubscribeOnce(topics);
        return;
      } catch (err: unknown) {
        this.isRunning = false;
        this.consumerStatusService.setConsumerState(false);
        await this.cleanupConnections();

        if (this.isShuttingDown) {
          return;
        }

        const retriable = this.isRetriableStartupError(err);
        if (!retriable || attempt >= STARTUP_MAX_ATTEMPTS) {
          this.logger.error(
            `Kafka consumer startup failed${retriable ? ` after ${attempt} attempts` : ' with non-retriable error'}: ${err instanceof Error ? err.message : String(err)}`,
          );
          throw err;
        }

        const delayMs = Math.min(
          baseBackoffMs * 2 ** (attempt - 1),
          STARTUP_MAX_BACKOFF_MS,
        );
        this.logger.warn(
          `Kafka consumer startup attempt ${attempt}/${STARTUP_MAX_ATTEMPTS} failed (${err instanceof Error ? err.message : String(err)}); retrying in ${delayMs}ms`,
        );
        await this.sleepWithShutdownCheck(delayMs);
      }
    }
  }

  private async connectAndSubscribeOnce(topics: string[]): Promise<void> {
    this.consumer = this.kafka.consumer({
      groupId: this.configService.kafkaGroupId || 'search-service-group',
    });

    await this.dlqPublisher.connect();
    await this.consumer.connect();

    await this.consumer.subscribe({
      topics,
      fromBeginning: this.configService.kafkaConsumerFromBeginning ?? true,
    });

    this.isRunning = true;
    this.consumerStatusService.setConsumerState(true);

    await this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      eachBatch: async ({
        batch,
        resolveOffset,
        heartbeat,
        commitOffsetsIfNecessary,
        isRunning,
        isStale,
      }) => {
        let lastOccurredAt: string | null = null;
        let lastLagSeconds = 0;

        for (const message of batch.messages) {
          if (!isRunning() || isStale()) {
            break;
          }

          // If processMessage fails (e.g. DLQ send failure), error propagates,
          // resolveOffset is NOT called, and kafkajs re-delivers from last resolved offset.
          const occurredAt = await this.eventProcessor.processMessage(
            batch.topic,
            message,
            batch.partition,
          );
          if (occurredAt) {
            lastOccurredAt = occurredAt;
            const parsedTime = new Date(occurredAt).getTime();
            if (!isNaN(parsedTime)) {
              lastLagSeconds = Math.max(
                0,
                Math.floor((Date.now() - parsedTime) / 1000),
              );
            }
          }

          resolveOffset(message.offset);
          await this.consumer?.commitOffsets([
            {
              topic: batch.topic,
              partition: batch.partition,
              offset: (BigInt(message.offset) + 1n).toString(),
            },
          ]);
          await heartbeat();
        }

        await commitOffsetsIfNecessary();

        if (lastOccurredAt) {
          this.eventLagSeconds.labels(batch.topic).set(lastLagSeconds);
          this.consumerStatusService.recordEventProcessed(
            batch.topic,
            lastOccurredAt,
            lastLagSeconds,
          );
        }
      },
    });
  }

  private isRetriableStartupError(err: unknown): boolean {
    if (!err || typeof err !== 'object') {
      return false;
    }
    if (err instanceof TypeError || err instanceof RangeError) {
      return false;
    }
    const record = err as {
      name?: unknown;
      type?: unknown;
      code?: unknown;
      retriable?: unknown;
      cause?: { code?: unknown };
    };
    const name = typeof record.name === 'string' ? record.name : '';
    const type = typeof record.type === 'string' ? record.type : '';
    const code = record.code;
    const causeCode = record.cause?.code;

    if (
      name === 'KafkaJSSASLAuthenticationError' ||
      name === 'KafkaJSNonRetriableError' ||
      NON_RETRIABLE_KAFKA_TYPES.has(type)
    ) {
      return false;
    }
    if (RETRIABLE_KAFKA_TYPES.has(type)) {
      return true;
    }
    if (record.retriable === false) {
      return false;
    }
    if (record.retriable === true) {
      return true;
    }
    if (RETRIABLE_KAFKA_ERROR_NAMES.has(name)) {
      return true;
    }
    if (
      (typeof code === 'string' && RETRIABLE_NETWORK_CODES.has(code)) ||
      (typeof causeCode === 'string' && RETRIABLE_NETWORK_CODES.has(causeCode))
    ) {
      return true;
    }
    return false;
  }

  private async cleanupConnections(): Promise<void> {
    if (this.consumer) {
      try {
        await this.consumer.disconnect();
      } catch (err: unknown) {
        this.logger.error(
          `Error disconnecting Kafka consumer: ${err instanceof Error ? err.name : 'UnknownError'}`,
        );
      } finally {
        this.consumer = undefined;
      }
    }
    try {
      await this.dlqPublisher.disconnect();
    } catch (err: unknown) {
      this.logger.error(
        `Error disconnecting DLQ publisher: ${err instanceof Error ? err.name : 'UnknownError'}`,
      );
    }
  }

  private sleepWithShutdownCheck(ms: number): Promise<void> {
    if (this.isShuttingDown) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.retryResolve = resolve;
      this.retryTimer = setTimeout(() => {
        this.retryTimer = undefined;
        this.retryResolve = undefined;
        resolve();
      }, ms);
    });
  }

  private cancelPendingRetry(): void {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
    if (this.retryResolve) {
      this.retryResolve();
      this.retryResolve = undefined;
    }
  }
}
