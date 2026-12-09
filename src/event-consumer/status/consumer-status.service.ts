import { Client, errors } from '@elastic/elasticsearch';
import { Inject, Injectable, Logger, Optional } from '@nestjs/common';
import { Kafka } from 'kafkajs';
import {
  EVENT_MAX_LAG_ALERT_S,
  getConsumerStateIndex,
  getKafkaTopic,
  KAFKA_TOPICS,
} from '../../common/constants';
import { ConsumerState } from '../../common/enums';
import { AppConfigService } from '../../config/config.service';
import { ELASTICSEARCH_CLIENT } from '../../product-index/elasticsearch.module';
import { KAFKA_CLIENT } from '../kafka.module';
import { ConsumerStatus, IConsumerStatusProvider } from '../interfaces';

@Injectable()
export class ConsumerStatusService implements IConsumerStatusProvider {
  private readonly logger = new Logger(ConsumerStatusService.name);

  private cachedStatus: ConsumerStatus | null = null;
  private lastFetchedTime = 0;
  private readonly CACHE_TTL_MS = 5000;

  // Tracked live by consumer
  private isRunning = false;
  private lastEventAt: string | null = null;
  private liveLagByTopic: Record<string, number> = {};
  private lastEventOccurredEpochMs = 0;

  private readonly client: Client;
  private readonly configService: AppConfigService;
  private readonly kafka?: Kafka;

  constructor(
    @Inject(ELASTICSEARCH_CLIENT) clientOrKafka: Client | Kafka,
    @Inject(AppConfigService) configServiceOrClient: AppConfigService | Client,
    @Optional()
    @Inject(KAFKA_CLIENT)
    kafkaOrConfigService?: Kafka | AppConfigService,
  ) {
    if (
      clientOrKafka &&
      ('admin' in (clientOrKafka as object) ||
        'consumer' in (clientOrKafka as object))
    ) {
      this.kafka = clientOrKafka as Kafka;
      this.client = configServiceOrClient as Client;
      this.configService = kafkaOrConfigService as AppConfigService;
    } else {
      this.client = clientOrKafka as Client;
      this.configService = configServiceOrClient as AppConfigService;
      this.kafka = kafkaOrConfigService as Kafka;
    }
    this.isRunning = this.configService.kafkaConsumerEnabled !== false;
  }

  setConsumerState(running: boolean): void {
    this.isRunning = running;
  }

  recordEventProcessed(
    topic: string,
    occurredAt: string | null,
    lag?: number,
  ): void {
    if (occurredAt) {
      this.lastEventAt = occurredAt;
      const parsedEpoch = new Date(occurredAt).getTime();
      if (!isNaN(parsedEpoch)) {
        this.lastEventOccurredEpochMs = parsedEpoch;
      }
    }
    if (typeof lag === 'number') {
      this.liveLagByTopic[topic] = Math.max(0, lag);
    }
  }

  setTopicLag(topic: string, lag: number): void {
    this.liveLagByTopic[topic] = Math.max(0, lag);
  }

  async getStatus(): Promise<ConsumerStatus> {
    const now = Date.now();
    if (this.cachedStatus && now - this.lastFetchedTime < this.CACHE_TTL_MS) {
      return this.cachedStatus;
    }

    const dlqCount = await this.getDlqCount();
    const lagByTopic = await this.computeLagByTopic();

    const totalLag = Object.values(lagByTopic).reduce(
      (acc, val) => acc + val,
      0,
    );

    let maxLagSeconds = 0;
    if (totalLag > 0 && this.lastEventOccurredEpochMs > 0) {
      maxLagSeconds = Math.max(
        0,
        Math.floor((now - this.lastEventOccurredEpochMs) / 1000),
      );
    }

    let state: ConsumerState;
    const consumerEnabled = this.configService.kafkaConsumerEnabled !== false;
    if (!consumerEnabled || !this.isRunning) {
      state = ConsumerState.PAUSED;
    } else if (dlqCount > 0) {
      state = ConsumerState.DLQ;
    } else if (totalLag > 0 || maxLagSeconds > EVENT_MAX_LAG_ALERT_S) {
      state = ConsumerState.DEGRADED;
    } else {
      state = ConsumerState.RUNNING;
    }

    const status: ConsumerStatus = {
      state,
      lagByTopic,
      maxLagSeconds,
      lastEventAt: this.lastEventAt,
      dlqCount,
    };

    this.cachedStatus = status;
    this.lastFetchedTime = now;
    return status;
  }

  private async getDlqCount(): Promise<number> {
    const consumerStateIndex = getConsumerStateIndex(
      this.configService.esIndexPrefix,
    );
    try {
      const response = await this.client.count({
        index: consumerStateIndex,
        query: {
          term: { status: 'DLQ' },
        },
      });
      return response.count ?? 0;
    } catch (err: unknown) {
      if (
        (err instanceof errors.ResponseError ||
          (err as { name?: string })?.name === 'ResponseError') &&
        ((err as { statusCode?: number })?.statusCode === 404 ||
          (err as { meta?: { statusCode?: number } })?.meta?.statusCode === 404)
      ) {
        return 0;
      }
      this.logger.debug(`Could not count DLQ consumer-state docs: ${err}`);
      return 0;
    }
  }

  private async computeLagByTopic(): Promise<Record<string, number>> {
    const topics = [
      KAFKA_TOPICS.PRODUCT_EVENTS,
      KAFKA_TOPICS.SKU_EVENTS,
      KAFKA_TOPICS.CATEGORY_EVENTS,
      KAFKA_TOPICS.CATALOG_EVENTS,
      KAFKA_TOPICS.RATING_EVENTS,
    ];

    const result: Record<string, number> = {};
    for (const topic of topics) {
      const prefixed = getKafkaTopic(
        topic,
        this.configService.kafkaTopicPrefix,
      );
      result[prefixed] = this.liveLagByTopic[prefixed] ?? 0;
    }

    if (!this.kafka || this.configService.kafkaConsumerEnabled === false) {
      return result;
    }

    try {
      const admin = this.kafka.admin();
      await admin.connect();
      try {
        const prefixedTopics = Object.keys(result);
        const consumerOffsets = await admin.fetchOffsets({
          groupId: this.configService.kafkaGroupId,
          topics: prefixedTopics,
        });

        for (const topic of prefixedTopics) {
          try {
            const topicOffsets = await admin.fetchTopicOffsets(topic);

            let topicLag = 0;
            const consumerTopic = consumerOffsets.find(
              (t) => t.topic === topic,
            );

            for (const partitionOffset of topicOffsets) {
              const partitionId = partitionOffset.partition;
              const high = parseInt(partitionOffset.high, 10);
              if (isNaN(high) || high <= 0) {
                continue;
              }

              const consumerPartition = consumerTopic?.partitions.find(
                (p) => p.partition === partitionId,
              );
              const rawCommitted = consumerPartition
                ? parseInt(consumerPartition.offset, 10)
                : -1;
              // Kafka returns -1 when a consumer group has no committed offset yet.
              const committed =
                isNaN(rawCommitted) || rawCommitted < 0 ? 0 : rawCommitted;

              if (high > committed) {
                topicLag += high - committed;
              }
            }
            result[topic] = topicLag;
            this.liveLagByTopic[topic] = topicLag;
          } catch (err: unknown) {
            // Admin offset lookup for this topic failed; continue with in-memory liveLagByTopic
            this.logger.debug(
              `Failed fetching admin partition offsets for ${topic}, using live lag fallback: ${err}`,
            );
          }
        }
      } finally {
        await admin.disconnect();
      }
    } catch (err: unknown) {
      // Admin client connection or group offset fetch failed; fallback to in-memory liveLagByTopic
      this.logger.debug(
        `Failed fetching consumer group offsets from Kafka admin, using live lag fallback: ${err}`,
      );
    }

    return result;
  }
}
