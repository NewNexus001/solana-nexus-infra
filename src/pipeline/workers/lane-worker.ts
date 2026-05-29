import { SubscribeUpdate } from "@triton-one/yellowstone-grpc";

/**
 * A worker that processes a single lane of transactions.
 * Lanes provide horizontal scaling by sharding the transaction
 * stream across multiple consumers.
 */
export class LaneWorker {
  public readonly laneId: number;

  constructor(laneId: number) {
    this.laneId = laneId;
  }

  /**
   * Start processing transactions on this lane.
   */
  public async start(): Promise<void> {
    // Lane worker lifecycle — will be implemented in a later phase.
  }

  /**
   * Gracefully stop the lane worker.
   */
  public async stop(): Promise<void> {
    // Tear-down logic for the lane worker.
  }

  /**
   * Receive a raw Geyser update for processing on this lane.
   * Called by the SmartTransactionQueue dispatcher.
   *
   * @param update  The raw SubscribeUpdate from the Geyser stream.
   */
  public receiveUpdate(_update: SubscribeUpdate): void {
    // TODO: Convert SubscribeUpdate → PipelineTransaction
    // and submit through the bundle-building pipeline.
  }
}
