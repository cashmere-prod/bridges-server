import { BridgeAdapter } from "../../helpers/bridgeAdapter.type";
import fetch from "node-fetch";
import { EventData } from "../../utils/types";
import { CashmereAPIResponse, CashmereTransaction, domainToChain, chainToDomain, usdcAddresses } from "./types";
import { ethers } from "ethers";
const retry = require("async-retry");

/**
 * Cashmere CCTP Relayer is a cross-chain USDC bridge using Circle's CCTP protocol.
 * All amounts are in USDC (6 decimals), making volume tracking straightforward.
 * API: https://kapi.cashmere.exchange/transactionsmainnet
 */

const requestQueues = new Map<number, Promise<any>>();

enum ApiErrorType {
  NETWORK = "network",
  API_LIMIT = "api_limit", 
  DATA_PARSING = "data_parsing",
  UNKNOWN = "unknown",
}

const USDC_DECIMALS = 1e6;

/**
 * Whether the API reported a usable positive amount for one side of a transfer.
 *
 * This is deliberately checked against the raw 6-decimal value rather than the rounded USD
 * figure. Rounding first meant every transfer below $0.50 collapsed to `0` and was then
 * discarded by the `.gt(0)` guard below, so those transactions were missing from the
 * transaction count as well as from the volume.
 */
const hasPositiveAmount = (amountUsdc?: number): boolean =>
  typeof amountUsdc === "number" && Number.isFinite(amountUsdc) && amountUsdc > 0;

/**
 * Converts a 6-decimal USDC amount into the whole-dollar USD figure the transactions table
 * stores for `is_usd_volume` rows.
 *
 * `EventData.amount` is an `ethers.BigNumber`, which cannot carry a fractional part, so the
 * whole-dollar rounding is a constraint of the shared schema and not specific to this
 * adapter (`relay` does the same). Sub-dollar transfers therefore contribute `0` to volume
 * but are still recorded, which is why the inclusion test uses `hasPositiveAmount`.
 */
const parseUsdcAmount = (amountUsdc?: number): ethers.BigNumber => {
  if (!hasPositiveAmount(amountUsdc)) return ethers.BigNumber.from(0);

  const usdAmount = (amountUsdc as number) / USDC_DECIMALS;
  return ethers.BigNumber.from(Math.round(usdAmount));
};

/**
 * Resolves the USDC contract/type for a CCTP domain, or `undefined` when the domain is not
 * one this adapter knows about.
 *
 * The previous code fell back to a hardcoded address literal that does not correspond to
 * any deployed USDC contract, so an unmapped domain would have silently attributed volume
 * to a nonexistent token instead of being skipped.
 */
const resolveUsdcToken = (domain: number): string | undefined => {
  const chain = domainToChain[domain];
  if (!chain) return undefined;
  return usdcAddresses[chain];
};

export const convertTransactionToEvent = (
  tx: CashmereTransaction
): { deposit?: EventData; withdraw?: EventData; depositChainId?: number; withdrawChainId?: number } => {
  const depositAmount = parseUsdcAmount(tx.deposit_amount);
  const withdrawAmount = parseUsdcAmount(tx.receive_amount);

  const timestamp = new Date(tx.created_at).getTime();

  // For CCTP, we track both deposit (source) and withdrawal (destination) sides
  const depositChainId = tx.source_domain;
  const withdrawChainId = tx.destination_domain;

  const depositToken = depositChainId !== undefined ? resolveUsdcToken(depositChainId) : undefined;
  const withdrawToken = withdrawChainId !== undefined ? resolveUsdcToken(withdrawChainId) : undefined;

  // `depositChainId !== undefined` rather than a truthiness test: Ethereum is CCTP domain
  // `0`, so `depositChainId && ...` discarded every transfer whose source or destination
  // was Ethereum — the single largest route on the bridge.
  return {
    depositChainId,
    deposit:
      depositChainId !== undefined && depositToken && tx.source_tx_hash && hasPositiveAmount(tx.deposit_amount)
        ? {
            blockNumber: tx.block || 0,
            txHash: tx.source_tx_hash,
            timestamp,
            from: tx.sender || "0x",
            to: tx.recipient || "0x",
            token: depositToken,
            amount: depositAmount,
            isDeposit: true,
            isUSDVolume: true, // Key: amounts are already in USD
          }
        : undefined,
    withdrawChainId,
    withdraw:
      withdrawChainId !== undefined && withdrawToken && tx.destination_tx_hash && hasPositiveAmount(tx.receive_amount)
        ? {
            blockNumber: 0, // Destination block not always available
            txHash: tx.destination_tx_hash,
            timestamp,
            from: tx.sender || "0x",
            to: tx.recipient || "0x",
            token: withdrawToken,
            amount: withdrawAmount,
            isDeposit: false,
            isUSDVolume: true, // Key: amounts are already in USD
          }
        : undefined,
  };
};

const fetchTransactionsByTime = async (
  startTimestamp: number,
  endTimestamp: number,
  cursor?: string
): Promise<CashmereAPIResponse> => {
  let url = `https://kapi.cashmere.exchange/transactionsmainnet?start_time=${startTimestamp}&end_time=${endTimestamp}&limit=50`;
  if (cursor) url += `&cursor=${cursor}`;

  return retry(
    async () => {
      const response = await fetch(url, { timeout: 30000 });
      if (!response.ok) {
        const errorType =
          response.status === 429
            ? ApiErrorType.API_LIMIT
            : response.status >= 500
              ? ApiErrorType.NETWORK
              : ApiErrorType.UNKNOWN;
        const error = new Error(
          `[${errorType}] HTTP ${response.status} for ts ${startTimestamp}-${endTimestamp}`
        );
        if (response.status >= 400 && response.status < 500 && response.status !== 429) {
          (error as any).name = "NoRetryError";
        }
        throw error;
      }
      return response.json();
    },
    {
      retries: 3,
      factor: 2,
      minTimeout: 1000,
      maxTimeout: 10000,
      randomize: true,
      onRetry: (error: any) => {
        if (error.name === "NoRetryError") throw error;
      },
    }
  );
};

const rateLimitedFetchByTime = async (
  startTimestamp: number,
  endTimestamp: number,
  cursor?: string
): Promise<CashmereAPIResponse> => {
  const delay = cursor ? 500 : 200;
  const queueKey = 0;
  const lastRequest = requestQueues.get(queueKey) || Promise.resolve();
  const currentRequest = lastRequest
    .then(() => new Promise((resolve) => setTimeout(resolve, delay)))
    .then(() => fetchTransactionsByTime(startTimestamp, endTimestamp, cursor));
  requestQueues.set(queueKey, currentRequest);
  return currentRequest;
};

export const forEachTransactionsByTimePage = async (
  startTimestamp: number,
  endTimestamp: number,
  onPage: (transactions: CashmereTransaction[]) => Promise<void> | void
): Promise<void> => {
  let consecutiveErrors = 0;
  const maxConsecutiveErrors = 3;
  console.log(`Streaming Cashmere transactions for ts ${startTimestamp}-${endTimestamp}`);

  try {
    const first = await rateLimitedFetchByTime(startTimestamp, endTimestamp);
    const firstPage = first.transactions ?? [];
    if (firstPage.length) {
      await onPage(firstPage);
    } else {
      console.log(`No transactions in first page for ts ${startTimestamp}-${endTimestamp}`);
    }

    let cursor = first.next_cursor;
    let pageCount = firstPage.length ? 1 : 0;
    let totalTransactions = firstPage.length;
    const maxPages = 1000;

    while (cursor && pageCount < maxPages) {
      try {
        const page = await rateLimitedFetchByTime(startTimestamp, endTimestamp, cursor);
        cursor = page.next_cursor;
        const txs = page.transactions ?? [];
        
        if (txs.length) await onPage(txs);
        pageCount += 1;
        totalTransactions += txs.length;
        consecutiveErrors = 0;
        
        // Stop if API says no more data
        if (!page.has_more) {
          console.log(`Stopping: API indicates no more data (has_more=false)`);
          break;
        }
      } catch (error) {
        consecutiveErrors++;
        console.error(
          `Pagination error ${consecutiveErrors}/${maxConsecutiveErrors} while streaming ts ${startTimestamp}-${endTimestamp}:`,
          error
        );
        if (consecutiveErrors >= maxConsecutiveErrors) {
          console.error(`Circuit breaker activated after ${consecutiveErrors} consecutive errors`);
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, Math.pow(2, consecutiveErrors) * 1000));
      }
    }

    if (pageCount >= maxPages && cursor) {
      console.warn(`Hit pagination page limit for ts ${startTimestamp}-${endTimestamp}. Some data may be missing.`);
    }
    
    console.log(`Processed ${totalTransactions} transactions across ${pageCount} pages for ts ${startTimestamp}-${endTimestamp}`);
  } catch (error) {
    console.error(`Critical error streaming transactions for ts ${startTimestamp}-${endTimestamp}:`, error);
  }
};

// Create adapter for all supported chains
const adapter = Object.fromEntries(
  Object.values(domainToChain).map(chain => [chain, true])
) as any;

export default adapter;
