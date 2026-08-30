const axios = require("axios");

/**
 * TronGrid API keys, read from the environment as a comma-separated list.
 *
 * These were previously hardcoded literals committed to the repository. Anyone with repo
 * read access could spend the organization's TronGrid quota, which starves the indexer.
 * The keys that were in this file must be treated as compromised and rotated.
 */
const apiKeys = (process.env.TRONGRID_API_KEYS ?? "")
  .split(",")
  .map((key) => key.trim())
  .filter((key) => key.length > 0);

/// Returns a random configured key, or `undefined` when none are set. TronGrid serves
/// unauthenticated requests at a much lower rate limit, so a missing key degrades
/// throughput rather than failing outright.
const pickApiKey = (): string | undefined =>
  apiKeys.length === 0 ? undefined : apiKeys[Math.floor(Math.random() * apiKeys.length)];

/// Builds the request headers, omitting the auth header entirely when no key is configured
/// rather than sending `undefined`.
const tronHeaders = (): Record<string, string> => {
  const key = pickApiKey();
  return key ? { "TRON-PRO-API-KEY": key, accept: "application/json" } : { accept: "application/json" };
};

export const getAccountTrcTransactions = async (
  address: string,
  contractAddress: string,
  minTimestamp: number,
  maxTimestamp?: number
) => {
  let transactions = [] as any;
  for (let i = 0; i < 4; i++) {
    let accumulatedTransactions = [] as any[];
    let fingerprint = null;
    try {
      do {
        const options = {
          method: "GET",
          headers: tronHeaders(),
        };
        const response = await axios.get(
          `https://api.trongrid.io/v1/accounts/${address}/transactions/trc20?limit=50${
            fingerprint ? `&fingerprint=${fingerprint}` : ""
          }&min_timestamp=${minTimestamp}${
            maxTimestamp ? `&max_timestamp=${maxTimestamp}` : ""
          }&contract_address=${contractAddress}`,
          options
        );
        if (response?.status === 200) {
          accumulatedTransactions = [...accumulatedTransactions, ...response.data.data];
          fingerprint = response?.data?.meta?.fingerprint as string | null;
        } else {
          throw new Error(`Tron returned response ${response?.status} with statusText ${response?.statusText}.`);
        }
      } while (fingerprint);
      transactions = accumulatedTransactions;
      break;
    } catch (e) {
      if (i >= 3) {
        console.error(
          `Error getting Tron AccountTrcTransactions, transactions in timestamp range ${minTimestamp} to ${maxTimestamp} skipped.`,
          e
        );
        return [];
      } else continue;
    }
  }
  return transactions;
};

export const getTronLogs = async (
  contractAddress: string,
  eventName: string,
  minBlockTimestamp: number,
  maxBlockTimestamp: number
) => {
  const tronRpc = `https://api.trongrid.io`;
  const tronLogs: any[] = [];
  let fingerprint = null;
  do {
    const url = `${tronRpc}/v1/contracts/${contractAddress}/events?event_name=${eventName}&min_block_timestamp=${
      minBlockTimestamp * 1000
    }&max_block_timestamp=${maxBlockTimestamp * 1000}&limit=200${fingerprint ? `&fingerprint=${fingerprint}` : ""}`;
    const options = {
      method: "GET",
      headers: tronHeaders(),
    };
    const response = await axios.get(url, options);
    if (response?.status !== 200) {
      throw new Error(`Tron returned response ${response?.status} with statusText ${response?.statusText}.`);
    }
    const body = response?.data;
    if (!body?.success) {
      throw new Error(`Error getting Tron events.`);
    }
    tronLogs.push(...body?.data);
    fingerprint = body?.meta?.fingerprint as string | null;
  } while (fingerprint);

  return tronLogs;
};

export const tronGetLatestBlock = async () => {
  const response = await axios.post("https://api.trongrid.io/wallet/getblockbylatestnum", { num: 1 });
  const { number, timestamp } = response?.data?.block?.[0]?.block_header?.raw_data;
  return { number: number, timestamp: Math.floor(timestamp / 1000) };
};

export const tronGetTimestampByBlockNumber = async (blockNumber: number) => {
  const response = await axios.post("https://api.trongrid.io/wallet/getblockbynum", { num: blockNumber });
  const { timestamp } = response?.data?.block_header?.raw_data;
  return Math.floor(timestamp / 1000);
};
