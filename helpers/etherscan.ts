import { FunctionSignatureFilter } from "./bridgeAdapter.type";
const axios = require("axios");
const retry = require("async-retry");

const endpoints = {
  ethereum: "https://api.etherscan.io",
  polygon: "https://api.polygonscan.com",
  bsc: "https://api.bscscan.com",
  avax: "https://api.snowtrace.io",
  fantom: "https://api.ftmscan.com",
  arbitrum: "https://api.arbiscan.io",
  optimism: "https://api-optimistic.etherscan.io",
  aurora: "https://explorer.mainnet.aurora.dev",
  celo: "https://api.celoscan.io",
  "zksync era": "https://block-explorer-api.mainnet.zksync.io",
  base: "https://api.basescan.org",
  linea: "https://api.lineascan.build",
  scroll: "https://api.scrollscan.com",
  blast: "https://api.blastscan.io",
  polygon_zkevm: "https://api-zkevm.polygonscan.com",
  arbitrum_nova: "https://api-nova.arbiscan.io",
  era: "https://api-era.zksync.network",
  zklink: "https://explorer-api.zklink.io",
  taiko: "https://api.taikoscan.io",
  mantle: "https://api.mantlescan.xyz",
} as { [chain: string]: string };

/**
 * Block-explorer API keys are read from the environment, one variable per chain.
 *
 * These were previously hardcoded literals committed to the repository, which meant anyone
 * with read access to the repo — or to a deployed bundle, since the Lambda artifact ships
 * source maps — could spend the organization's rate limits. Burning those limits starves
 * the indexer and volume data silently stops updating.
 *
 * The keys that were in this file must be treated as compromised and rotated.
 */
const API_KEY_ENV_VARS = {
  ethereum: "ETHERSCAN_API_KEY",
  polygon: "POLYGONSCAN_API_KEY",
  bsc: "BSCSCAN_API_KEY",
  avax: "SNOWTRACE_API_KEY",
  fantom: "FTMSCAN_API_KEY",
  arbitrum: "ARBISCAN_API_KEY",
  optimism: "OPTIMISTIC_ETHERSCAN_API_KEY",
  aurora: "AURORA_EXPLORER_API_KEY",
  celo: "CELOSCAN_API_KEY",
  base: "BASESCAN_API_KEY",
  linea: "LINEASCAN_API_KEY",
  blast: "BLASTSCAN_API_KEY",
  scroll: "SCROLLSCAN_API_KEY",
  arbitrum_nova: "ARBISCAN_NOVA_API_KEY",
  polygon_zkevm: "POLYGON_ZKEVM_API_KEY",
  era: "ZKSYNC_ERA_API_KEY",
  taiko: "TAIKOSCAN_API_KEY",
  mantle: "MANTLESCAN_API_KEY",
} as { [chain: string]: string };

const getApiKey = (chain: string): string | undefined => {
  const envVar = API_KEY_ENV_VARS[chain];
  if (!envVar) return undefined;
  const key = process.env[envVar];
  return key && key.length > 0 ? key : undefined;
};

export const getTxsBlockRangeEtherscan = async (
  chain: string,
  address: string,
  startBlock: number,
  endBlock: number,
  functionSignatureFilter?: FunctionSignatureFilter
) => {
  const endpoint = endpoints[chain];
  const apiKey = getApiKey(chain);
  let res;
  if (!endpoint) {
    console.error(`WARNING: No Etherscan endpoint found for chain ${chain}.`);
    return [];
  }
  if (!apiKey) {
    res = (
      await retry(
        () =>
          axios.get(
            `${endpoint}/api?module=account&action=txlist&address=${address}&startblock=${startBlock}&endblock=${endBlock}`
          ),
        { factor: 1, retries: 3 }
      )
    ).data as any;
  } else {
    res = (
      await retry(
        () =>
          axios.get(
            `${endpoint}/api?module=account&action=txlist&address=${address}&startblock=${startBlock}&endblock=${endBlock}&apikey=${apiKey}`
          ),
        { factor: 1, retries: 3 }
      )
    ).data as any;
  }
  if (res.message === "OK") {
    const filteredResults = res.result.filter((tx: any) => {
      if (functionSignatureFilter) {
        const signature = tx.input.slice(0, 10); // 0x + 4 bytes of method id @todo bug to be reported
        // alternatively, we can use the method signature like const signature = tx.methodId;
        if (
          functionSignatureFilter.includeSignatures &&
          !functionSignatureFilter.includeSignatures.includes(signature)
        ) {
          return false;
        }
        if (
          functionSignatureFilter.excludeSignatures &&
          functionSignatureFilter.excludeSignatures.includes(signature)
        ) {
          return false;
        }
      }
      return true;
    });
    return filteredResults;
  } else if (res.message === "No transactions found") {
    console.info(`No Etherscan txs found for address ${address}.`);
    return [];
  }
  console.log(res);
  console.error(`WARNING: Etherscan did not return valid response for address ${address}.`);
  return [];
};

const etherscanDelay = 500; // in milliseconds

export const etherscanWait = () =>
  new Promise((resolve, _reject) => {
    setTimeout(() => {
      resolve("");
    }, etherscanDelay);
  });

export const wait = (ms: number) =>
  new Promise((resolve, _reject) => {
    setTimeout(() => {
      resolve("");
    }, ms);
  });

const locks = [] as ((value: unknown) => void)[];
export function getLock() {
  return new Promise((resolve) => {
    locks.push(resolve);
  });
}
function releaseLock() {
  const firstLock = locks.shift();
  if (firstLock !== undefined) {
    firstLock(null);
  }
}
function setTimer(timeBetweenTicks: number) {
  const timer = setInterval(() => {
    releaseLock();
  }, timeBetweenTicks);
  return timer;
}
setTimer(500); // Rate limit is 5 calls/s for etherscan's API
