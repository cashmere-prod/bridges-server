import Redis from "ioredis";
import hash from "object-hash";

const REDIS_URL = process.env.REDIS_URL;

let redis: Redis | undefined;

if (REDIS_URL) {
  redis = new Redis(REDIS_URL, {
    retryStrategy: (times) => {
      const delay = Math.min(times * 50, 2000);
      return delay;
    },
  });
} else {
  console.warn("REDIS_URL is not set; response caching is disabled for this process.");
}

interface APIEvent {
  pathParameters?: Record<string, any>;
  queryStringParameters?: Record<string, any>;
  body?: any;
}

/**
 * Upper bound on the number of cached handler closures kept in memory.
 *
 * The registry is written on every request and each entry retains a closure over that
 * request's event, so without a cap an unauthenticated client can grow it without limit by
 * varying a query parameter. Insertion order is used as a cheap FIFO eviction policy.
 */
const HANDLER_REGISTRY_LIMIT = 500;

export const handlerRegistry = new Map<string, Function>();

/**
 * Derives the cache key for one request.
 *
 * `route` is part of the hash because several endpoints take no path parameters, no query
 * string and no body. Without it, `/bridges`, `/bridgechains` and `/lastblocks` all
 * normalize to the same input and therefore share a single cache entry — whichever is
 * requested first would serve its body to the other two for the whole TTL.
 */
export const generateApiCacheKey = (event: APIEvent, route: string): string => {
  const eventToNormalize = {
    route,
    path: event.pathParameters || {},
    query: event.queryStringParameters || {},
    body: event.body || {},
  };

  return hash(eventToNormalize, {
    algorithm: "sha256",
    encoding: "hex",
    unorderedArrays: true,
    unorderedObjects: true,
  }).substring(0, 32);
};

export const CACHE_WARM_THRESHOLD = 1000 * 60 * 10;
export const DEFAULT_TTL = 60 * 70; // 70 minutes

/**
 * Whether a cached entry is close enough to expiry to be refreshed in the background.
 *
 * The remaining TTL is actually compared against the threshold. Previously this returned
 * true for every key that had any TTL at all, so each cache *hit* re-ran the expensive
 * handler and the cache shed no database load whatsoever.
 */
export const needsWarming = async (cacheKey: string): Promise<boolean> => {
  if (!redis) return false;
  const ttl = await redis.ttl(cacheKey);
  if (ttl === -1 || ttl === -2) return false;
  return ttl * 1000 < CACHE_WARM_THRESHOLD;
};

/// Keys currently being refreshed, so concurrent hits do not each start their own warm.
const warmingInFlight = new Set<string>();

export const warmCache = async (cacheKey: string): Promise<void> => {
  if (!redis) return;
  const handler = handlerRegistry.get(cacheKey);
  if (!handler) {
    return;
  }
  if (warmingInFlight.has(cacheKey)) {
    return;
  }
  warmingInFlight.add(cacheKey);
  try {
    const result = await handler();
    const parsedBody = JSON.parse(result.body);
    await redis.set(cacheKey, JSON.stringify(parsedBody), "EX", DEFAULT_TTL);
  } finally {
    warmingInFlight.delete(cacheKey);
  }
};

export const registerCacheHandler = (cacheKey: string, handler: Function) => {
  // Refreshing the key's position keeps hot routes from being evicted by a flood of
  // one-off keys.
  handlerRegistry.delete(cacheKey);
  handlerRegistry.set(cacheKey, handler);
  while (handlerRegistry.size > HANDLER_REGISTRY_LIMIT) {
    const oldest = handlerRegistry.keys().next();
    if (oldest.done) break;
    handlerRegistry.delete(oldest.value);
  }
};

export const getCacheKey = (...parts: (string | undefined)[]) => parts.filter(Boolean).join(":");

export const getCache = async (key: string): Promise<any> => {
  if (!redis) return null;
  const value = await redis.get(key);
  // Logged only on an actual hit; the previous version logged every lookup as a hit.
  if (value) {
    console.log("Cache HIT", key);
  }
  return value ? JSON.parse(value) : null;
};

export const setCache = async (key: string, value: any, ttl: number | null = DEFAULT_TTL): Promise<void> => {
  if (!redis) return;
  if (ttl === null) {
    await redis.set(key, JSON.stringify(value));
  } else {
    await redis.set(key, JSON.stringify(value), "EX", ttl);
  }
};

export const deleteCache = async (key: string): Promise<void> => {
  if (!redis) return;
  await redis.del(key);
};
