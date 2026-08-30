import fastify, { FastifyInstance } from "fastify";
import cors from "@fastify/cors";
import dotenv from "dotenv";
import getBridgeVolume from "../handlers/getBridgeVolume";
import getBridgeVolumeBySlug from "../handlers/getBridgeVolumeBySlug";
import getBridges from "../handlers/getBridges";
import getBridge from "../handlers/getBridge";
import getBridgeChains from "../handlers/getBridgeChains";
import getLargeTransactions from "../handlers/getLargeTransactions";
import getLastBlocks from "../handlers/getLastBlocks";
import getNetflows from "../handlers/getNetflows";
import getTransactions from "../handlers/getTransactions";
import runAdapter from "../handlers/runAdapter";
import getBridgeStatsOnDay from "../handlers/getBridgeStatsOnDay";
import { generateApiCacheKey, registerCacheHandler, warmCache, needsWarming, setCache, getCache } from "../utils/cache";
import { startHealthMonitoring, getHealthStatus } from "./health";
import { timingSafeEqual } from "crypto";

dotenv.config();

/**
 * Shared secret required by the write/administrative routes.
 *
 * `POST /run-adapter` triggers a full adapter run: outbound RPC and block-explorer calls
 * plus writes to the transactions tables. It was reachable by any unauthenticated caller,
 * which is both a data-integrity problem and a way to burn the third-party API quotas the
 * indexer depends on. There is no safe default here, so when the variable is unset the
 * route fails closed rather than staying open.
 */
const INTERNAL_API_KEY = process.env.INTERNAL_API_KEY;

if (!INTERNAL_API_KEY) {
  console.warn("INTERNAL_API_KEY is not set; POST /run-adapter and the detailed healthcheck are disabled.");
}

/// Constant-time comparison, so a caller cannot recover the key one byte at a time from
/// response-timing differences.
const isAuthorized = (presented: unknown): boolean => {
  if (!INTERNAL_API_KEY || typeof presented !== "string") return false;
  const a = Buffer.from(presented);
  const b = Buffer.from(INTERNAL_API_KEY);
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
};

const requireInternalKey = async (request: any, reply: any) => {
  if (!isAuthorized(request.headers["x-api-key"])) {
    return reply.code(401).send({ error: "Unauthorized" });
  }
};

const server: FastifyInstance = fastify({
  logger: true,
  connectionTimeout: 60000,
  keepAliveTimeout: 65000,
});

server.addHook("onRequest", async (_, reply) => {
  reply.raw.setTimeout(55000);
});

const lambdaToFastify = (handler: Function) => async (request: any, reply: any) => {
  const event = {
    pathParameters: request.params,
    queryStringParameters: request.query,
    body: request.body,
  };

  // The route pattern (not the resolved URL) identifies the handler, so parameterised
  // routes still share a cache entry per distinct parameter set while zero-parameter
  // routes no longer collide with each other. `routeOptions.url` is the Fastify v5 name;
  // `routerPath` is kept as a fallback for older versions and for injected requests.
  const route: string =
    request.routeOptions?.url ?? request.routerPath ?? `${request.method} ${request.url.split("?")[0]}`;

  const cacheKey = generateApiCacheKey(event, route);
  const cachedData = await getCache(cacheKey);

  registerCacheHandler(cacheKey, () => handler(event));

  if (cachedData) {
    if (await needsWarming(cacheKey)) {
      warmCache(cacheKey);
    }
    return reply.code(200).send(cachedData);
  }

  try {
    const timeout = new Promise((_, reject) => {
      setTimeout(() => {
        reject(new Error("Request timeout"));
      }, 50000);
    });

    const result = await Promise.race([handler(event), timeout]);
    const parsedBody = JSON.parse(result.body);
    await setCache(cacheKey, parsedBody);
    return reply.code(result.statusCode).send(parsedBody);
  } catch (error: any) {
    request.log.error(error);

    if (error.message === "Request timeout") {
      return reply.code(504).send({
        error: "Gateway Timeout",
        message: "Request took too long to process",
      });
    }

    // The raw `error.message` was previously returned to the client. Handler errors here
    // originate from `postgres` and from third-party HTTP clients, whose messages routinely
    // embed connection strings, SQL fragments and upstream URLs with API keys in the query
    // string. The detail stays in the server log; the client gets a fixed body.
    return reply.code(500).send({
      error: "Internal Server Error",
      message: "An unexpected error occurred",
    });
  }
};

const start = async () => {
  try {
    // `origin: true` reflects whatever `Origin` the caller sends, which is what makes a
    // cross-origin request credentialed-capable. This API serves public read-only data, so
    // a wildcard is the correct posture: browsers refuse to attach credentials to `*`.
    // Set ALLOWED_ORIGINS (comma-separated) to restrict it further.
    const allowedOrigins = (process.env.ALLOWED_ORIGINS ?? "")
      .split(",")
      .map((origin) => origin.trim())
      .filter((origin) => origin.length > 0);

    await server.register(cors, {
      origin: allowedOrigins.length > 0 ? allowedOrigins : "*",
      credentials: false,
      methods: ["GET", "POST", "OPTIONS"],
    });

    server.get("/bridgedaystats/:timestamp/:chain", lambdaToFastify(getBridgeStatsOnDay));
    server.get("/bridgevolume/:chain", lambdaToFastify(getBridgeVolume));
    server.get("/bridgevolume/slug/:slug", lambdaToFastify(getBridgeVolumeBySlug));
    server.get("/bridges", lambdaToFastify(getBridges));
    server.get("/bridge/:id", lambdaToFastify(getBridge));
    server.get("/bridgechains", lambdaToFastify(getBridgeChains));
    server.get("/largetransactions/:chain", lambdaToFastify(getLargeTransactions));
    server.get("/lastblocks", lambdaToFastify(getLastBlocks));
    server.get("/netflows/:period", lambdaToFastify(getNetflows));
    server.get("/transactions/:id", lambdaToFastify(getTransactions));
    server.post("/run-adapter", { preHandler: requireInternalKey }, lambdaToFastify(runAdapter));

    // The public probe answers only the question a load balancer asks. The full payload
    // (hostname, core count, memory sizes, CPU history) is infrastructure reconnaissance
    // and is now behind the same internal key as the write route.
    server.get("/healthcheck", async (_, reply) => {
      const { health, statusCode } = getHealthStatus();
      return reply.code(statusCode).send({ status: health.status, timestamp: health.timestamp });
    });
    server.get("/healthcheck/details", { preHandler: requireInternalKey }, async (_, reply) => {
      const { health, statusCode } = getHealthStatus();
      return reply.code(statusCode).send(health);
    });

    startHealthMonitoring();

    const port = process.env.PORT ? parseInt(process.env.PORT) : 3000;
    await server.listen({ port, host: "0.0.0.0" });
    console.log(`Server listening on port ${port}`);
    console.log("\nAvailable routes:");
    server.ready(() => {
      console.log(server.printRoutes());
    });
  } catch (err) {
    server.log.error(err);
    process.exit(1);
  }
};

start();
