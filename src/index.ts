import Fastify from "fastify";
import websocket from "@fastify/websocket";
import redis from "@fastify/redis";
import { Client, Events, GatewayIntentBits } from "discord.js";
import type { WebSocket } from "ws";

function requireEnv(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) {
    throw new Error(`Missing or empty required environment variable: ${name}`);
  }
  return value;
}

const PORT = Number(process.env.PORT ?? 8080);
const REDIS_URL = requireEnv("REDIS_URL");
const DISCORD_TOKEN = requireEnv("DISCORD_TOKEN");
const DISCORD_CHANNEL_ID = requireEnv("DISCORD_CHANNEL_ID");
const CHANNEL = "discord:messages";

async function main() {
  const app = Fastify({ logger: true });

  await app.register(redis, { url: REDIS_URL });

  const subRedis = app.redis.duplicate();

  await app.register(websocket);

  const sockets = new Set<WebSocket>();

  await subRedis.subscribe(CHANNEL);

  subRedis.on("message", (channel, payload) => {
    if (channel !== CHANNEL) return;
    for (const socket of sockets) {
      if (socket.readyState === socket.OPEN) {
        socket.send(payload);
      }
    }
  });

  const discord = new Client({
    intents: [
      GatewayIntentBits.Guilds,
      GatewayIntentBits.GuildMessages,
      GatewayIntentBits.MessageContent,
    ],
  });

  app.get("/health", async (_req, reply) => {
    try {
      const redisOk = (await app.redis.ping()) === "PONG";
      const discordOk = discord.isReady();

      if (!redisOk || !discordOk) {
        return reply.code(503).send({ status: "degraded", redisOk, discordOk });
      }
      return reply.code(200).send({ status: "ok", redisOk, discordOk });
    } catch {
      return reply.code(503).send({ status: "error" });
    }
  });

  app.get("/ws", { websocket: true }, (socket) => {
    sockets.add(socket);
    app.log.info({ clients: sockets.size }, "WS client connected");

    socket.on("close", () => {
      sockets.delete(socket);
      app.log.info({ clients: sockets.size }, "WS client disconnected");
    });

    socket.on("error", (err) => {
      app.log.error({ err }, "WS socket error");
      sockets.delete(socket);
    });
  });

  app.get<{ Querystring: { before?: string } }>(
    "/messages",
    {
      schema: {
        querystring: {
          type: "object",
          properties: {
            before: { type: "string", pattern: "^[0-9]+-[0-9]+$" },
          },
        },
      },
    },
    async (request) => {
      const { before } = request.query;
      const pageSize = 50;

      const entries = await app.redis.xrevrange(
        "stream:discord",
        before ? `(${before}` : "+",
        "-",
        "COUNT",
        pageSize + 1,
      );

      const messages = entries.slice(0, pageSize).map(([streamId, fields]) => ({
        streamId,
        message: JSON.parse(fields[1]!),
      }));

      return {
        messages,
        nextCursor:
          entries.length > pageSize ? messages.at(-1)?.streamId : null,
      };
    },
  );

  discord.on("messageCreate", async (msg) => {
    if (msg.author.bot || msg.channelId !== DISCORD_CHANNEL_ID) return;

    const event = JSON.stringify({
      id: msg.id,
      channelId: msg.channelId,
      guildId: msg.guildId,
      author: msg.author.username,
      globalName: msg.author.globalName,
      avatar: msg.author.avatar,
      avatarUrl: msg.author.displayAvatarURL(),
      content: msg.content,
      createdAt: msg.createdAt.toISOString(),
      attachments: msg.attachments,
    });

    try {
      await app.redis.xadd(
        "stream:discord",
        "MAXLEN",
        "~",
        10000,
        "*",
        "payload",
        event,
      );
      await app.redis.publish(CHANNEL, event);
    } catch (err) {
      app.log.error({ err }, "Failed to push Discord message to Redis");
    }
  });

  discord.on(Events.ShardResume, (shardId, replayedEvents) => {
    app.log.info(
      { shardId, replayedEvents },
      "Discord gateway session resumed",
    );
  });

  discord.on(Events.ShardReady, (shardId, unavailableGuilds) => {
    app.log.info(
      { shardId, unavailableGuilds: unavailableGuilds?.size ?? 0 },
      "Discord shard ready",
    );
  });

  discord.on(Events.ShardDisconnect, (event, shardId) => {
    app.log.warn({ shardId, code: event.code }, "Discord shard disconnected");
  });

  discord.on(Events.ShardError, (err, shardId) => {
    app.log.error({ err, shardId }, "Discord shard WebSocket error");
  });

  const shutdown = async () => {
    discord.destroy();
    for (const socket of sockets) socket.close();
    await subRedis.quit();
    await app.close();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  await app.listen({ port: PORT, host: "0.0.0.0" });
  await discord.login(DISCORD_TOKEN);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
