# discord-backend-server

Backend for a live, read-only view of one Discord channel, built for the Railway take-home. A `discord.js` bot runs inside a Fastify server and listens to a single channel (`DISCORD_CHANNEL_ID`). It stores each human message in the Redis Stream `stream:discord` and publishes the same message on the Redis Pub/Sub channel `discord:messages`. Browsers load paginated history from `GET /messages` and get new messages over the `/ws` WebSocket. It pairs with the [discord-frontend](https://discord-frontend.up.railway.app) Next.js client.

**Stack:** Fastify 5, `@fastify/websocket`, `@fastify/redis` (ioredis), discord.js 14, TypeScript (ES modules), Redis.

**Live demo:** [https://discord-backend.up.railway.app](https://discord-backend.up.railway.app)

All of the code is in one file, `src/index.ts`.

## Architecture

1. **Ingest.** The bot logs in with the `Guilds`, `GuildMessages` and `MessageContent` intents. On `messageCreate`, it ignores messages from bot authors and any message whose `channelId` isn't `DISCORD_CHANNEL_ID`. It then serializes the message as JSON with `id`, `channelId`, `guildId`, `author`, `globalName`, `avatar`, `avatarUrl`, `content`, `createdAt` and `attachments`.
2. **Store, then publish.** The event is appended to `stream:discord` with `XADD stream:discord MAXLEN ~ 10000 * payload <json>`. Only after that write succeeds is the same JSON published with `app.redis.publish("discord:messages", event)`. Storing first means a message never shows up live and then disappears from history on reload. The `~` cap keeps roughly the newest 10,000 entries. If either Redis call fails, the error is logged and the message is dropped.
3. **Live fan-out.** A Redis connection that's subscribed can't run normal commands, so the server opens a second connection with `app.redis.duplicate()` and subscribes it to `discord:messages`. Each payload is forwarded as-is to every open socket in an in-memory `Set` whose `readyState` is `OPEN`. Sockets are removed on `close` or `error`. The `/ws` handler never reads frames from clients, so the socket only goes from server to client.
4. **History.** `GET /messages?before=<streamId>` reads `stream:discord` newest first with `XREVRANGE`, starting at `+` or at `(<before>`, which makes the cursor exclusive. It asks for 51 entries and returns 50. If the extra entry exists, `nextCursor` is the stream ID of the last returned entry; otherwise it's `null`. There's no consumer group and no `XREAD`. The Stream is only a history store that clients page through by ID.
5. **Health.** `GET /health` pings Redis and checks `discord.isReady()`. It returns 200 `{ status: "ok", redisOk, discordOk }` only when both are healthy. Otherwise it returns 503, either `degraded` with both flags or `error`.
6. **Startup.** `REDIS_URL`, `DISCORD_TOKEN` and `DISCORD_CHANNEL_ID` are checked at import time. If any is missing or empty, the process throws and exits with code 1. The HTTP server then listens on `0.0.0.0:$PORT` before `discord.login()`, so the port opens without waiting for Discord.
7. **Logging.** Fastify's built-in logger (`logger: true`) logs WebSocket connects and disconnects and Redis write failures. It also logs the Discord shard events `ShardReady`, `ShardResume`, `ShardDisconnect` and `ShardError`.
8. **Shutdown.** On `SIGINT` or `SIGTERM`, the server destroys the Discord client, closes every WebSocket, quits the subscriber connection, closes Fastify (which also closes the main Redis connection) and exits.

## API

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/messages` | Newest page of history |
| `GET` | `/messages?before=<streamId>` | The next older page. `before` must match `^[0-9]+-[0-9]+$`, otherwise Fastify returns 400 |
| `GET` | `/ws` | WebSocket upgrade. Each frame is one message JSON object. The server ignores anything the client sends |
| `GET` | `/health` | 200 when Redis and Discord are both ready, 503 otherwise |

`GET /messages` response:

```json
{
  "messages": [
    {
      "streamId": "1765600000000-0",
      "message": {
        "id": "1234567890",
        "channelId": "…",
        "guildId": "…",
        "author": "username",
        "globalName": "Display Name",
        "avatar": "…",
        "avatarUrl": "https://cdn.discordapp.com/…",
        "content": "hello",
        "createdAt": "2026-12-14T05:30:00.000Z",
        "attachments": []
      }
    }
  ],
  "nextCursor": "1765600000000-0"
}
```

To load the next page, pass `nextCursor` back as `?before=`. `nextCursor` is `null` on the last page.

## Environment variables

| Variable | Required | Description |
| --- | --- | --- |
| `REDIS_URL` | yes | Redis connection URL |
| `DISCORD_TOKEN` | yes | Discord bot token |
| `DISCORD_CHANNEL_ID` | yes | ID of the single Discord channel to stream |
| `PORT` | no | HTTP port, defaults to `8080`. Railway sets this for you |

The repo has no `.env.example`, although `.gitignore` keeps one un-ignored. The `dev` script loads `.env` with `node --env-file=.env`.

In the Discord Developer Portal, turn on the **Message Content Intent** for the bot. Without it, `content` arrives empty.

## Run locally

Needs Node.js with `--env-file` support (Node 20.6+).

```bash
npm install
# create .env with REDIS_URL, DISCORD_TOKEN and DISCORD_CHANNEL_ID
npm run dev         # node --env-file=.env --watch --import tsx src/index.ts
npm run typecheck   # tsc --noEmit
npm run build       # tsc -> dist/
npm start           # node dist/index.js
```

Don't run a local instance against the same Redis as a deployed instance. Each instance runs its own bot, so every message gets stored and published twice (see limitations).

## Deploying on Railway

- Add a Redis service to the project and set `REDIS_URL` on this service to reference it (for example `${{Redis.REDIS_URL}}`).
- Set `DISCORD_TOKEN` and `DISCORD_CHANNEL_ID`. Don't set `PORT`, because Railway provides it and the server binds to `0.0.0.0`.
- Build with `npm run build` and start with `npm start`. If Railway uses a build tool such as Nixpacks or Railpack, it runs these scripts by default for a Node project with a `build` script.
- Set the service's healthcheck path to `/health`, so a new deploy only receives traffic once Redis and Discord are ready.
- Generate a public domain. The browser connects to `/ws` directly, so the backend needs a public `https://` URL.
- Keep it at **one replica**. Every replica logs in to Discord and ingests messages, so more replicas means duplicates.
- Railway sends `SIGTERM` on redeploys, which the graceful shutdown handler covers.

## Known limitations / next steps

- **Duplicates with more than one instance.** There's no consumer group and no idempotency guard such as `SET msg:seen:<id> 1 NX`. Two instances sharing one Redis (for example a local dev run and the Railway deploy) each `XADD` and publish every message, so it appears twice in history and live. Next step: run ingestion in a single instance, or add `SET NX` dedupe by Discord message ID before `XADD`.
- **No backfill after a Gateway outage.** A resumed session replays missed events, and the server logs `ShardResume`. But if the session can't resume, messages posted while disconnected are never fetched from Discord's REST history. Next step: on reconnect, fetch recent channel messages and add any that are missing, deduped by ID.
- **No auth or origin check.** Anyone with the URL can read `/messages` and connect to `/ws`. Next step: check `Origin` on upgrade, add auth, and add rate limiting.
- **No heartbeat.** Half-open sockets (sleeping laptops, dropped networks) stay in the socket set until TCP times out. Next step: a ping/pong loop that terminates sockets that stop responding.
- **Write and publish aren't atomic.** If `PUBLISH` fails after `XADD`, clients only see that message after their next history refetch.
- **Bounded history.** `MAXLEN ~ 10000` trims the oldest messages, so very old history is dropped by design.
- **Only new messages.** Edits and deletes aren't captured, because the bot only listens for `messageCreate`.
- **One channel per deployment.** The channel is fixed by `DISCORD_CHANNEL_ID`.
