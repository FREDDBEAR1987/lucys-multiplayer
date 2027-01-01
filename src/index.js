import { DurableObject } from "cloudflare:workers";

const MAX_PLAYERS = 10;
const MAX_CASINO_SOCKETS = 200;
const CASINO_ROOM_NAME = "lucys_cassino_hub";
const CASINO_BOT_KEY = "LUCYS_CASINO_SECRET_2026_V1";

// 1. Entrada do Worker: encaminha cada jogador para a sala certa
export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    // Se abrir o link direto no navegador, mostra que está online
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response(
        JSON.stringify({
          status: "online",
          servidor: "Lucys Cloudflare WS",
          modulos: ["multiplayer", "cassino_hub"],
        }),
        {
          headers: {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
          },
        }
      );
    }

    // Lê o nome da sala pela URL: wss://seu-link.workers.dev/?room=sala123
    const roomName =
      (url.searchParams.get("room") || "geral")
        .toLowerCase()
        .replace(/[^a-z0-9_-]/g, "")
        .slice(0, 32) || "geral";

    // Cria ou encontra a instância isolada dessa sala
    const id = env.GAME_ROOM.idFromName(roomName);
    const stub = env.GAME_ROOM.get(id);
    return stub.fetch(request);
  },
};

// 2. A Sala Multiplayer + Hub Privado do Cassino (WebSocket Hibernation)
export class GameRoom extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.states = new Map();
    this.closedSockets = new WeakSet();

    // Responde "ping" com "pong" automaticamente sem gastar processamento
    this.ctx.setWebSocketAutoResponse(
      new WebSocketRequestResponsePair("ping", "pong")
    );
  }

  async fetch(request) {
    const url = new URL(request.url);
    const roomParam = (url.searchParams.get("room") || "")
      .toLowerCase()
      .replace(/[^a-z0-9_-]/g, "");
    const isCasinoHub = roomParam === CASINO_ROOM_NAME;

    const existing = this.ctx.getWebSockets();
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    this.ctx.acceptWebSocket(server);

    const limite = isCasinoHub ? MAX_CASINO_SOCKETS : MAX_PLAYERS;
    if (existing.length >= limite) {
      server.send(JSON.stringify({ type: "error", reason: "sala_cheia" }));
      server.close(1008, "sala_cheia");
      return new Response(null, { status: 101, webSocket: client });
    }

    const id = crypto.randomUUID().slice(0, 12);

    // Conexão isolada do Hub de Cassino (não dispara eventos de sala multiplayer)
    if (isCasinoHub) {
      server.serializeAttachment({
        id,
        isCasino: true,
        role: "player",
        joined: true,
      });
      return new Response(null, { status: 101, webSocket: client });
    }

    // Sala normal dos jogos multiplayer (Tank Battle, Derby, etc.)
    const hasHost = existing.some((s) => s.deserializeAttachment()?.isHost);

    server.serializeAttachment({
      id,
      isCasino: false,
      name: `Player_${id.slice(0, 4)}`,
      extra: {},
      isHost: !hasHost,
      joined: false,
    });

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string") return;

    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }

    const me = ws.deserializeAttachment();
    if (!me) return;

    // ===== ROTEAMENTO PRIVADO DO HUB DE CASSINO =====
    if (me.isCasino) {
      // 1) Bot se autenticando como dona da banca
      if (msg.type === "casino_bot_auth") {
        if (msg.botKey !== CASINO_BOT_KEY) {
          ws.send(JSON.stringify({ type: "casino_error", reason: "auth_failed" }));
          ws.close(1008, "auth_failed");
          return;
        }

        // Fecha eventual conexão antiga travada da bot
        for (const s of this.ctx.getWebSockets()) {
          if (s !== ws && s.deserializeAttachment()?.role === "bot") {
            try {
              s.close(1000, "replaced_by_new_bot");
            } catch {}
          }
        }

        me.role = "bot";
        ws.serializeAttachment(me);
        ws.send(JSON.stringify({ type: "casino_bot_ready", id: me.id }));
        return;
      }

      // 2) Jogador pedindo saldo ou enviando aposta -> vai SOMENTE para a bot
      if (msg.type === "casino_req") {
        const botWs = this.ctx
          .getWebSockets()
          .find((s) => s.deserializeAttachment()?.role === "bot");

        if (!botWs) {
          ws.send(
            JSON.stringify({
              type: "casino_res",
              reqId: msg.reqId || null,
              data: {
                ok: false,
                motivo: "bot_offline",
                mensagem: "A Lucy está reconectando ao cassino. Tente novamente em 3 segundos!",
              },
            })
          );
          return;
        }

        try {
          botWs.send(
            JSON.stringify({
              type: "casino_req",
              from: me.id,
              reqId: msg.reqId || null,
              action: msg.action || "",
              token: msg.token || "",
              segredo: msg.segredo || "",
              aposta: msg.aposta,
              opcao: msg.opcao,
            })
          );
        } catch {
          ws.send(
            JSON.stringify({
              type: "casino_res",
              reqId: msg.reqId || null,
              data: {
                ok: false,
                motivo: "bot_offline",
                mensagem: "Falha ao falar com a bot. Tente novamente!",
              },
            })
          );
        }
        return;
      }

      // 3) Bot devolvendo resultado -> vai SOMENTE para o jogador dono da requisição
      if (msg.type === "casino_res" && me.role === "bot" && msg.to) {
        const targetWs = this.ctx
          .getWebSockets()
          .find((s) => s.deserializeAttachment()?.id === msg.to);

        if (targetWs) {
          try {
            targetWs.send(
              JSON.stringify({
                type: "casino_res",
                reqId: msg.reqId || null,
                data: msg.data,
              })
            );
          } catch {}
        }
        return;
      }

      return;
    }

    // ===== SALAS MULTIPLAYER NORMAIS (TANK BATTLE / DERBY) =====
    if (msg.type === "join") {
      me.name = String(msg.name || me.name).slice(0, 16);
      me.extra = msg.extra || {};
      me.joined = true;
      ws.serializeAttachment(me);

      const players = [];
      let hostId = me.isHost ? me.id : null;

      for (const s of this.ctx.getWebSockets()) {
        if (s === ws) continue;
        const info = s.deserializeAttachment();
        if (!info) continue;
        if (info.isHost) hostId = info.id;
        if (info.joined) {
          players.push({
            id: info.id,
            name: info.name,
            extra: info.extra,
            isHost: info.isHost,
            state: this.states.get(info.id) || {},
          });
        }
      }

      ws.send(
        JSON.stringify({
          type: "welcome",
          id: me.id,
          isHost: me.isHost,
          hostId,
          players,
        })
      );

      this.broadcast(
        {
          type: "player_joined",
          player: {
            id: me.id,
            name: me.name,
            extra: me.extra,
            isHost: me.isHost,
          },
        },
        ws
      );
      return;
    }

    if (msg.type === "state") {
      this.states.set(me.id, msg.data);
      this.broadcast({ type: "state", id: me.id, data: msg.data }, ws);
      return;
    }

    if (msg.type === "event") {
      this.broadcast(
        {
          type: "event",
          from: me.id,
          name: msg.name,
          payload: msg.payload,
        },
        ws
      );
      return;
    }

    if (msg.type === "host_sync" && me.isHost) {
      this.broadcast({ type: "host_sync", data: msg.data }, ws);
    }
  }

  async webSocketClose(ws, code) {
    this.handleDisconnect(ws);
    try {
      ws.close(code || 1000, "Desconectado");
    } catch {}
  }

  async webSocketError(ws) {
    this.handleDisconnect(ws);
  }

  handleDisconnect(ws) {
    if (this.closedSockets.has(ws)) return;
    this.closedSockets.add(ws);

    const me = ws.deserializeAttachment();
    if (!me || me.isCasino) return;

    this.states.delete(me.id);
    this.broadcast({ type: "player_left", id: me.id }, ws);

    if (me.isHost) {
      const remaining = this.ctx.getWebSockets().filter((s) => s !== ws);
      if (remaining.length > 0) {
        const nextWs = remaining[0];
        const nextInfo = nextWs.deserializeAttachment();
        if (nextInfo) {
          nextInfo.isHost = true;
          nextWs.serializeAttachment(nextInfo);
          this.broadcast({ type: "new_host", hostId: nextInfo.id }, ws);
        }
      }
    }
  }

  broadcast(data, excludeWs = null) {
    const payload = JSON.stringify(data);
    for (const client of this.ctx.getWebSockets()) {
      if (client === excludeWs) continue;
      try {
        client.send(payload);
      } catch {}
    }
  }
}
