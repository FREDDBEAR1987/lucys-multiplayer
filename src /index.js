import { DurableObject } from "cloudflare:workers";

const MAX_PLAYERS = 10;

// 1. Entrada do Worker: encaminha cada jogador para a sala certa
export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    // Se abrir o link direto no navegador, mostra que está online
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response(
        JSON.stringify({ status: "online", servidor: "Lucys Cloudflare WS" }),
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

// 2. A Sala Multiplayer (Durable Object com WebSocket Hibernation)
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
    const existing = this.ctx.getWebSockets();
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    this.ctx.acceptWebSocket(server);

    // Bloqueia se a sala já estiver lotada
    if (existing.length >= MAX_PLAYERS) {
      server.send(JSON.stringify({ type: "error", reason: "sala_cheia" }));
      server.close(1008, "sala_cheia");
      return new Response(null, { status: 101, webSocket: client });
    }

    // Verifica se já existe um Host na sala
    const hasHost = existing.some((s) => s.deserializeAttachment()?.isHost);
    const id = crypto.randomUUID().slice(0, 8);

    // Salva os dados do jogador anexados à conexão (sobrevive à hibernação)
    server.serializeAttachment({
      id,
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

    // Jogador confirmando entrada com nome/carro/cor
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

      // Envia boas-vindas só para quem entrou
      ws.send(
        JSON.stringify({
          type: "welcome",
          id: me.id,
          isHost: me.isHost,
          hostId,
          players,
        })
      );

      // Avisa os outros da sala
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

    // Posição, ângulo, HP (pacote rápido)
    if (msg.type === "state") {
      this.states.set(me.id, msg.data);
      this.broadcast({ type: "state", id: me.id, data: msg.data }, ws);
      return;
    }

    // Eventos instantâneos (tiro, batida, dano, power-up)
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

    // Sincronia de bots/mapa enviada apenas pelo Host atual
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
    if (!me) return;

    this.states.delete(me.id);
    this.broadcast({ type: "player_left", id: me.id }, ws);

    // Se o Host saiu, promove automaticamente o próximo jogador da sala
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
