// Chay tren Render: reverse proxy thuan. Moi HTTP request va WebSocket cua nguoi choi
// duoc dong goi thanh frame JSON gui qua tunnel cho receiver (chay o may local).
import { WebSocketServer, WebSocket } from "ws";
import { createServer, type ServerResponse } from "node:http";
import { timingSafeEqual } from "node:crypto";

const PORT = Number(process.env.PORT ?? 10000);
const SECRET = process.env.TUNNEL_SECRET ?? "";
if (!SECRET) throw new Error("Thieu TUNNEL_SECRET");

const safeEqual = (a: string, b: string) => {
    const x = Buffer.from(a), y = Buffer.from(b);
    return x.length === y.length && timingSafeEqual(x, y);
};

let tunnel: WebSocket | undefined;
const sockets = new Map<string, WebSocket>();
const pending = new Map<string, ServerResponse>();
let nextId = 0;

const toTunnel = (frame: object) => tunnel?.readyState === WebSocket.OPEN && tunnel.send(JSON.stringify(frame));

const http = createServer((req, res) => {
    if (!tunnel) { res.writeHead(503).end("receiver offline"); return; }
    const c = String(++nextId);
    const chunks: Buffer[] = [];
    pending.set(c, res);
    const timer = setTimeout(() => { if (pending.delete(c)) res.writeHead(504).end("timeout"); }, 30_000);
    res.on("close", () => { clearTimeout(timer); pending.delete(c); });
    req.on("data", (d) => chunks.push(d));
    req.on("end", () => toTunnel({
        c, t: "req", m: req.method, u: req.url, h: req.headers, b: Buffer.concat(chunks).toString("base64"),
    }));
});

const wss = new WebSocketServer({ noServer: true });
http.on("upgrade", (req, socket, head) => {
    const url = req.url ?? "/";
    const isTunnel = url.split("?")[0] === "/tunnel";
    if (isTunnel && !safeEqual(String(req.headers.authorization ?? ""), `Bearer ${SECRET}`)) {
        socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
        socket.destroy();
        return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => (isTunnel ? onTunnel(ws) : onClient(ws, url)));
});

function onTunnel(ws: WebSocket) {
    tunnel?.close(); // chi giu mot receiver
    tunnel = ws;
    console.log("Receiver ket noi");

    ws.on("message", (data) => {
        try {
            const f = JSON.parse(String(data));
            if (f.t === "res") {
                const res = pending.get(f.c);
                if (!res) return;
                pending.delete(f.c);
                res.writeHead(f.s, f.h).end(Buffer.from(f.b, "base64"));
            } else if (f.t === "msg") sockets.get(f.c)?.send(f.d);
            else if (f.t === "close") sockets.get(f.c)?.close();
        } catch { /* bo qua frame loi */ }
    });
    ws.on("close", () => {
        if (tunnel !== ws) return;
        tunnel = undefined;
        console.log("Receiver ngat ket noi");
        for (const s of sockets.values()) s.close(1013, "backend unavailable");
        sockets.clear();
        for (const r of pending.values()) r.writeHead(502).end("receiver lost");
        pending.clear();
    });
}

function onClient(ws: WebSocket, url: string) {
    if (!tunnel) { ws.close(1013, "backend unavailable"); return; }
    const c = String(++nextId);
    sockets.set(c, ws);
    toTunnel({ c, t: "open", u: url });
    ws.on("message", (data) => toTunnel({ c, t: "msg", d: String(data) }));
    ws.on("close", () => { if (sockets.delete(c)) toTunnel({ c, t: "close" }); });
}

// giu ket noi song qua proxy cua Render
setInterval(() => {
    tunnel?.ping();
    for (const s of sockets.values()) s.ping();
}, 25_000);

http.listen(PORT, () => console.log(`Relay chay o cong ${PORT}`));
