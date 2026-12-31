const { WebSocketServer } = require("ws");
const { db } = require("../firebase/firebase");

const WS_PATH = "/api/events/subscribe";
const REQUEST_TIMEOUT_MS = 2000;    // δ 전송 성공 판정 제한 시간
const MAX_RETRY = 3;                // 최초 전송 이후 재시도 횟수
const HEARTBEAT_MS = 30000;         // 해당 시간 동안 수신이 없으면 Ping 전송
const PONG_TIMEOUT_MS = 2000;       // Ping 이후 응답 제한 시간
const LOG_LIMIT = 100;              // 재연결 복구용 δ 로그 보관 개수
const PQ_LIMIT = 100;               // 세션별 Pending Queue 최대 길이

const FIELD_WHITELIST = [];

// Snapshot = { taskId, data }. 생성 이후 수정하지 않으므로 세션 간에 참조로 공유함
const store = {
    latest: null,           // DB에서 수신한 최신 Snapshot
    deltaLog: [],           // { from, to, delta, payload } : 연속된 Snapshot 사이의 δ
    sessions: new Set(),
    unsubscribe: null,
};

const pickFields = (data) => {
    if (!FIELD_WHITELIST.length) return data;

    const out = {};
    for (const k of FIELD_WHITELIST) {
        if (Object.hasOwn(data, k)) out[k] = data[k];
    }
    return out;
};

const computeDelta = (a, b) => {
    const set = {};
    const unset = [];

    for (const k of Object.keys(a)) { if (!Object.hasOwn(b, k)) unset.push(k); }

    for (const k of Object.keys(b)) {
        const av = a[k];
        const bv = b[k];
        const bothObjects = av && bv && typeof av === "object" && typeof bv === "object";
        const changed = bothObjects ? JSON.stringify(av) !== JSON.stringify(bv) : av !== bv;
        if (changed) set[k] = bv;
    }

    return { set, unset };
};

// 연속된 δ 로그를 하나의 δ로 병합
const mergeDeltas = (deltas) => {
    const set = new Map();
    const unset = new Set();

    for (const delta of deltas) {
        for (const k of delta.unset) { set.delete(k); unset.add(k); }
        for (const [k, v] of Object.entries(delta.set)) { unset.delete(k); set.set(k, v); }
    }

    return { set: Object.fromEntries(set), unset: [...unset] };
};

// A Zone → B Zone δ. 바로 이전 Snapshot과의 δ는 로그에 직렬화된 값을 모든 세션이 재사용
const buildTaskPayload = (aZone, bZone) => {
    const logged = store.deltaLog.findLast((e) => e.from === aZone.taskId && e.to === bZone.taskId);
    return logged ? logged.payload : JSON.stringify(computeDelta(aZone.data, bZone.data));
};

// 누락된 δ 로그가 남아 있으면 해당 로그만, 없으면 A Zone 전체 Snapshot으로 δ 구성
const buildRecoveryPayload = (checkpoint, aZone) => {
    const start = store.deltaLog.findIndex((e) => e.from === checkpoint);
    if (start === -1) return JSON.stringify({ full: aZone.data });
    return JSON.stringify(mergeDeltas(store.deltaLog.slice(start).map((e) => e.delta)));
};

class Session {
    constructor(ws, checkpoint) {
        this.ws = ws;
        this.checkpoint = checkpoint;
        this.seq = 0;
        this.aZone = null;
        this.bZone = null;
        this.pq = [];
        this.task = null;
        this.heartbeatTimer = null;
        this.resetHeartbeat();
    }

    // payload는 이미 직렬화된 JSON 문자열
    encode(type, taskId, payload = "null") {
        this.seq += 1;
        return `{"type":"${type}","taskId":${taskId},"seq":${this.seq},"payload":${payload}}`;
    }

    // 연결 직후 : 클라이언트의 체크포인트와 A Zone의 TASK ID 비교
    open() {
        this.aZone = store.latest;
        this.bZone = store.latest;
        if (this.checkpoint === this.aZone.taskId) return;

        this.startTask(buildRecoveryPayload(this.checkpoint, this.aZone), true);
    }

    onEvent(snapshot) {
        if (!this.task) {
            this.applyToBZone(snapshot);
            return;
        }

        // δ는 항상 A Zone 기준으로 산출되므로, 중간 Snapshot을 버려도 최종 상태는 유실되지 않음
        if (this.pq.length >= PQ_LIMIT) this.pq.shift();
        this.pq.push(snapshot);
    }

    applyToBZone(snapshot) {
        this.bZone = snapshot;
        this.startTask(buildTaskPayload(this.aZone, this.bZone), false);
    }

    startTask(payload, isRecovery) {
        const { taskId } = this.bZone;
        const message = this.encode("delta", taskId, payload);
        this.task = { taskId, seq: this.seq, message, isRecovery, retry: 0, timer: null };
        this.sendDelta();
    }

    // 재전송 시에도 같은 seq를 사용하여 클라이언트가 중복 수신을 판별할 수 있게 함
    sendDelta() {
        this.ws.send(this.task.message);
        this.task.timer = setTimeout(() => this.onRequestTimeout(), REQUEST_TIMEOUT_MS);
    }

    onRequestTimeout() {
        if (this.task.retry >= MAX_RETRY) {
            this.failTask();
            return;
        }
        this.task.retry += 1;
        this.sendDelta();
    }

    completeTask() {
        const { taskId, timer } = this.task;
        clearTimeout(timer);
        this.task = null;

        this.aZone = this.bZone;
        this.ws.send(this.encode("success", taskId));
        this.runPending();
    }

    failTask() {
        const { taskId, isRecovery } = this.task;
        this.task = null;

        this.bZone = this.aZone;
        this.ws.send(this.encode("failure", taskId));

        // 복구 실패 시 클라이언트 상태가 A Zone과 다르므로, 체크포인트부터 다시 연결하게 함
        if (isRecovery) {
            this.dispose();
            this.ws.close(4000, "recovery failed");
            return;
        }
        this.runPending();
    }

    runPending() {
        if (this.pq.length) this.applyToBZone(this.pq.shift());
    }

    onMessage(raw) {
        this.resetHeartbeat();

        let message;
        try { message = JSON.parse(raw); } catch { return; }

        // 클라이언트가 보내는 success는 δ 수신 확인을 의미함
        if (!this.task || message?.type !== "success") return;
        if (message.taskId === this.task.taskId && message.seq === this.task.seq) this.completeTask();
    }

    resetHeartbeat() {
        clearTimeout(this.heartbeatTimer);
        this.heartbeatTimer = setTimeout(() => this.ping(), HEARTBEAT_MS);
    }

    ping() {
        this.ws.send(this.encode("ping", this.aZone?.taskId ?? null));
        this.heartbeatTimer = setTimeout(() => this.ws.terminate(), PONG_TIMEOUT_MS);
    }

    dispose() {
        store.sessions.delete(this);
        clearTimeout(this.heartbeatTimer);
        clearTimeout(this.task?.timer);
        this.task = null;
        this.pq = [];
    }
}

const onSnapshot = (data) => {
    const prev = store.latest;

    if (!prev) {
        store.latest = { taskId: Date.now(), data };
        for (const session of store.sessions) session.open();
        return;
    }

    const delta = computeDelta(prev.data, data);
    if (!Object.keys(delta.set).length && !delta.unset.length) return;

    // 서버가 재시작되어도 이전 TASK ID와 겹치지 않도록 타임스탬프 사용
    const next = { taskId: Math.max(Date.now(), prev.taskId + 1), data };
    store.latest = next;

    store.deltaLog.push({ from: prev.taskId, to: next.taskId, delta, payload: JSON.stringify(delta) });
    if (store.deltaLog.length > LOG_LIMIT) store.deltaLog.shift();

    for (const session of store.sessions) session.onEvent(next);
};

// 연결된 클라이언트가 없어도 δ 로그가 쌓이도록 Listener는 계속 유지함
const startListenerIfNeeded = () => {
    if (store.unsubscribe) return;

    store.unsubscribe = db.collection("TestCollection").doc("TestDocument").onSnapshot(
        (doc) => onSnapshot(pickFields(doc.exists ? doc.data() : {})),
        (error) => {
            // 오류가 발생한 Listener는 종료되므로, 다음 연결 시 새로 등록함
            console.error("[HES3] Firestore snapshot error:", error?.message);
            store.unsubscribe = null;
            for (const { ws } of store.sessions) ws.close(1011, "database stream error");
        }
    );
};

const parseCheckpoint = (url) => {
    const value = new URL(url, "http://localhost").searchParams.get("taskId");
    return value ? Number(value) : null;
};

const attachHes3 = (server) => {
    const wss = new WebSocketServer({ server, path: WS_PATH, maxPayload: 1024 });

    wss.on("connection", (ws, req) => {
        const session = new Session(ws, parseCheckpoint(req.url));
        store.sessions.add(session);

        ws.on("message", (raw) => session.onMessage(raw));
        ws.on("close", () => session.dispose());
        ws.on("error", (error) => console.error("[HES3] WebSocket error:", error.message));

        startListenerIfNeeded();
        if (store.latest) session.open();
    });

    return wss;
};

module.exports = attachHes3;
