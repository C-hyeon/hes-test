import { useState, useEffect } from "react";

const WS_URL = "ws://localhost:5000/api/events/subscribe";
const BACKOFF_BASE_MS = 500;
const SILENCE_LIMIT_MS = 35000;     // 서버 Heartbeat(30초) + Pong 제한(2초) + 여유 시간

const calcBackoffDelay = (attempt) => {
    const exp = Math.min(2 ** attempt, 32);
    const jitter = 0.6 + Math.random() * 0.8;
    return Math.floor(BACKOFF_BASE_MS * exp * jitter);
};

const applyDelta = (base, payload) => {
    if (payload.full) return payload.full;

    const next = { ...base };
    for (const k of payload.unset) delete next[k];
    return Object.assign(next, payload.set);
};

const Hes3 = () => {
    const [logs, setLogs] = useState([]);
    const [status, setStatus] = useState("Initializing...");
    const [dataView, setDataView] = useState(null);

    useEffect(() => {
        let ws = null;
        let reconnectTimer = null;
        let silenceTimer = null;
        let attempt = 0;

        let committed = { taskId: null, data: {} };     // 마지막으로 성공한 TASK (taskId = 체크포인트)
        let staged = null;                              // δ는 적용했으나 success를 받지 못한 상태
        let lastSeq = 0;

        const pushLog = (line) => {
            const timestamp = new Date().toLocaleTimeString();
            setLogs((prev) => [`[${timestamp}] ${line}`, ...prev].slice(0, 200));
        };

        const reply = (type, { taskId, seq }) => {
            ws.send(JSON.stringify({ type, taskId, seq, payload: null }));
        };

        const disconnect = () => {
            clearTimeout(silenceTimer);
            clearTimeout(reconnectTimer);
            if (!ws) return;
            ws.onopen = ws.onmessage = ws.onclose = null;
            ws.close();
            ws = null;
        };

        const reconnect = (reason) => {
            disconnect();
            attempt += 1;
            const delay = calcBackoffDelay(attempt);
            setStatus(`연결 끊김... ${(delay / 1000).toFixed(1)}s 후 재연결`);
            pushLog(`${reason} (checkpoint=${committed.taskId})`);
            reconnectTimer = setTimeout(connect, delay);
        };

        const watchSilence = () => {
            clearTimeout(silenceTimer);
            silenceTimer = setTimeout(() => reconnect("서버 Heartbeat 없음"), SILENCE_LIMIT_MS);
        };

        const handleMessage = (message) => {
            const { type, taskId, seq, payload } = message;

            if (seq <= lastSeq) {
                // 재전송된 δ : 다시 적용하지 않고 수신 확인만 전송
                if (type === "delta") reply("success", message);
                return;
            }
            lastSeq = seq;

            switch (type) {
                case "delta":
                    staged = { taskId, data: applyDelta(committed.data, payload) };
                    reply("success", message);
                    pushLog(`${payload.full ? "전체 Snapshot" : "δ"} 수신 (taskId=${taskId}, seq=${seq})`);
                    break;
                case "success":
                    if (staged?.taskId !== taskId) break;
                    committed = staged;
                    staged = null;
                    setDataView(committed.data);
                    setStatus(`동기화 완료 (taskId=${taskId})`);
                    pushLog(`TASK SUCCESS (taskId=${taskId}, seq=${seq})`);
                    break;
                case "failure":
                    staged = null;
                    setStatus(`TASK 실패, 이전 상태 유지 (taskId=${committed.taskId})`);
                    pushLog(`TASK FAILURE (taskId=${taskId}, seq=${seq})`);
                    break;
                case "ping":
                    reply("pong", message);
                    break;
            }
        };

        const connect = () => {
            const checkpoint = committed.taskId;
            setStatus("서버 연결 중...");

            staged = null;
            lastSeq = 0;
            ws = new WebSocket(checkpoint === null ? WS_URL : `${WS_URL}?taskId=${checkpoint}`);
            watchSilence();

            ws.onopen = () => {
                setStatus("연결됨, 이벤트 대기 중...");
                pushLog(`Handshake 완료 (checkpoint=${checkpoint})`);
            };
            ws.onmessage = (event) => {
                attempt = 0;
                watchSilence();
                handleMessage(JSON.parse(event.data));
            };
            ws.onclose = (event) => reconnect(`연결 종료 code=${event.code}`);
        };

        connect();
        return disconnect;
    }, []);

    return (
        <div style={{ padding: "20px" }}>
            <h2>Extended Hybrid Event Synchronization</h2>
            <div style={{ marginBottom: "10px", padding: "10px", background: "#999999ff" }}>
                <strong>Current Status:</strong> {status}
            </div>

            <h3>Current Data (debug)</h3>
            <pre style={{ border: "1px solid #ccc", padding: "10px", maxHeight: "150px", overflow: "auto" }}>
                {JSON.stringify(dataView, null, 2)}
            </pre>

            <h3>Event Logs:</h3>
            <div style={{ height: "300px", overflowY: "scroll", border: "1px solid #ccc", padding: "10px" }}>
                {logs.map((log, index) => ( <div key={index}>{log}</div> ))}
            </div>
        </div>
    );
};

export default Hes3;
