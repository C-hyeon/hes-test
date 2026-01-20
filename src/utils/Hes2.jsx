import { useState, useEffect, useRef } from "react";

const clamp = (v, min, max) => Math.max(min, Math.min(max, v));

const Hes2 = () => {
    const [logs, setLogs] = useState([]);
    const [status, setStatus] = useState("Initializing...");
    const [dataView, setDataView] = useState(null);

    const mountedRef = useRef(false);
    const inFlightRef = useRef(false);
    const abortRef = useRef(null);
    const seqRef = useRef(0);
    const retryRef = useRef(0);
    const dataRef = useRef(null);
    const hadNetworkErrorRef = useRef(false);

    const pushLog = (line) => {
        const timestamp = new Date().toLocaleTimeString();
        setLogs((prev) => [`[${timestamp}] ${line}`, ...prev].slice(0, 200));
    };

    const calcBackoffDelay = (baseMs) => {
        const attempt = retryRef.current;
        const exp = clamp(2 ** attempt, 1, 32);
        const jitter = 0.6 + Math.random() * 0.8;
        return Math.floor(baseMs * exp * jitter);
    };

    const scheduleNext = (ms) => {
        setTimeout(() => {
            if (!mountedRef.current) return;
            startLongPolling();
        }, ms);
    };

    const applyPatch = (base, patch) => {
        const next = { ...(base && typeof base === "object" ? base : {}) };

        if (patch?.unset?.length) {
            for (const k of patch.unset) delete next[k];
        }

        if (patch?.set && typeof patch.set === "object") {
            for (const [k, v] of Object.entries(patch.set)) next[k] = v;
        }

        return next;
    };

    const startLongPolling = async () => {
        if (!mountedRef.current) return;
        if (inFlightRef.current) return;

        inFlightRef.current = true;
        setStatus("서버 응답 대기 중...");

        const controller = new AbortController();
        abortRef.current = controller;

        try {
            const forceFull = hadNetworkErrorRef.current ? "&forceFull=1" : "";
            const url = `http://localhost:5000/api/events/subscribe?since=${seqRef.current}${forceFull}`;

            const response = await fetch(url, { signal: controller.signal });

            if (response.status === 502) {
                hadNetworkErrorRef.current = true;
                retryRef.current = clamp(retryRef.current + 1, 0, 10);
                const delay = calcBackoffDelay(250);
                setStatus(`502 발생... ${Math.ceil(delay / 1000)}s 후 재연결`);
                scheduleNext(delay);
                return;
            }

            if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);

            const result = await response.json();
            retryRef.current = 0;

            if (typeof result.seq === "number") seqRef.current = result.seq;

            if (result.status === "success") {
                if (result.full) {
                    dataRef.current = result.full;
                    setDataView(result.full);

                    hadNetworkErrorRef.current = false;

                    setStatus(`동기화 완료(full) (seq=${result.seq})`);
                    pushLog(`full 동기화 (seq=${result.seq})`);
                } else if (result.patch) {
                    const next = applyPatch(dataRef.current, result.patch);
                    dataRef.current = next;
                    setDataView(next);

                    setStatus(`이벤트 수신(patch) (seq=${result.seq})`);
                    pushLog(`patch 수신 (seq=${result.seq})`);
                } else {
                    setStatus(`이벤트 수신 (seq=${result.seq})`);
                    pushLog(`이벤트 수신 (seq=${result.seq})`);
                }
            } else if (result.status === "timeout") {
                setStatus(`변경 없음 (seq=${result.seq})`);
                pushLog(`타임아웃 (seq=${result.seq})`);
            } else {
                setStatus("알 수 없는 응답");
            }

            scheduleNext(0);
        } catch (error) {
            if (error?.name === "AbortError") return;

            hadNetworkErrorRef.current = true;

            retryRef.current = clamp(retryRef.current + 1, 0, 10);
            const delay = calcBackoffDelay(500);

            setStatus(`에러... ${Math.ceil(delay / 1000)}s 후 재연결`);
            pushLog(`에러: ${String(error.message ?? error)}`);
            scheduleNext(delay);
        } finally {
            inFlightRef.current = false;
        }
    };

    useEffect(() => {
        mountedRef.current = true;
        startLongPolling();

        return () => {
            mountedRef.current = false;
            if (abortRef.current) abortRef.current.abort();
        };
    }, []);

    return (
        <div style={{ padding: "20px" }}>
            <h2>Hybrid Event Synchronization</h2>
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

export default Hes2;
