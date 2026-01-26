const express = require("express");
const router = express.Router();
const { db } = require("../firebase/firebase");

const TIMEOUT_MS = 600000;
const SWEEP_MS = 1000;

const FIELD_WHITELIST = []; 

const state = {
    seq: 0,
    latestData: null,
    initialized: false,
    watchers: new Map(),
    unsubscribe: null,
    sweepTimer: null,
    lastPatchInfo: null, 
};

const pickFields = (data) => {
    if (!data || typeof data !== "object") return data;
    if (!FIELD_WHITELIST.length) return data;

    const out = {};
    for (const k of FIELD_WHITELIST) {
        if (Object.prototype.hasOwnProperty.call(data, k)) out[k] = data[k];
    }
    return out;
};

const buildPatch = (prev, next) => {
    const p = prev && typeof prev === "object" ? prev : {};
    const n = next && typeof next === "object" ? next : {};

    const set = {};
    const unset = [];

    const prevKeys = Object.keys(p);
    const nextKeys = Object.keys(n);
    const nextKeySet = new Set(nextKeys);

    for (const k of prevKeys) { if (!nextKeySet.has(k)) unset.push(k); }

    for (const k of nextKeys) {
        const pv = p[k];
        const nv = n[k];
        const bothObjects = pv && nv && typeof pv === "object" && typeof nv === "object";
        const changed = bothObjects ? JSON.stringify(pv) !== JSON.stringify(nv) : pv !== nv;
        if (changed) set[k] = nv;
    }

    return { set, unset };
};

const ensureSweeper = () => {
    if (state.sweepTimer) return;

    state.sweepTimer = setInterval(() => {
        if (!state.watchers.size) return;

        const now = Date.now();
        for (const [res, expireAt] of state.watchers.entries()) {
            if (expireAt > now) continue;

            state.watchers.delete(res);
            if (res.writableEnded) continue;
            try { res.json({ status: "timeout", seq: state.seq }); } catch (_) {}
        }
    }, SWEEP_MS);

    state.sweepTimer.unref?.();
};

const startListenerIfNeeded = () => {
    if (state.unsubscribe) return;
    ensureSweeper();
    const docRef = db.collection("TestCollection").doc("TestDocument");

    state.unsubscribe = docRef.onSnapshot(
        (doc) => {
            const raw = doc.exists ? doc.data() : null;
            const nextData = pickFields(raw);

            if (!state.initialized) {
                state.latestData = nextData;
                state.initialized = true;
                state.seq = Date.now();
                return;
            }

            const prevData = state.latestData;
            const prevSeq = state.seq; 

            state.latestData = nextData;
            
            const now = Date.now();
            if (now <= state.seq) {
                state.seq += 1;
            } else {
                state.seq = now;
            }

            const patch = buildPatch(prevData, nextData);
            const hasChanges = Object.keys(patch.set).length > 0 || patch.unset.length > 0;
            if (!hasChanges) return;

            state.lastPatchInfo = {
                fromSeq: prevSeq,
                toSeq: state.seq,
                patch: patch
            };

            for (const [res] of state.watchers.entries()) {
                state.watchers.delete(res);
                if (res.writableEnded) continue;
                try {
                    res.json({ status: "success", seq: state.seq, patch });
                } catch (_) {}
            }
        }, (error) => {
            console.error("[HES] Firestore snapshot error:", error?.message);
            for (const [res] of state.watchers.entries()) {
                state.watchers.delete(res);
                if (res.writableEnded) continue;
                try { res.status(500).json({ error: error.message }); } catch (_) {}
            }
        }
    );
};

router.get("/api/events/subscribe", (req, res) => {
    startListenerIfNeeded();

    res.setHeader("Cache-Control", "no-cache, no-store, must-revalidate");
    res.setHeader("Pragma", "no-cache");

    const forceFull = req.query.forceFull === "1";
    const since = Number(req.query.since);
    const sinceNum = Number.isFinite(since) ? since : 0;

    if (state.initialized && (forceFull || sinceNum < state.seq)) {
        if (!forceFull && state.lastPatchInfo && state.lastPatchInfo.fromSeq === sinceNum) {
             res.json({
                status: "success",
                seq: state.lastPatchInfo.toSeq,
                patch: state.lastPatchInfo.patch,
            });
            return;
        }

        res.json({
            status: "success",
            seq: state.seq,
            full: state.latestData,
        });
        return;
    }

    const expireAt = Date.now() + TIMEOUT_MS;
    state.watchers.set(res, expireAt);

    req.on("close", () => { state.watchers.delete(res); });
});

module.exports = router;