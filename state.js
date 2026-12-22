// Durable JSON-file state for igcount.
//
// Before, every piece of state (pending verifications, user ticket channels,
// leaderboard message ids, progress settings, channel view counts) lived only
// in in-memory Maps, so any restart/redeploy lost it: pending verifications
// vanished mid-flow, ticket channels were orphaned/duplicated, and the
// leaderboard posted a fresh message instead of editing the old one.
//
// This persists the durable subset to one JSON file with atomic
// write-temp-then-rename. Set STATE_FILE (or DATA_DIR) to a path on a
// persistent volume in production; the default is ./data/state.json next to
// index.js. On hosts with an ephemeral filesystem and no volume, state still
// survives process restarts within the same container, but not redeploys --
// point STATE_FILE at a mounted volume for that.
const fs = require('fs');
const path = require('path');

const STATE_FILE = process.env.STATE_FILE
    || path.join(process.env.DATA_DIR || path.join(__dirname, 'data'), 'state.json');

const PENDING_TTL_MS = 15 * 60 * 1000; // matches the in-memory cleanup interval

let saveTimer = null;
let getSnapshot = null;

function loadState() {
    try {
        const raw = fs.readFileSync(STATE_FILE, 'utf8');
        const data = JSON.parse(raw);
        const now = Date.now();
        if (Array.isArray(data.verifiedAccounts)) {
            data.verifiedAccounts = data.verifiedAccounts.filter(
                ([key, v]) => !(String(key).includes('_pending') && v && now - v.timestamp > PENDING_TTL_MS),
            );
        }
        console.log(`💾 Loaded persisted state from ${STATE_FILE}`);
        return data;
    } catch (error) {
        if (error.code !== 'ENOENT') {
            console.error(`⚠️ Could not load state file (${error.message}); starting fresh`);
            try { fs.renameSync(STATE_FILE, `${STATE_FILE}.corrupt-${Date.now()}`); } catch { /* ignore */ }
        }
        return {};
    }
}

function writeStateSync() {
    if (!getSnapshot) return;
    try {
        fs.mkdirSync(path.dirname(STATE_FILE), { recursive: true });
        const tmp = `${STATE_FILE}.${process.pid}.tmp`;
        fs.writeFileSync(tmp, JSON.stringify(getSnapshot(), null, 2));
        fs.renameSync(tmp, STATE_FILE);
    } catch (error) {
        console.error('⚠️ Failed to persist state:', error.message);
    }
}

function scheduleSave() {
    if (saveTimer) return;
    saveTimer = setTimeout(() => { saveTimer = null; writeStateSync(); }, 250);
    if (saveTimer.unref) saveTimer.unref();
}

function flushState() {
    if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
    writeStateSync();
}

class PersistedMap extends Map {
    set(key, value) { super.set(key, value); scheduleSave(); return this; }
    delete(key) { const had = super.delete(key); if (had) scheduleSave(); return had; }
    clear() { if (this.size) { super.clear(); scheduleSave(); } }
}

function initState(snapshotFn) {
    getSnapshot = snapshotFn;
}

module.exports = { STATE_FILE, loadState, initState, scheduleSave, flushState, PersistedMap };
