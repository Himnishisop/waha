const express = require('express');
const mqtt = require('mqtt');
const { GoogleGenAI } = require('@google/genai');
const { createClient } = require('@supabase/supabase-js');
require('dotenv').config();

process.on('unhandledRejection', (err) => {
    console.error('❌ [UNHANDLED REJECTION]:', err && err.message ? err.message : err);
});
process.on('uncaughtException', (err) => {
    console.error('❌ [UNCAUGHT EXCEPTION]:', err && err.message ? err.message : err);
});

// 1. Express Server + CORS
const app = express();
app.use(express.json({ limit: '1mb' }));

app.use((req, res, next) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, x-api-key');
    if (req.method === 'OPTIONS') {
        return res.sendStatus(204);
    }
    next();
});

const PORT = process.env.PORT || 8000;
const API_KEY = process.env.ESP32_API_KEY || process.env.DRAKE_API_KEY || "1234";
const MODEL_NAME = 'gemini-3.5-flash-lite';

// 2. MQTT Setup (WSS TLS on Port 8884)
const MQTT_URL = process.env.MQTT_URL || 'wss://broker.hivemq.com:8884/mqtt';
const MQTT_PREFIX = (process.env.MQTT_PREFIX || 'bombeat/lights').replace(/^\/+|\/+$/g, '');
let mqttConnected = false;
let latestHubTelemetry = "NO TELEMETRY";

const mqttOptions = {
    clientId: 'drake-core-' + Math.random().toString(16).substring(2, 10),
    clean: true,
    reconnectPeriod: 3000,
    connectTimeout: 10000,
};
if (process.env.MQTT_USERNAME) {
    mqttOptions.username = process.env.MQTT_USERNAME;
    mqttOptions.password = process.env.MQTT_PASSWORD || '';
}

const mqttClient = mqtt.connect(MQTT_URL, mqttOptions);

mqttClient.on('connect', () => {
    mqttConnected = true;
    console.log(`⚡ [MQTT] Connected to ${MQTT_URL}`);
    mqttClient.subscribe(`${MQTT_PREFIX}/status`, { qos: 0 }, (err) => {
        if (err) console.error('❌ [MQTT SUBSCRIBE]:', err.message);
    });
});

mqttClient.on('message', (topic, payload) => {
    if (topic === `${MQTT_PREFIX}/status`) {
        latestHubTelemetry = payload ? payload.toString() : "NO TELEMETRY";
        console.log(`📡 [MQTT STATUS] ${latestHubTelemetry}`);
    }
});

mqttClient.on('error', (err) => {
    console.error('❌ [MQTT ERROR]:', err && err.message ? err.message : err);
});

mqttClient.on('close', () => {
    mqttConnected = false;
});

function publishMqtt(subtopic, payload) {
    const topic = `${MQTT_PREFIX}/${subtopic}`;
    if (!mqttClient || !mqttClient.connected) {
        console.error(`❌ [MQTT] Cannot publish to ${topic}: disconnected`);
        return false;
    }
    try {
        mqttClient.publish(topic, String(payload), { qos: 0, retain: false }, (err) => {
            if (err) console.error(`❌ [MQTT PUB ERR] ${topic}:`, err.message);
            else console.log(`📤 [MQTT PUB] ${topic} <= ${payload}`);
        });
        return true;
    } catch (e) {
        console.error(`❌ [MQTT PUB EXCEPTION] ${topic}:`, e.message);
        return false;
    }
}

function hexToClkPacket(hexColor) {
    const clean = String(hexColor || '#FFFFFF').replace('#', '').padEnd(6, '0');
    const r = (parseInt(clean.slice(0, 2), 16) || 0).toString(16).toUpperCase().padStart(2, '0');
    const g = (parseInt(clean.slice(2, 4), 16) || 0).toString(16).toUpperCase().padStart(2, '0');
    const b = (parseInt(clean.slice(4, 6), 16) || 0).toString(16).toUpperCase().padStart(2, '0');
    return `7E 00 05 03 ${r} ${g} ${b} 00 EF`;
}

function executeLightCommand(cmd) {
    if (!cmd || typeof cmd !== 'object') return false;
    const { target, state, hex } = cmd;

    if (target === 'all') {
        const nextState = state === 'OFF' ? 'OFF' : 'ON';
        const ok = publishMqtt('all', nextState);
        if (ok && nextState === 'ON' && hex) {
            setTimeout(() => publishMqtt('clk/rgb', hexToClkPacket(hex)), 1200);
        }
        return ok;
    }

    if (target === 'clk') {
        if (state === 'OFF') return publishMqtt('clk', 'OFF');
        const ok = publishMqtt('clk', 'ON');
        if (ok && hex) {
            setTimeout(() => publishMqtt('clk/rgb', hexToClkPacket(hex)), 600);
        }
        return ok;
    }

    if (target === 'gatt') {
        return publishMqtt('gatt', state === 'OFF' ? 'OFF' : 'ON');
    }

    if (target === 'preset' && cmd.preset_data && typeof cmd.preset_data === 'object') {
        const p = cmd.preset_data;
        if (p.clk_state === 'OFF') {
            publishMqtt('clk', 'OFF');
        } else if (p.clk_state === 'ON') {
            publishMqtt('clk', 'ON');
            if (p.clk_hex) {
                setTimeout(() => publishMqtt('clk/rgb', hexToClkPacket(p.clk_hex)), 600);
            }
        }
        if (p.gatt_state === 'ON' || p.gatt_state === 'OFF') {
            setTimeout(() => publishMqtt('gatt', p.gatt_state), 2200);
        }
        return true;
    }

    return false;
}

// 3. Initialize Gemini & Supabase
const ai = new GoogleGenAI({ apiKey: process.env.GEMINI_API_KEY });
const supabase = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY);

// In-memory presence state fallback if Supabase write fails
let fallbackPresenceConfig = {
    auto_on_present: false,
    light_target: 'all',
    light_hex: null,
    preset_name: null,
    last_state: 'UNKNOWN',
    last_updated: null
};

function parseJsonSafe(rawText) {
    if (!rawText || typeof rawText !== 'string') return null;
    const cleaned = rawText
        .trim()
        .replace(/^```json\s*/i, '')
        .replace(/^```\s*/i, '')
        .replace(/```\s*$/i, '')
        .trim();
    try {
        return JSON.parse(cleaned);
    } catch (_) {
        const match = cleaned.match(/\{[\s\S]*\}/);
        if (match) {
            try {
                return JSON.parse(match[0]);
            } catch (_) {
                return null;
            }
        }
        return null;
    }
}

async function generateDrakeText(prompt) {
    const res = await ai.models.generateContent({
        model: MODEL_NAME,
        contents: prompt
    });
    return res && typeof res.text === 'string' ? res.text.trim() : "";
}

// --- DATABASE HELPERS ---
async function getPersonalMemory() {
    try {
        const { data, error } = await supabase
            .from('drake_memory')
            .select('data')
            .eq('id', 'main')
            .maybeSingle();

        if (error || !data || !data.data) {
            return {
                owner_name: "Himnish",
                core_memories: [],
                light_presets: {},
                presence_config: { ...fallbackPresenceConfig }
            };
        }
        const mem = data.data;
        if (!Array.isArray(mem.core_memories)) mem.core_memories = [];
        if (!mem.light_presets || typeof mem.light_presets !== 'object') mem.light_presets = {};
        mem.presence_config = {
            ...fallbackPresenceConfig,
            ...(mem.presence_config && typeof mem.presence_config === 'object' ? mem.presence_config : {})
        };
        fallbackPresenceConfig = { ...mem.presence_config };
        return mem;
    } catch (e) {
        console.error('❌ [getPersonalMemory]:', e.message);
        return {
            owner_name: "Himnish",
            core_memories: [],
            light_presets: {},
            presence_config: { ...fallbackPresenceConfig }
        };
    }
}

async function savePersonalMemory(jsonPayload) {
    if (jsonPayload && jsonPayload.presence_config) {
        fallbackPresenceConfig = { ...fallbackPresenceConfig, ...jsonPayload.presence_config };
    }
    try {
        const { error } = await supabase
            .from('drake_memory')
            .upsert({ id: 'main', data: jsonPayload }, { onConflict: 'id' });
        if (error) console.error('❌ [savePersonalMemory]:', error.message);
    } catch (e) {
        console.error('❌ [savePersonalMemory exception]:', e.message);
    }
}

async function getBusinessMemory() {
    try {
        const { data, error } = await supabase
            .from('business_instructions')
            .select('data')
            .eq('id', 'main')
            .maybeSingle();

        if (error || !data || !data.data) {
            return { business_name: "BOMBEAT", location: "Mumbai", owner_instructions: [] };
        }
        const biz = data.data;
        if (!Array.isArray(biz.owner_instructions)) biz.owner_instructions = [];
        return biz;
    } catch (e) {
        console.error('❌ [getBusinessMemory]:', e.message);
        return { business_name: "BOMBEAT", location: "Mumbai", owner_instructions: [] };
    }
}

async function saveBusinessMemory(jsonPayload) {
    try {
        const { error } = await supabase
            .from('business_instructions')
            .upsert({ id: 'main', data: jsonPayload }, { onConflict: 'id' });
        if (error) {
            console.error('❌ [saveBusinessMemory]:', error.message);
            return false;
        }
        return true;
    } catch (e) {
        console.error('❌ [saveBusinessMemory exception]:', e.message);
        return false;
    }
}

async function getChatRecord(recordId) {
    try {
        const { data, error } = await supabase
            .from('chats_history')
            .select('chat_history, overall_info, sender_name, updated_at')
            .eq('phone_number', String(recordId))
            .maybeSingle();

        if (error || !data) {
            return { chat_history: [], overall_info: "", sender_name: "", updated_at: null };
        }
        return {
            chat_history: Array.isArray(data.chat_history) ? data.chat_history.slice(-10) : [],
            overall_info: typeof data.overall_info === 'string' ? data.overall_info : "",
            sender_name: typeof data.sender_name === 'string' ? data.sender_name : "",
            updated_at: data.updated_at || null
        };
    } catch (e) {
        console.error('❌ [getChatRecord]:', e.message);
        return { chat_history: [], overall_info: "", sender_name: "", updated_at: null };
    }
}

async function saveChatRecord(recordId, displayName, history, overallInfo) {
    const trimmedHistory = Array.isArray(history) ? history.slice(-10) : [];
    const safeOverall = typeof overallInfo === 'string' ? overallInfo : "";

    try {
        const { error } = await supabase
            .from('chats_history')
            .upsert({
                phone_number: String(recordId),
                sender_name: String(displayName || recordId),
                chat_history: trimmedHistory,
                overall_info: safeOverall,
                updated_at: new Date().toISOString()
            }, { onConflict: 'phone_number' });

        if (error) {
            console.error('❌ [saveChatRecord]:', error.message);
        }
    } catch (e) {
        console.error('❌ [saveChatRecord exception]:', e.message);
    }
}

async function getAllChats() {
    try {
        const { data, error } = await supabase
            .from('chats_history')
            .select('phone_number, sender_name, chat_history, overall_info, updated_at')
            .order('updated_at', { ascending: false });
        if (error || !Array.isArray(data)) return [];
        return data;
    } catch (e) {
        console.error('❌ [getAllChats]:', e.message);
        return [];
    }
}

async function appendPermanentFactIfWorthwhile({ recordId, displayName, speakerLabel, latestMsg, currentHistory }) {
    const clean = String(latestMsg || '').trim();
    if (clean.length < 12 && !/\d/.test(clean)) return;

    try {
        const latestRecord = await getChatRecord(recordId);
        const existingFacts = latestRecord.overall_info || "";

        const prompt = `
You are a strict memory archivist. Decide if the latest message contains any PERMANENT, WORTHWHILE FACT (background/story, requirements, budget, dates, location, preferences, role, key note).
Ignore casual chit-chat, greetings, or one-off light commands.

Session/Thread: ${displayName} (${recordId})
Speaker: ${speakerLabel}
Already Saved Facts (DO NOT DELETE OR REPEAT):
${existingFacts || "None yet."}

Latest Message: "${clean}"

Instructions:
- If NO new concrete fact worth remembering permanently, output ONLY: NONE
- If YES, output ONLY 1 to 2 ultra-short bullet points starting with "- ".
- NEVER repeat already saved facts.
`;

        const output = await generateDrakeText(prompt);
        if (!output || output.toUpperCase() === "NONE" || !output.includes("-")) return;

        const newBullets = output
            .split("\n")
            .map(l => l.trim())
            .filter(l => l.startsWith("- "));
        if (newBullets.length === 0) return;

        const updatedFacts = existingFacts
            ? `${existingFacts.trim()}\n${newBullets.join("\n")}`
            : newBullets.join("\n");

        await saveChatRecord(recordId, displayName || latestRecord.sender_name, currentHistory, updatedFacts);
    } catch (e) {
        console.error('⚠️ [FACT EXTRACTOR]:', e.message);
    }
}

// --- PRESENCE DETECTION & HARD AUTOMATION ---
function parsePresenceState(body = {}) {
    const explicit = String(body.presence || body.presence_state || '').trim().toUpperCase();
    if (explicit === 'PRESENT' || explicit === 'ABSENT') return explicit;

    const text = String(body.message || body.event || '').toUpperCase();
    if (/PRESENCE\s*=\s*ABSENT|->\s*ABSENT|\bABSENT\b/.test(text)) return 'ABSENT';
    if (/PRESENCE\s*=\s*PRESENT|->\s*PRESENT|\bPRESENT\b/.test(text)) return 'PRESENT';
    return null;
}

function isEspPresenceRequest(req, body = {}) {
    const source = String(body.source || req.headers['x-client-source'] || '').toLowerCase();
    const deviceId = String(body.device_id || body.session_id || '').toLowerCase();
    const hasPresenceState = Boolean(parsePresenceState(body));
    const isEspOrigin = source.includes('esp') || deviceId.startsWith('esp32') || deviceId.includes('room-hub');
    return Boolean(body.is_presence_event) || (isEspOrigin && hasPresenceState);
}

function applyOwnerPresenceRuleFromText(lowerMsg, personalMemory) {
    const cfg = { ...fallbackPresenceConfig, ...(personalMemory.presence_config || {}) };
    let changed = false;

    const wantsAutoOn =
        /\b(always|auto|automatically)\b.*\b(turn on|lights on|switch on)\b.*\b(present|there|enter|back|arrive|room)\b/.test(lowerMsg) ||
        /\bwhen i('m| am)? (there|present|back|in the room)\b.*\b(turn on|lights on)\b/.test(lowerMsg) ||
        /\benable presence lights?\b/.test(lowerMsg);

    const wantsAutoOff =
        /\b(don't|do not|dont|stop|disable)\b.*\b(auto|always)?\s*(turn on|lights on)\b.*\b(present|there|enter|back|room)\b/.test(lowerMsg) ||
        /\bdisable presence lights?\b/.test(lowerMsg);

    if (wantsAutoOn) {
        cfg.auto_on_present = true;
        changed = true;
    } else if (wantsAutoOff) {
        cfg.auto_on_present = false;
        changed = true;
    }

    const hexMatch = lowerMsg.match(/#([0-9a-f]{6})\b/i);
    if (hexMatch && (lowerMsg.includes('presence') || lowerMsg.includes('when i am there') || lowerMsg.includes('when i\'m there'))) {
        cfg.light_hex = `#${hexMatch[1].toUpperCase()}`;
        cfg.light_target = 'all';
        changed = true;
    }

    if (changed) {
        personalMemory.presence_config = cfg;
    }
    return { changed, config: cfg };
}

async function handleEspPresenceEvent(body = {}) {
    const presenceState = parsePresenceState(body) || 'UNKNOWN';
    const deviceId = String(body.device_id || body.session_id || 'esp32-hub').trim();
    const rawMsg = String(body.message || `Presence=${presenceState}`).trim();
    const skipAi = body.skip_ai === true || body.ai_reply === false;

    const personalMemory = await getPersonalMemory();
    const cfg = { ...fallbackPresenceConfig, ...(personalMemory.presence_config || {}) };
    cfg.last_state = presenceState;
    cfg.last_updated = new Date().toISOString();
    personalMemory.presence_config = cfg;
    await savePersonalMemory(personalMemory);

    let enforcedLightCmd = null;
    let mqttOk = false;

    if (presenceState === 'ABSENT') {
        // Hard requirement: ALWAYS turn all lights OFF via MQTT when ABSENT, regardless of AI
        enforcedLightCmd = { target: 'all', state: 'OFF' };
        mqttOk = executeLightCommand(enforcedLightCmd);
        console.log(`🛑 [PRESENCE ABSENT] Forced lights OFF via MQTT (ok=${mqttOk})`);
    } else if (presenceState === 'PRESENT') {
        if (cfg.auto_on_present) {
            enforcedLightCmd = {
                target: cfg.light_target || 'all',
                state: 'ON',
                hex: cfg.light_hex || null
            };
            if (cfg.preset_name && personalMemory.light_presets[cfg.preset_name]) {
                enforcedLightCmd = {
                    target: 'preset',
                    preset_name: cfg.preset_name,
                    preset_data: personalMemory.light_presets[cfg.preset_name]
                };
            }
            mqttOk = executeLightCommand(enforcedLightCmd);
            console.log(`💡 [PRESENCE PRESENT] Auto-ON enabled -> MQTT executed (ok=${mqttOk})`);
        } else {
            console.log(`👀 [PRESENCE PRESENT] Auto-ON disabled -> lights left untouched`);
        }
    }

    let reply = skipAi
        ? (presenceState === 'ABSENT' ? "Presence=ABSENT. Lights forced OFF." : "Presence=PRESENT logged.")
        : "";

    if (!skipAi) {
        try {
            const prompt = `
You are Drake, Himnish's room AI.
ESP32 (${deviceId}) reported presence: ${presenceState} (raw: "${rawMsg}").
Owner presence auto-on setting: ${cfg.auto_on_present ? "ENABLED" : "DISABLED"}.
MQTT light action taken: ${enforcedLightCmd ? JSON.stringify(enforcedLightCmd) : "NONE"}.
Reply in 1 short, natural sentence acknowledging the room state.
`;
            reply = (await generateDrakeText(prompt)) || (presenceState === 'ABSENT' ? "Lights off, Boss." : "Welcome back, Boss.");
        } catch (_) {
            reply = presenceState === 'ABSENT' ? "Lights off, Boss." : "Welcome back, Boss.";
        }
    }

    // Save ESP presence log separately from owner's manual chat thread
    const espRecord = await getChatRecord(`esp_presence:${deviceId}`);
    const nextHistory = espRecord.chat_history
        .concat([
            { role: 'user', sender: deviceId, source: 'esp32', content: rawMsg, timestamp: new Date().toISOString() },
            { role: 'assistant', sender: 'Drake', content: reply, light_cmd: enforcedLightCmd, timestamp: new Date().toISOString() }
        ])
        .slice(-10);
    await saveChatRecord(`esp_presence:${deviceId}`, `${deviceId} (Presence)`, nextHistory, espRecord.overall_info);

    return {
        ok: true,
        source: 'esp32',
        device_id: deviceId,
        presence: presenceState,
        auto_on_present: cfg.auto_on_present,
        enforced_light_cmd: enforcedLightCmd,
        mqtt_ok: mqttOk,
        mqtt_connected: mqttConnected,
        hub_telemetry: latestHubTelemetry,
        reply
    };
}

// --- SCHEDULER ENGINE ---
function normalizeRunAtIso(rawRunAt, delaySecondsFallback = null) {
    if (typeof delaySecondsFallback === 'number' && Number.isFinite(delaySecondsFallback) && delaySecondsFallback > 0) {
        return new Date(Date.now() + delaySecondsFallback * 1000).toISOString();
    }
    if (!rawRunAt || typeof rawRunAt !== 'string') return null;

    const trimmed = rawRunAt.trim();
    const hasTz = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(trimmed);
    const candidate = (!hasTz && /^\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}(:\d{2}(\.\d+)?)?$/.test(trimmed))
        ? `${trimmed.replace(' ', 'T')}+05:30`
        : trimmed;

    const ms = Date.parse(candidate);
    if (Number.isNaN(ms)) return null;
    return new Date(ms).toISOString();
}

function formatIstLabel(isoString) {
    const ms = Date.parse(isoString);
    if (Number.isNaN(ms)) return isoString;
    return new Date(ms).toLocaleString("en-IN", {
        timeZone: "Asia/Kolkata",
        day: "2-digit",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
        hour12: true
    }) + " IST";
}

async function createScheduleItem({ title, action_type, payload, run_at, recurrence, delay_seconds }) {
    const normalizedIso = normalizeRunAtIso(run_at, delay_seconds);
    if (!normalizedIso) return null;

    const safeType = action_type === 'note' ? 'note' : 'light';
    const safeRecurrence = recurrence === 'daily' ? 'daily' : 'once';

    try {
        const { data, error } = await supabase
            .from('drake_schedules')
            .insert({
                title: String(title || "Scheduled Task").trim(),
                action_type: safeType,
                payload: payload && typeof payload === 'object' ? payload : {},
                run_at: normalizedIso,
                recurrence: safeRecurrence,
                active: true
            })
            .select()
            .maybeSingle();

        if (error) {
            console.error('❌ [createScheduleItem]:', error.message);
            return null;
        }
        return data;
    } catch (e) {
        console.error('❌ [createScheduleItem exception]:', e.message);
        return null;
    }
}

async function getActiveSchedules() {
    try {
        const { data, error } = await supabase
            .from('drake_schedules')
            .select('*')
            .eq('active', true)
            .order('run_at', { ascending: true });
        if (error || !Array.isArray(data)) return [];
        return data.filter(row => row && row.id && !Number.isNaN(Date.parse(row.run_at)));
    } catch (e) {
        return [];
    }
}

async function cancelSchedules(keywordOrId) {
    try {
        if (!keywordOrId || String(keywordOrId).toLowerCase() === 'all') {
            const { error } = await supabase.from('drake_schedules').update({ active: false }).eq('active', true);
            return !error;
        }
        const activeList = await getActiveSchedules();
        const needle = String(keywordOrId).toLowerCase().trim();
        const matchingIds = activeList
            .filter(item => item && item.id && (
                String(item.id).toLowerCase() === needle ||
                String(item.title || '').toLowerCase().includes(needle)
            ))
            .map(item => item.id);

        if (matchingIds.length === 0) return true;
        const { error } = await supabase.from('drake_schedules').update({ active: false }).in('id', matchingIds);
        return !error;
    } catch (e) {
        console.error('❌ [cancelSchedules]:', e.message);
        return false;
    }
}

async function runDueScheduleItem(item) {
    if (item.action_type === 'light') {
        const ok = executeLightCommand(item.payload);
        if (!ok && !mqttConnected) {
            throw new Error("MQTT disconnected when executing light schedule");
        }
        return true;
    }

    const logRecord = await getChatRecord('scheduler_events');
    const nextHistory = logRecord.chat_history.concat({
        role: 'assistant',
        sender: 'Drake Scheduler',
        content: `[${formatIstLabel(new Date().toISOString())}] ${item.title || item.payload?.message || 'Scheduled task triggered'}`,
        timestamp: new Date().toISOString()
    }).slice(-10);
    await saveChatRecord('scheduler_events', 'Scheduler Log', nextHistory, logRecord.overall_info);
    return true;
}

let isSchedulerTickRunning = false;
const scheduleRetryCounts = new Map();

setInterval(async () => {
    if (isSchedulerTickRunning) return;
    isSchedulerTickRunning = true;

    try {
        const nowMs = Date.now();
        const nowIso = new Date(nowMs).toISOString();
        const { data: dueItems, error } = await supabase
            .from('drake_schedules')
            .select('*')
            .eq('active', true)
            .lte('run_at', nowIso)
            .order('run_at', { ascending: true });

        if (error || !Array.isArray(dueItems) || dueItems.length === 0) return;

        for (const item of dueItems) {
            if (!item || !item.id) continue;

            const scheduledMs = Date.parse(item.run_at);
            const isStaleOnce = item.recurrence !== 'daily' && !Number.isNaN(scheduledMs) && (nowMs - scheduledMs > 6 * 60 * 60 * 1000);

            if (isStaleOnce) {
                await supabase.from('drake_schedules').update({ active: false }).eq('id', item.id);
                scheduleRetryCounts.delete(item.id);
                continue;
            }

            try {
                console.log(`⏰ [EXECUTING SCHEDULE] "${item.title || item.id}"`);
                await runDueScheduleItem(item);
                scheduleRetryCounts.delete(item.id);

                if (item.recurrence === 'daily') {
                    let nextMs = (Number.isNaN(scheduledMs) ? nowMs : scheduledMs) + 86400000;
                    while (nextMs <= Date.now()) nextMs += 86400000;
                    await supabase.from('drake_schedules').update({ run_at: new Date(nextMs).toISOString() }).eq('id', item.id);
                } else {
                    await supabase.from('drake_schedules').update({ active: false }).eq('id', item.id);
                }
            } catch (itemErr) {
                const tries = (scheduleRetryCounts.get(item.id) || 0) + 1;
                scheduleRetryCounts.set(item.id, tries);
                console.error(`⚠️ [SCHEDULE ERR #${tries} on ${item.id}]:`, itemErr.message);

                if (tries >= 3) {
                    scheduleRetryCounts.delete(item.id);
                    if (item.recurrence === 'daily') {
                        let nextMs = (Number.isNaN(scheduledMs) ? nowMs : scheduledMs) + 86400000;
                        while (nextMs <= Date.now()) nextMs += 86400000;
                        await supabase.from('drake_schedules').update({ run_at: new Date(nextMs).toISOString() }).eq('id', item.id);
                    } else {
                        await supabase.from('drake_schedules').update({ active: false }).eq('id', item.id);
                    }
                }
            }
        }
    } catch (e) {
        console.error('⚠️ [SCHEDULER LOOP ERR]:', e.message);
    } finally {
        isSchedulerTickRunning = false;
    }
}, 10000);

// --- SHARED DRAKE BRAIN TURN (OWNER / WEB / NON-PRESENCE) ---
async function processDrakeTurn({ sessionId, senderName, mode = 'personal', message, lightCmd }) {
    const personalMemory = await getPersonalMemory();
    const businessMemory = await getBusinessMemory();

    if (lightCmd && typeof lightCmd === 'object') {
        if (lightCmd.target === 'preset' && lightCmd.preset_name) {
            const pKey = String(lightCmd.preset_name).toLowerCase().trim();
            lightCmd.preset_data = personalMemory.light_presets[pKey] || null;
        }
        executeLightCommand(lightCmd);
    }

    const safeSessionId = String(sessionId || 'web-console').trim();
    const safeSenderName = String(senderName || safeSessionId).trim();
    const record = await getChatRecord(safeSessionId);
    let history = record.chat_history;
    const overallInfo = record.overall_info;

    if (!message) {
        return {
            reply: "Light command sent.",
            light_cmd: lightCmd || null,
            presence_config: personalMemory.presence_config,
            mqtt_connected: mqttConnected,
            hub_telemetry: latestHubTelemetry
        };
    }

    const cleanMsg = String(message).trim();
    const lowerMsg = cleanMsg.toLowerCase();

    // Direct owner rule check for presence auto-on
    const presenceRuleUpdate = applyOwnerPresenceRuleFromText(lowerMsg, personalMemory);
    if (presenceRuleUpdate.changed) {
        await savePersonalMemory(personalMemory);
    }

    if (mode === 'business' && (lowerMsg.startsWith('!train ') || lowerMsg.startsWith('add rule:'))) {
        const ruleText = cleanMsg.replace(/^!train\s*/i, '').replace(/^add rule:\s*/i, '').trim();
        if (ruleText) {
            businessMemory.owner_instructions.push(ruleText);
            await saveBusinessMemory(businessMemory);
        }
    }

    const activeSchedules = await getActiveSchedules();
    const allChats = await getAllChats();
    const otherChatsDump = allChats
        .filter(r => String(r.phone_number) !== safeSessionId)
        .slice(0, 15)
        .map(r => {
            const msgs = (r.chat_history || []).slice(-6).map(m => `  ${m.sender || m.role}: ${m.content}`).join('\n');
            return `Thread: ${r.sender_name || r.phone_number} (${r.phone_number})\nFacts: ${r.overall_info || 'None'}\nRecent:\n${msgs}`;
        })
        .join('\n\n');

    const nowIso = new Date().toISOString();
    const nowIst = new Date().toLocaleString("en-IN", { timeZone: "Asia/Kolkata" });
    const recent10 = history.slice(-10).map(m => `${m.sender || m.role}: ${m.content}`).join('\n');

    const brainPrompt = `
You are Drake, Himnish's personal AI assistant, smart-room hub controller, and scheduler (no WhatsApp dependency).
Current UTC ISO Time: ${nowIso}
Current IST Time (Asia/Kolkata, UTC+05:30): ${nowIst}
Mode: ${mode === 'business' ? 'BUSINESS (BOMBEAT)' : 'PERSONAL'}
MQTT Status: ${mqttConnected ? 'CONNECTED' : 'DISCONNECTED'} | Hub Telemetry: ${latestHubTelemetry}
Presence Automation Config: ${JSON.stringify(personalMemory.presence_config || {})}
(Note: ESP32 ABSENT events ALWAYS force lights OFF via MQTT automatically. PRESENT auto-on is controlled by presence_config.auto_on_present.)

LIGHTS & PRESETS:
- "all": Master power ("ON" or "OFF", optional hex for CLK).
- "clk" (CLK-BLEDDM / side lights / RGB strip): Supports "ON", "OFF", and RGB hex "#RRGGBB".
- "gatt" (GATT--DEMO / neon light): Binary "ON" or "OFF" only (no colors).
- Saved Light Presets: ${JSON.stringify(personalMemory.light_presets || {})}

Core Memories: ${JSON.stringify(personalMemory.core_memories || [])}
Business Rules: ${JSON.stringify(businessMemory.owner_instructions || [])}
Active Schedules: ${JSON.stringify(activeSchedules)}
Permanent Facts on This Thread: ${overallInfo || "None yet."}

Other Stored Threads (use if asked about chats/history):
${otherChatsDump || "None"}

Recent Messages in This Thread:
${recent10 || "None"}

Incoming Message from ${safeSenderName} (${safeSessionId}): "${cleanMsg}"

Respond ONLY in valid raw JSON (no markdown fences):
{
  "reply": "Direct, sharp, natural response",
  "presence_auto_on": null OR true OR false,
  "presence_light_hex": null OR "#RRGGBB",
  "light_cmd": null OR {
    "target": "all" | "clk" | "gatt" | "preset",
    "state": "ON" | "OFF",
    "hex": "#RRGGBB or null",
    "preset_name": "preset name if target is preset, else null"
  },
  "save_preset": null OR {
    "name": "lowercase preset name",
    "clk_state": "ON" | "OFF",
    "clk_hex": "#RRGGBB or null",
    "gatt_state": "ON" | "OFF"
  },
  "save_memory": null OR "Fact string if asked to remember/save something",
  "schedule_action": null OR {
    "operation": "create" | "cancel" | "list",
    "cancel_keyword": "keyword or 'all' if cancel",
    "title": "Short schedule title",
    "action_type": "light" | "note",
    "run_at_iso": "Exact ISO-8601 UTC timestamp converted from IST (+05:30)",
    "delay_seconds": null OR number,
    "recurrence": "once" | "daily",
    "light_payload": null OR { "target": "all"|"clk"|"gatt"|"preset", "state": "ON"|"OFF", "hex": "#RRGGBB or null", "preset_name": "optional" },
    "note_payload": null OR { "message": "reminder or note text" }
  }
}
`;

    const raw = await generateDrakeText(brainPrompt);
    const parsed = parseJsonSafe(raw);
    let replyText = parsed ? (parsed.reply || "Done.") : (raw || "Done.");
    let appliedLightCmd = null;

    if (parsed) {
        let memoryDirty = false;

        if (typeof parsed.presence_auto_on === 'boolean') {
            personalMemory.presence_config = {
                ...fallbackPresenceConfig,
                ...(personalMemory.presence_config || {}),
                auto_on_present: parsed.presence_auto_on
            };
            memoryDirty = true;
        }
        if (parsed.presence_light_hex) {
            personalMemory.presence_config = {
                ...fallbackPresenceConfig,
                ...(personalMemory.presence_config || {}),
                light_hex: String(parsed.presence_light_hex).toUpperCase()
            };
            memoryDirty = true;
        }

        if (parsed.save_preset && parsed.save_preset.name) {
            const pName = String(parsed.save_preset.name).toLowerCase().trim();
            personalMemory.light_presets[pName] = {
                clk_state: parsed.save_preset.clk_state || "ON",
                clk_hex: parsed.save_preset.clk_hex || null,
                gatt_state: parsed.save_preset.gatt_state || "ON"
            };
            memoryDirty = true;
        }

        if (parsed.save_memory) {
            personalMemory.core_memories.push({
                memory: String(parsed.save_memory),
                timestamp: new Date().toISOString()
            });
            memoryDirty = true;
        }

        if (memoryDirty) {
            await savePersonalMemory(personalMemory);
        }

        if (parsed.light_cmd && typeof parsed.light_cmd === 'object') {
            appliedLightCmd = { ...parsed.light_cmd };
            if (appliedLightCmd.target === 'preset' && appliedLightCmd.preset_name) {
                const pKey = String(appliedLightCmd.preset_name).toLowerCase().trim();
                if (personalMemory.light_presets[pKey]) {
                    appliedLightCmd.preset_data = personalMemory.light_presets[pKey];
                }
            }
            const ok = executeLightCommand(appliedLightCmd);
            if (!ok) {
                replyText += "\n⚠️ (MQTT broker isn't connected right now.)";
            }
        }

        if (parsed.schedule_action && typeof parsed.schedule_action === 'object') {
            const sa = parsed.schedule_action;
            if (sa.operation === 'create') {
                const schedPayload = sa.action_type === 'light'
                    ? (sa.light_payload || {})
                    : (sa.note_payload || { message: sa.title || "Reminder" });
                if (sa.action_type === 'light' && schedPayload.target === 'preset' && schedPayload.preset_name) {
                    const pKey = String(schedPayload.preset_name).toLowerCase().trim();
                    schedPayload.preset_data = personalMemory.light_presets[pKey] || null;
                }
                const created = await createScheduleItem({
                    title: sa.title || "Scheduled Task",
                    action_type: sa.action_type || 'light',
                    payload: schedPayload,
                    run_at: sa.run_at_iso,
                    delay_seconds: sa.delay_seconds,
                    recurrence: sa.recurrence || 'once'
                });
                if (!created) {
                    replyText += "\n⚠️ Couldn't save that schedule—check the time and try again.";
                }
            } else if (sa.operation === 'cancel') {
                await cancelSchedules(sa.cancel_keyword || 'all');
            } else if (sa.operation === 'list') {
                const currentList = await getActiveSchedules();
                if (currentList.length === 0) {
                    replyText = "📅 No active schedules right now.";
                } else {
                    const lines = currentList.map((s, idx) =>
                        `${idx + 1}. ${s.title} (${s.recurrence || 'once'}) — ${formatIstLabel(s.run_at)}`
                    );
                    replyText = `📅 Active Schedules:\n${lines.join('\n')}`;
                }
            }
        }
    }

    history.push({ role: 'user', sender: safeSenderName, content: cleanMsg, timestamp: new Date().toISOString() });
    history.push({ role: 'assistant', sender: 'Drake', content: replyText, timestamp: new Date().toISOString() });
    history = history.slice(-10);

    await saveChatRecord(safeSessionId, safeSenderName, history, overallInfo);

    appendPermanentFactIfWorthwhile({
        recordId: safeSessionId,
        displayName: safeSenderName,
        speakerLabel: `${safeSenderName} (${safeSessionId})`,
        latestMsg: cleanMsg,
        currentHistory: history
    });

    return {
        reply: replyText,
        light_cmd: appliedLightCmd,
        presence_config: personalMemory.presence_config,
        mqtt_connected: mqttConnected,
        hub_telemetry: latestHubTelemetry
    };
}

function requireApiKey(req, res, next) {
    const token = req.headers['x-api-key'];
    if (!token || token !== API_KEY) {
        return res.status(401).json({ ok: false, error: "Unauthorized" });
    }
    next();
}

// --- ROUTES ---
app.get('/', (req, res) => {
    res.send(
        `<h2>🚀 Drake Core Server Online (No Baileys)</h2>` +
        `<p>MQTT (<code>${MQTT_URL}</code>): <b>${mqttConnected ? 'CONNECTED' : 'DISCONNECTED'}</b> | Presence Auto-ON: <b>${fallbackPresenceConfig.auto_on_present ? 'ON' : 'OFF'}</b> | Last State: <b>${fallbackPresenceConfig.last_state}</b></p>`
    );
});

app.get('/health', (req, res) => {
    res.json({
        ok: true,
        service: 'drake-core-no-baileys',
        mqtt_connected: mqttConnected,
        mqtt_url: MQTT_URL,
        hub_telemetry: latestHubTelemetry,
        presence_config: fallbackPresenceConfig,
        now_ist: formatIstLabel(new Date().toISOString()),
        now_iso: new Date().toISOString()
    });
});

app.get('/presence/config', requireApiKey, async (req, res) => {
    const mem = await getPersonalMemory();
    return res.json({ ok: true, presence_config: mem.presence_config });
});

app.post('/presence/config', requireApiKey, async (req, res) => {
    const mem = await getPersonalMemory();
    const { auto_on_present, light_target, light_hex, preset_name } = req.body || {};
    const nextCfg = {
        ...mem.presence_config,
        ...(typeof auto_on_present === 'boolean' ? { auto_on_present } : {}),
        ...(light_target ? { light_target: String(light_target) } : {}),
        ...(light_hex !== undefined ? { light_hex: light_hex ? String(light_hex).toUpperCase() : null } : {}),
        ...(preset_name !== undefined ? { preset_name: preset_name ? String(preset_name).toLowerCase().trim() : null } : {})
    };
    mem.presence_config = nextCfg;
    await savePersonalMemory(mem);
    return res.json({ ok: true, presence_config: nextCfg });
});

app.post('/drake/chat', requireApiKey, async (req, res) => {
    try {
        const body = req.body || {};
        if (isEspPresenceRequest(req, body)) {
            const presenceResult = await handleEspPresenceEvent(body);
            return res.json(presenceResult);
        }

        const { session_id, sender_name, mode, message, light_cmd } = body;
        if (!message && !light_cmd) {
            return res.status(400).json({ ok: false, error: "Missing 'message' or 'light_cmd'" });
        }
        const result = await processDrakeTurn({
            sessionId: session_id || 'web-console',
            senderName: sender_name || 'Himnish',
            mode: mode || 'personal',
            message,
            lightCmd: light_cmd
        });
        return res.json({ ok: true, ...result });
    } catch (err) {
        console.error('❌ [/drake/chat]:', err.message);
        return res.status(500).json({ ok: false, error: err.message });
    }
});

app.post('/esp32', requireApiKey, async (req, res) => {
    try {
        const body = req.body || {};
        if (isEspPresenceRequest(req, body)) {
            const presenceResult = await handleEspPresenceEvent(body);
            return res.json(presenceResult);
        }

        const { message, device_id, mode, light_cmd } = body;
        if (!message && !light_cmd) {
            return res.status(400).json({ ok: false, error: "Missing 'message' or 'light_cmd'" });
        }
        const result = await processDrakeTurn({
            sessionId: device_id || 'esp32-hub',
            senderName: device_id || 'esp32-hub',
            mode: mode || 'personal',
            message,
            lightCmd: light_cmd
        });
        return res.json({ ok: true, device_id: device_id || 'esp32-hub', ...result });
    } catch (err) {
        console.error('❌ [/esp32]:', err.message);
        return res.status(500).json({ ok: false, error: err.message });
    }
});

app.post('/lights/cmd', requireApiKey, async (req, res) => {
    try {
        const cmd = req.body || {};
        const personalMemory = await getPersonalMemory();
        if (cmd.target === 'preset' && cmd.preset_name) {
            const pKey = String(cmd.preset_name).toLowerCase().trim();
            cmd.preset_data = personalMemory.light_presets[pKey] || null;
        }
        const ok = executeLightCommand(cmd);
        return res.json({
            ok,
            mqtt_connected: mqttConnected,
            hub_telemetry: latestHubTelemetry
        });
    } catch (err) {
        console.error('❌ [/lights/cmd]:', err.message);
        return res.status(500).json({ ok: false, error: err.message });
    }
});

app.get('/lights/presets', requireApiKey, async (req, res) => {
    const mem = await getPersonalMemory();
    return res.json({ ok: true, presets: mem.light_presets || {} });
});

app.post('/lights/presets', requireApiKey, async (req, res) => {
    try {
        const { name, clk_state = 'ON', clk_hex = null, gatt_state = 'ON' } = req.body || {};
        if (!name) return res.status(400).json({ ok: false, error: "Missing preset 'name'" });

        const mem = await getPersonalMemory();
        const key = String(name).toLowerCase().trim();
        mem.light_presets[key] = { clk_state, clk_hex, gatt_state };
        await savePersonalMemory(mem);
        return res.json({ ok: true, presets: mem.light_presets });
    } catch (err) {
        return res.status(500).json({ ok: false, error: err.message });
    }
});

app.get('/chats', requireApiKey, async (req, res) => {
    try {
        const id = req.query.id ? String(req.query.id) : null;
        if (id) {
            const rec = await getChatRecord(id);
            return res.json({ ok: true, id, ...rec });
        }
        const list = await getAllChats();
        return res.json({ ok: true, chats: list });
    } catch (err) {
        return res.status(500).json({ ok: false, error: err.message });
    }
});

app.get('/schedules', requireApiKey, async (req, res) => {
    const schedules = await getActiveSchedules();
    return res.json({ ok: true, schedules });
});

app.post('/schedules', requireApiKey, async (req, res) => {
    const created = await createScheduleItem(req.body || {});
    if (!created) return res.status(400).json({ ok: false, error: "Invalid schedule payload" });
    return res.json({ ok: true, schedule: created });
});

app.delete('/schedules', requireApiKey, async (req, res) => {
    const keyword = req.query.keyword || req.body?.keyword || 'all';
    const ok = await cancelSchedules(keyword);
    return res.json({ ok });
});

app.listen(PORT, '0.0.0.0', () => {
    console.log(`🌐 Drake Core Server (No Baileys + Presence Rules) listening on port ${PORT}`);
});
