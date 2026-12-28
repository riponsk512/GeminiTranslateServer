// GeminiTranslateServer/index.js
// Reliable, auto-gain, non-repeating PCM streaming relay for Gemini Live Translate
require("dotenv").config();
const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");
const WebSocket = require("ws");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  maxHttpBufferSize: 1e7,
  pingInterval: 10000,
  pingTimeout: 25000,
  transports: ["websocket", "polling"],
});

const PORT = process.env.PORT || 10000;
const GEMINI_API_KEY = String(process.env.GEMINI_API_KEY || "").trim();
const PRIMARY_MODEL = String(
  process.env.GEMINI_LIVE_MODEL || "models/gemini-3.5-live-translate-preview"
).trim();

// 100ms pure digital zero-silence at 16kHz 16-bit mono (3200 zero bytes)
const SILENT_PCM_100MS_B64 = Buffer.alloc(3200).toString("base64");

// 24kHz 16-bit mono PCM adaptive output coalescing (48,000 bytes = 1 second)
const OUT_SAMPLE_RATE = 24000;
const OUT_FIRST_CHUNK_BYTES = 9600; // ~200ms fast first audio chunk
const OUT_STEADY_CHUNK_BYTES = 19200; // ~400ms smooth follow-up chunks
const OUT_IDLE_FLUSH_MS = 100;
const FADE_SAMPLES = 48; // 2ms anti-click taper

// Sensitive VAD + soft auto-gain for quiet Android/iOS call mics
const MIN_SPEECH_RMS = 0.0006;
const MAX_ADAPTIVE_THRESHOLD = 0.0035;
const HANGOVER_FRAMES = 10; // ~1.0s natural pause tolerance
const ECHO_TAIL_MS = 240;

const getGeminiWsUrl = (apiVersion = "v1beta") =>
  `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.${apiVersion}.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(
    GEMINI_API_KEY
  )}`;

const buildTranslateSetup = (model, targetLang) => ({
  setup: {
    model,
    inputAudioTranscription: {},
    outputAudioTranscription: {},
    generationConfig: {
      responseModalities: ["AUDIO"],
      translationConfig: {
        targetLanguageCode: targetLang,
        // Keep true because client mutes original WebRTC remote voice while Voice ON is active
        echoTargetLanguage: true,
      },
    },
  },
});

const SETUP_PROFILES = [
  {
    name: "primary_v1beta",
    apiVersion: "v1beta",
    model: PRIMARY_MODEL,
    build: (targetLang) => buildTranslateSetup(PRIMARY_MODEL, targetLang),
  },
  {
    name: "gemini4_v1beta",
    apiVersion: "v1beta",
    model: "models/gemini-4-live-translate",
    build: (targetLang) =>
      buildTranslateSetup("models/gemini-4-live-translate", targetLang),
  },
  {
    name: "primary_v1alpha",
    apiVersion: "v1alpha",
    model: PRIMARY_MODEL,
    build: (targetLang) => buildTranslateSetup(PRIMARY_MODEL, targetLang),
  },
];

process.on("uncaughtException", (err) => {
  console.error("⚠️ [UNCAUGHT_EXCEPTION]", err?.message || err);
});
process.on("unhandledRejection", (reason) => {
  console.error("⚠️ [UNHANDLED_REJECTION]", reason?.message || reason);
});

function logTranslate(tag, msg, meta = null) {
  const ts = new Date().toISOString();
  if (meta) {
    console.log(`[${ts}] [GEMINI:${tag}] ${msg}`, JSON.stringify(meta));
  } else {
    console.log(`[${ts}] [GEMINI:${tag}] ${msg}`);
  }
}

function calculatePcmBufferRms(pcmBuf) {
  if (!pcmBuf || pcmBuf.length < 4) return 0;
  const samples = Math.floor(pcmBuf.length / 2);
  const step = Math.max(1, Math.floor(samples / 100));
  let sumSq = 0;
  let count = 0;
  for (let i = 0; i < samples; i += step) {
    const val = pcmBuf.readInt16LE(i * 2) / 32768.0;
    sumSq += val * val;
    count++;
  }
  return count > 0 ? Math.sqrt(sumSq / count) : 0;
}

// Gentle AGC boost so quiet mobile microphones are always clearly heard by Gemini
function normalizeQuietPcmBuffer(pcmBuf, rms) {
  if (!pcmBuf || rms <= 0.0002 || rms >= 0.045) return pcmBuf;
  const gain = Math.min(4.0, 0.06 / rms);
  if (gain <= 1.15) return pcmBuf;

  const out = Buffer.allocUnsafe(pcmBuf.length);
  const samples = Math.floor(pcmBuf.length / 2);
  for (let i = 0; i < samples; i++) {
    const scaled = Math.round(pcmBuf.readInt16LE(i * 2) * gain);
    const clamped = scaled > 32767 ? 32767 : scaled < -32768 ? -32768 : scaled;
    out.writeInt16LE(clamped, i * 2);
  }
  return out;
}

function applyMicroFade(pcmBuf) {
  const totalSamples = Math.floor(pcmBuf.length / 2);
  if (totalSamples < FADE_SAMPLES * 2) return pcmBuf;

  const out = Buffer.from(pcmBuf);
  for (let i = 0; i < FADE_SAMPLES; i++) {
    const gain = i / FADE_SAMPLES;

    const startOff = i * 2;
    out.writeInt16LE(Math.round(out.readInt16LE(startOff) * gain), startOff);

    const endOff = (totalSamples - 1 - i) * 2;
    out.writeInt16LE(Math.round(out.readInt16LE(endOff) * gain), endOff);
  }
  return out;
}

function cleanCaption(text, maxChars = 220) {
  let clean = String(text || "").replace(/\s+/g, " ").trim();
  if (!clean) return "";
  if (clean.length <= maxChars) return clean;
  const sliced = clean.slice(-maxChars);
  const firstSpace = sliced.indexOf(" ");
  return firstSpace > 0 ? sliced.slice(firstSpace + 1).trim() : sliced;
}

function normalizeForDedup(text) {
  return String(text || "")
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ")
    .trim();
}

// ============================================================================
// 🗂️ IN-MEMORY ROOMS & PERSISTENT GEMINI LIVE SESSIONS
// ============================================================================
const rooms = new Map();
const socketToMeta = new Map();

function clearSessionOutBuffer(sess) {
  if (!sess) return;
  if (sess.outFlushTimer) {
    clearTimeout(sess.outFlushTimer);
    sess.outFlushTimer = null;
  }
  sess.outPcmBuffers = [];
  sess.outPcmBytes = 0;
}

function interruptListenerPlayback(roomId, listener, sess, reason = "new_turn") {
  if (!listener || !sess) return;
  clearSessionOutBuffer(sess);

  sess.turnId += 1;
  sess.turnChunksSent = 0;
  sess.inputText = "";
  sess.outputText = "";
  sess.turnCompleteEmitted = false;

  const now = Date.now();
  listener.playbackEndEstimateMs = now;
  listener.ignoreMicUntil = Math.min(listener.ignoreMicUntil || now, now + 120);

  io.to(listener.socketId).emit("translated_audio_interrupt", {
    roomId,
    sessionId: listener.roomSessionId,
    turnId: sess.turnId,
    reason,
    timestamp: now,
  });
}

function flushSessionAudioToClient(roomId, listener, sess, isFinal = false) {
  if (!sess || sess.closed || !listener || !listener.translatorEnabled) {
    clearSessionOutBuffer(sess);
    return;
  }

  if (sess.outFlushTimer) {
    clearTimeout(sess.outFlushTimer);
    sess.outFlushTimer = null;
  }

  if (sess.outPcmBytes <= 0) return;

  const mergedRaw = Buffer.concat(sess.outPcmBuffers, sess.outPcmBytes);
  sess.outPcmBuffers = [];
  sess.outPcmBytes = 0;

  const alignedLen = mergedRaw.length - (mergedRaw.length % 2);
  if (alignedLen < 64) return;

  const smoothPcm = applyMicroFade(mergedRaw.subarray(0, alignedLen));
  const b64 = smoothPcm.toString("base64");
  const now = Date.now();
  const durationMs = Math.round(
    (smoothPcm.length / (OUT_SAMPLE_RATE * 2)) * 1000
  );
  const seq = ++listener.audioSeq;
  sess.turnChunksSent += 1;

  const mode = listener.translateMode || "both";
  const sendSubtitles = mode !== "voice_only";

  listener.playbackEndEstimateMs =
    Math.max(now, listener.playbackEndEstimateMs || 0) + durationMs;
  listener.ignoreMicUntil = listener.playbackEndEstimateMs + ECHO_TAIL_MS;
  sess.lastAudioOutAt = now;

  if (sess.turnChunksSent === 1) {
    logTranslate(
      "AUDIO_OUT",
      `🔊 Sending audio turn=${sess.turnId} -> ${listener.email} (${sess.targetLang}, ${durationMs}ms)`
    );
  }

  io.to(listener.socketId).emit("translated_audio_chunk", {
    roomId,
    sessionId: listener.roomSessionId,
    turnId: sess.turnId,
    seq,
    pcm24kBase64: b64,
    sampleRate: OUT_SAMPLE_RATE,
    durationMs,
    originalText: sendSubtitles && sess.inputText ? sess.inputText : null,
    translatedText: sendSubtitles && sess.outputText ? sess.outputText : null,
    targetLang: sess.targetLang,
    isFinal: Boolean(isFinal),
    timestamp: now,
  });
}

function closeListenerSession(participant) {
  if (!participant) return;
  if (participant.reconnectTimer) {
    clearTimeout(participant.reconnectTimer);
    participant.reconnectTimer = null;
  }
  const sess = participant.liveSession;
  participant.liveSession = null;
  if (!sess) return;

  sess.closed = true;
  if (sess.keepAliveTimer) {
    clearInterval(sess.keepAliveTimer);
    sess.keepAliveTimer = null;
  }
  clearSessionOutBuffer(sess);
  sess.pendingInputQueue = [];
  if (sess.ws) {
    try {
      sess.ws.removeAllListeners();
      sess.ws.close();
    } catch (e) {}
    sess.ws = null;
  }
}

function openPersistentGeminiSession(roomId, listenerKey, profileIdxOverride = null) {
  const room = rooms.get(roomId);
  if (!room) return null;
  const listener = room.participants.get(listenerKey);
  if (!listener) return null;

  const targetLang = String(listener.listenLang || "")
    .trim()
    .split("-")[0]
    .toLowerCase();

  if (!listener.translatorEnabled || !listener.hasMinutes || !targetLang) {
    closeListenerSession(listener);
    return null;
  }

  if (!GEMINI_API_KEY) {
    io.to(listener.socketId).emit("gemini_session_status", {
      connected: false,
      sessionId: listener.roomSessionId,
      error: "GEMINI_API_KEY missing on Render server",
    });
    return null;
  }

  if (
    listener.liveSession &&
    !listener.liveSession.closed &&
    listener.liveSession.targetLang === targetLang
  ) {
    return listener.liveSession;
  }

  closeListenerSession(listener);

  const profileIdx =
    profileIdxOverride !== null
      ? profileIdxOverride
      : Number(listener.preferredProfileIdx || 0);
  const profile = SETUP_PROFILES[profileIdx] || SETUP_PROFILES[0];

  const sess = {
    ws: null,
    profileIdx,
    profileName: profile.name,
    modelName: profile.model,
    targetLang,
    isSetupComplete: false,
    closed: false,
    turnId: 1,
    turnChunksSent: 0,
    turnCompleteEmitted: false,
    lastSpeechReceivedAt: 0,
    lastWsSendAt: Date.now(),
    lastAudioOutAt: 0,
    lastCompletedOutputNorm: "",
    lastCompletedAt: 0,
    pendingInputQueue: [],
    outPcmBuffers: [],
    outPcmBytes: 0,
    outFlushTimer: null,
    keepAliveTimer: null,
    inputText: "",
    outputText: "",
  };

  listener.liveSession = sess;
  const ws = new WebSocket(getGeminiWsUrl(profile.apiVersion));
  sess.ws = ws;

  ws.on("open", () => {
    if (sess.closed) return;
    try {
      ws.send(JSON.stringify(profile.build(targetLang)));
    } catch (e) {}
  });

  ws.on("message", (rawData) => {
    if (sess.closed || !listener.translatorEnabled) return;
    try {
      const jsonStr = Buffer.isBuffer(rawData)
        ? rawData.toString("utf8")
        : String(rawData);
      const response = JSON.parse(jsonStr);

      if (response.setupComplete !== undefined) {
        sess.isSetupComplete = true;
        listener.preferredProfileIdx = profileIdx;
        logTranslate(
          "LIVE_READY",
          `✅ Gemini Live ready (${profile.model} / ${profile.apiVersion} -> ${targetLang}) for ${listener.email}`
        );
        io.to(listener.socketId).emit("gemini_session_status", {
          connected: true,
          sessionId: listener.roomSessionId,
          mode: profile.name,
          model: profile.model,
          targetLanguageCode: targetLang,
        });

        // Prevent Google's 120s inactivity timeout with a single 100ms digital-zero pulse every 85s
        if (sess.keepAliveTimer) clearInterval(sess.keepAliveTimer);
        sess.keepAliveTimer = setInterval(() => {
          if (
            !sess.closed &&
            sess.isSetupComplete &&
            Date.now() - sess.lastWsSendAt > 80000
          ) {
            sendPcmToGemini(sess, SILENT_PCM_100MS_B64);
          }
        }, 30000);

        if (sess.pendingInputQueue.length > 0) {
          const queued = sess.pendingInputQueue.splice(
            0,
            sess.pendingInputQueue.length
          );
          for (const b64 of queued) {
            sendPcmToGemini(sess, b64);
          }
        }
        return;
      }

      const sc = response.serverContent;
      if (!sc) return;

      if (sc.interrupted) {
        interruptListenerPlayback(roomId, listener, sess, "gemini_interrupted");
        return;
      }

      const now = Date.now();
      const mode = listener.translateMode || "both";
      const sendSubtitles = mode !== "voice_only";
      const sendAudio = mode !== "text_only";

      if (sess.turnCompleteEmitted) {
        sess.turnCompleteEmitted = false;
      }

      let hasNewText = false;

      if (sc.inputTranscription?.text) {
        const piece = String(sc.inputTranscription.text);
        if (piece.trim()) {
          hasNewText = true;
          sess.inputText = cleanCaption(`${sess.inputText} ${piece}`, 220);
        }
      }

      if (sc.outputTranscription?.text) {
        const piece = String(sc.outputTranscription.text);
        if (piece.trim()) {
          hasNewText = true;
          sess.outputText = cleanCaption(`${sess.outputText} ${piece}`, 220);
        }
      }

      const parts = sc.modelTurn?.parts || [];
      for (const part of parts) {
        if (part?.text && part.text.trim()) {
          hasNewText = true;
          sess.outputText = cleanCaption(
            `${sess.outputText} ${part.text.trim()}`,
            220
          );
        }

        if (sendAudio && part?.inlineData?.data) {
          const rawBuf = Buffer.from(part.inlineData.data, "base64");
          const alignedLen = rawBuf.length - (rawBuf.length % 2);
          if (alignedLen > 0) {
            sess.outPcmBuffers.push(rawBuf.subarray(0, alignedLen));
            sess.outPcmBytes += alignedLen;

            if (sess.outFlushTimer) {
              clearTimeout(sess.outFlushTimer);
              sess.outFlushTimer = null;
            }

            const targetBytes =
              sess.turnChunksSent === 0
                ? OUT_FIRST_CHUNK_BYTES
                : OUT_STEADY_CHUNK_BYTES;

            if (sess.outPcmBytes >= targetBytes) {
              flushSessionAudioToClient(roomId, listener, sess, false);
            } else {
              sess.outFlushTimer = setTimeout(() => {
                flushSessionAudioToClient(roomId, listener, sess, false);
              }, OUT_IDLE_FLUSH_MS);
            }
          }
        }
      }

      const curOutNorm = normalizeForDedup(sess.outputText);
      const isSilentPhantomRepeat =
        Boolean(curOutNorm) &&
        curOutNorm === sess.lastCompletedOutputNorm &&
        now - (sess.lastCompletedAt || 0) < 3500 &&
        now - (sess.lastSpeechReceivedAt || 0) > 2500;

      if (
        hasNewText &&
        sendSubtitles &&
        !isSilentPhantomRepeat &&
        (sess.outputText || sess.inputText)
      ) {
        sess.lastAudioOutAt = now;
        io.to(listener.socketId).emit("translated_subtitle", {
          roomId,
          sessionId: listener.roomSessionId,
          turnId: sess.turnId,
          originalText: sess.inputText || null,
          translatedText: sess.outputText || null,
          targetLang,
          isFinal: Boolean(sc.turnComplete),
          timestamp: now,
        });
      }

      if (sc.turnComplete && !sess.turnCompleteEmitted) {
        sess.turnCompleteEmitted = true;
        if (sendAudio && sess.outPcmBytes > 0) {
          flushSessionAudioToClient(roomId, listener, sess, true);
        }

        if (!isSilentPhantomRepeat) {
          io.to(listener.socketId).emit("translated_turn_complete", {
            roomId,
            sessionId: listener.roomSessionId,
            turnId: sess.turnId,
            originalText:
              sendSubtitles && sess.inputText ? sess.inputText : null,
            translatedText:
              sendSubtitles && sess.outputText ? sess.outputText : null,
            targetLang,
            timestamp: now,
          });
          if (curOutNorm) {
            sess.lastCompletedOutputNorm = curOutNorm;
            sess.lastCompletedAt = now;
          }
        }

        sess.inputText = "";
        sess.outputText = "";
        sess.turnChunksSent = 0;
        sess.turnId += 1;
        sess.turnCompleteEmitted = false;
      }
    } catch (e) {}
  });

  ws.on("error", (err) => {
    if (sess.closed) return;
    logTranslate(
      "WS_ERROR",
      `Error (${profile.name}) for ${listener.email}: ${err?.message || "error"}`
    );
  });

  ws.on("close", (code, reasonBuf) => {
    if (sess.closed) return;
    const reasonStr = Buffer.isBuffer(reasonBuf)
      ? reasonBuf.toString("utf8")
      : String(reasonBuf || "");
    const failedBeforeSetup = !sess.isSetupComplete;
    sess.closed = true;
    if (sess.keepAliveTimer) {
      clearInterval(sess.keepAliveTimer);
      sess.keepAliveTimer = null;
    }
    clearSessionOutBuffer(sess);

    if (listener.liveSession === sess) {
      listener.liveSession = null;
    }

    if (failedBeforeSetup) {
      logTranslate(
        "SETUP_REJECTED",
        `Gemini closed (${profile.name}, ${profile.model}) before setupComplete for ${listener.email}`,
        { code, reason: reasonStr }
      );
      if (profileIdx + 1 < SETUP_PROFILES.length) {
        listener.preferredProfileIdx = profileIdx + 1;
        openPersistentGeminiSession(roomId, listenerKey, profileIdx + 1);
        return;
      }
      io.to(listener.socketId).emit("gemini_session_status", {
        connected: false,
        sessionId: listener.roomSessionId,
        mode: profile.name,
        error: reasonStr || `Gemini closed (code ${code})`,
      });
      return;
    }

    if (
      listener.translatorEnabled &&
      listener.hasMinutes &&
      listener.listenLang
    ) {
      listener.reconnectTimer = setTimeout(() => {
        openPersistentGeminiSession(roomId, listenerKey);
      }, 450);
    }
  });

  return sess;
}

function sendPcmToGemini(sess, pcmBase64) {
  if (!sess || sess.closed || !pcmBase64) return;
  if (sess.ws && sess.ws.readyState === WebSocket.OPEN && sess.isSetupComplete) {
    try {
      sess.lastWsSendAt = Date.now();
      sess.ws.send(
        JSON.stringify({
          realtimeInput: {
            audio: {
              data: pcmBase64,
              mimeType: "audio/pcm;rate=16000",
            },
          },
        })
      );
    } catch (e) {}
  } else if (sess.pendingInputQueue.length < 15) {
    sess.pendingInputQueue.push(pcmBase64);
  }
}

function sendTrailingSilencePad(sess) {
  if (!sess || sess.closed || !sess.isSetupComplete) return;
  if (sess.ws && sess.ws.readyState === WebSocket.OPEN) {
    for (let i = 0; i < 3; i++) {
      sendPcmToGemini(sess, SILENT_PCM_100MS_B64);
    }
  }
}

function broadcastRoomTranslateState(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  const list = [];
  for (const [, p] of room.participants.entries()) {
    list.push({
      email: p.email,
      speakLang: p.speakLang || "auto",
      listenLang: p.listenLang || "",
      translateMode: p.translateMode || "both",
      translatorEnabled: Boolean(
        p.translatorEnabled && p.hasMinutes && p.listenLang
      ),
    });
  }
  io.to(roomId).emit("room_translate_state", {
    roomId,
    participants: list,
    timestamp: Date.now(),
  });
}

// ============================================================================
// ⚡ SOCKET.IO CONNECTION HANDLER
// ============================================================================
io.on("connection", (socket) => {
  logTranslate("SOCKET_CONNECT", `Client connected: ${socket.id}`);

  socket.on("join_translate_room", (payload) => {
    const rawRoomId = payload?.roomId;
    const rawEmail = payload?.email;
    if (!rawRoomId || !rawEmail) return;

    const roomId = String(rawRoomId).trim().toLowerCase();
    const emailKey = String(rawEmail).trim().toLowerCase();
    const {
      speakLang = "auto",
      listenLang = "",
      translateMode = "both",
      translatorEnabled = false,
      hasMinutes = false,
    } = payload || {};

    socket.join(roomId);
    socketToMeta.set(socket.id, { roomId, emailKey });

    if (!rooms.has(roomId)) {
      rooms.set(roomId, { participants: new Map() });
    }
    const room = rooms.get(roomId);

    const existing = room.participants.get(emailKey);
    const participant = existing || {
      email: String(rawEmail).trim(),
      emailKey,
      socketId: socket.id,
      roomSessionId: `rs_${Date.now()}_${Math.random()
        .toString(36)
        .substring(2, 5)}`,
      speakLang: String(speakLang || "auto"),
      listenLang: String(listenLang || ""),
      translateMode: String(translateMode || "both"),
      translatorEnabled: Boolean(translatorEnabled),
      hasMinutes: Boolean(hasMinutes),
      preferredProfileIdx: 0,
      liveSession: null,
      reconnectTimer: null,
      isClientPlayingAudio: false,
      playbackEndEstimateMs: 0,
      ignoreMicUntil: 0,
      lastInSeqReceived: 0,
      audioSeq: 0,
      noiseFloor: 0.0005,
      preRollChunks: [],
      hangoverLeft: 0,
      isSpeaking: false,
      inFrameCount: 0,
    };

    participant.socketId = socket.id;
    participant.lastInSeqReceived = 0;
    participant.isClientPlayingAudio = false;
    participant.playbackEndEstimateMs = 0;
    participant.ignoreMicUntil = 0;
    participant.noiseFloor = 0.0005;
    participant.isSpeaking = false;
    participant.preRollChunks = [];
    participant.inFrameCount = 0;
    participant.speakLang = String(speakLang || participant.speakLang || "auto");
    participant.listenLang =
      listenLang !== undefined
        ? String(listenLang || "")
        : participant.listenLang;
    participant.translateMode = String(
      translateMode || participant.translateMode || "both"
    );
    participant.translatorEnabled = Boolean(translatorEnabled);
    participant.hasMinutes = Boolean(hasMinutes);

    room.participants.set(emailKey, participant);
    logTranslate("ROOM_JOIN", `${participant.email} joined room ${roomId}`, {
      participants: room.participants.size,
      translatorEnabled: participant.translatorEnabled,
      listenLang: participant.listenLang,
      hasMinutes: participant.hasMinutes,
    });

    broadcastRoomTranslateState(roomId);

    if (
      participant.translatorEnabled &&
      participant.hasMinutes &&
      participant.listenLang
    ) {
      openPersistentGeminiSession(roomId, emailKey);
    } else {
      closeListenerSession(participant);
    }
  });

  socket.on("client_mic_status", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const emailKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    logTranslate(
      "CLIENT_MIC_STATUS",
      `Mic status from ${emailKey || socket.id}`,
      payload
    );

    if (payload?.ok === false && roomId && rooms.has(roomId)) {
      const room = rooms.get(roomId);
      for (const [k, p] of room.participants.entries()) {
        if (k !== emailKey && p.translatorEnabled) {
          io.to(p.socketId).emit("gemini_session_status", {
            connected: false,
            error: payload.reason || "Partner mic capture unavailable",
          });
        }
      }
    }
  });

  socket.on("listener_playback_state", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const emailKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    if (!roomId || !emailKey || !rooms.has(roomId)) return;

    const participant = rooms.get(roomId).participants.get(emailKey);
    if (!participant) return;

    const playing = Boolean(payload?.isPlaying);
    participant.isClientPlayingAudio = playing;
    const now = Date.now();
    if (!playing) {
      participant.playbackEndEstimateMs = now;
      participant.ignoreMicUntil = now + ECHO_TAIL_MS;
    }
  });

  socket.on("update_translate_config", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const emailKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;

    if (!roomId || !emailKey || !rooms.has(roomId)) return;
    const room = rooms.get(roomId);
    const participant = room.participants.get(emailKey);
    if (!participant) return;

    const nextSpeak =
      payload.speakLang !== undefined
        ? String(payload.speakLang || "auto")
        : participant.speakLang;
    const nextListen =
      payload.listenLang !== undefined
        ? String(payload.listenLang || "")
        : participant.listenLang;
    const nextMode =
      payload.translateMode !== undefined
        ? String(payload.translateMode)
        : participant.translateMode || "both";
    const nextEnabled =
      payload.translatorEnabled !== undefined
        ? Boolean(payload.translatorEnabled)
        : participant.translatorEnabled;
    const nextMins =
      payload.hasMinutes !== undefined
        ? Boolean(payload.hasMinutes)
        : participant.hasMinutes;

    const listenChanged = participant.listenLang !== nextListen;
    const switchedToTextOnly =
      participant.translateMode !== "text_only" && nextMode === "text_only";

    participant.speakLang = nextSpeak;
    participant.listenLang = nextListen;
    participant.translateMode = nextMode;
    participant.translatorEnabled = nextEnabled;
    participant.hasMinutes = nextMins;

    logTranslate("CONFIG_UPDATE", `${participant.email} updated config`, {
      roomId,
      translatorEnabled: nextEnabled,
      listenLang: nextListen,
      translateMode: nextMode,
      hasMinutes: nextMins,
    });

    if (switchedToTextOnly && participant.liveSession) {
      interruptListenerPlayback(
        roomId,
        participant,
        participant.liveSession,
        "voice_muted_by_user"
      );
    }

    broadcastRoomTranslateState(roomId);

    if (
      participant.translatorEnabled &&
      participant.hasMinutes &&
      participant.listenLang
    ) {
      if (listenChanged) {
        closeListenerSession(participant);
      }
      openPersistentGeminiSession(roomId, emailKey);
    } else {
      closeListenerSession(participant);
    }
  });

  socket.on("flush_muted_mic", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const speakerKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    if (!roomId || !speakerKey || !rooms.has(roomId)) return;

    const room = rooms.get(roomId);
    const speaker = room.participants.get(speakerKey);
    if (speaker) {
      speaker.preRollChunks = [];
      if (speaker.isSpeaking) {
        speaker.isSpeaking = false;
        speaker.hangoverLeft = 0;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) sendTrailingSilencePad(listener.liveSession);
        }
      }
    }
  });

  // FAST AUTO-GAIN 16kHz PCM STREAMING
  socket.on("stream_mic_pcm_16k", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const speakerKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    const pcmBase64 = payload?.pcmBase64;
    const inSeq = Number(payload?.inSeq) || 0;

    if (!roomId || !speakerKey || !pcmBase64 || !rooms.has(roomId)) return;
    const room = rooms.get(roomId);
    const speaker = room.participants.get(speakerKey);
    if (!speaker) return;

    if (inSeq > 0 && inSeq <= (speaker.lastInSeqReceived || 0)) return;
    if (inSeq > 0) speaker.lastInSeqReceived = inSeq;

    const now = Date.now();

    if (
      pcmBase64 === "SILENCE" ||
      speaker.isClientPlayingAudio ||
      now < (speaker.ignoreMicUntil || 0)
    ) {
      speaker.preRollChunks = [];
      if (speaker.isSpeaking) {
        speaker.isSpeaking = false;
        speaker.hangoverLeft = 0;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) sendTrailingSilencePad(listener.liveSession);
        }
      }
      return;
    }

    let cleanBuf;
    let rms = 0;
    try {
      const rawBuf = Buffer.from(pcmBase64, "base64");
      const evenLen = rawBuf.length - (rawBuf.length % 2);
      if (evenLen < 4) return;
      cleanBuf =
        evenLen === rawBuf.length ? rawBuf : rawBuf.subarray(0, evenLen);
      rms = calculatePcmBufferRms(cleanBuf);
    } catch (e) {
      return;
    }

    speaker.inFrameCount = (speaker.inFrameCount || 0) + 1;
    if (speaker.inFrameCount === 1 || speaker.inFrameCount % 50 === 0) {
      logTranslate(
        "MIC_RX",
        `Rx PCM #${speaker.inFrameCount} from ${speaker.email} (rms=${rms.toFixed(5)}, bytes=${cleanBuf.length})`
      );
    }

    const boostedBuf = normalizeQuietPcmBuffer(cleanBuf, rms);
    const outB64 = boostedBuf.toString("base64");

    const forwardChunkToListeners = (b64) => {
      for (const [listenerKey, listener] of room.participants.entries()) {
        if (listenerKey === speakerKey) continue;
        if (
          !listener.translatorEnabled ||
          !listener.hasMinutes ||
          !listener.listenLang
        ) {
          continue;
        }
        const sess = openPersistentGeminiSession(roomId, listenerKey);
        if (sess) {
          sess.lastSpeechReceivedAt = now;
          sendPcmToGemini(sess, b64);
        }
      }
    };

    const triggerThreshold = Math.min(
      MAX_ADAPTIVE_THRESHOLD,
      Math.max(MIN_SPEECH_RMS, (speaker.noiseFloor || 0.0005) * 1.7)
    );

    if (rms >= triggerThreshold) {
      if (!speaker.isSpeaking) {
        speaker.isSpeaking = true;
        logTranslate(
          "SPEECH_START",
          `🎙️ Speech from ${speaker.email} (rms=${rms.toFixed(5)}, thr=${triggerThreshold.toFixed(5)})`
        );

        if (
          Array.isArray(speaker.preRollChunks) &&
          speaker.preRollChunks.length > 0
        ) {
          for (const pre of speaker.preRollChunks) {
            forwardChunkToListeners(pre);
          }
          speaker.preRollChunks = [];
        }
      }
      speaker.hangoverLeft = HANGOVER_FRAMES;
      forwardChunkToListeners(outB64);
    } else if (speaker.isSpeaking) {
      if (speaker.hangoverLeft > 0) {
        speaker.hangoverLeft -= 1;
        forwardChunkToListeners(outB64);
      } else {
        speaker.isSpeaking = false;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) sendTrailingSilencePad(listener.liveSession);
        }
      }
    } else {
      speaker.noiseFloor = Math.min(
        0.0022,
        Math.max(0.0003, (speaker.noiseFloor || 0.0005) * 0.94 + rms * 0.06)
      );
      if (!Array.isArray(speaker.preRollChunks)) speaker.preRollChunks = [];
      speaker.preRollChunks.push(outB64);
      if (speaker.preRollChunks.length > 2) speaker.preRollChunks.shift();
    }
  });

  socket.on("translate_partner_pcm_16k", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const listenerKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    const pcmBase64 = payload?.pcmBase64;

    if (!roomId || !listenerKey || !pcmBase64 || !rooms.has(roomId)) return;
    const sess = openPersistentGeminiSession(roomId, listenerKey);
    if (sess) {
      sess.lastSpeechReceivedAt = Date.now();
      sendPcmToGemini(sess, pcmBase64);
    }
  });

  const cleanupSocketParticipant = () => {
    const meta = socketToMeta.get(socket.id);
    socketToMeta.delete(socket.id);
    if (!meta) return;

    const { roomId, emailKey } = meta;
    const room = rooms.get(roomId);
    if (!room) return;

    const participant = room.participants.get(emailKey);
    if (participant && participant.socketId === socket.id) {
      closeListenerSession(participant);
      room.participants.delete(emailKey);
    }

    if (room.participants.size === 0) {
      rooms.delete(roomId);
    } else {
      broadcastRoomTranslateState(roomId);
    }
  };

  socket.on("leave_translate_room", cleanupSocketParticipant);
  socket.on("disconnect", cleanupSocketParticipant);
});

app.get("/", (req, res) => {
  res.status(200).json({
    server: "GeminiTranslateServer",
    model: PRIMARY_MODEL,
    mode: "auto_gain_echo_safe_pcm24k_stream",
    status: "online",
    apiKeyConfigured: Boolean(GEMINI_API_KEY),
    activeTranslateRooms: rooms.size,
    uptimeSeconds: Math.floor(process.uptime()),
  });
});

app.get("/health", (req, res) => {
  res.status(200).send("OK");
});

server.listen(PORT, "0.0.0.0", () => {
  if (!GEMINI_API_KEY) {
    console.error(
      "⚠️ [STARTUP] GEMINI_API_KEY is NOT set in Render Environment Variables!"
    );
  }
  logTranslate(
    "SERVER_START",
    `🚀 GeminiTranslateServer (${PRIMARY_MODEL} • auto-gain echo-safe PCM24k) on 0.0.0.0:${PORT}`
  );
});