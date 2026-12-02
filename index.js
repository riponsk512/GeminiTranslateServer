// GeminiTranslateServer/index.js
// Ultra-low-latency continuous streaming server for models/gemini-3.5-live-translate-preview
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
const GEMINI_LIVE_MODEL = "models/gemini-3.5-live-translate-preview";

// 100ms pure digital zero-silence at 16kHz 16-bit mono (3200 zero bytes)
const SILENT_PCM_100MS_B64 = Buffer.alloc(3200).toString("base64");

const getGeminiWsUrl = (apiVersion = "v1beta") =>
  `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.${apiVersion}.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(
    GEMINI_API_KEY
  )}`;

// Verified working Gemini 3.5 Live Translate setup schemas
const SETUP_PROFILES = [
  {
    name: "v1beta_stream",
    apiVersion: "v1beta",
    build: (targetLang) => ({
      setup: {
        model: GEMINI_LIVE_MODEL,
        inputAudioTranscription: {},
        outputAudioTranscription: {},
        generationConfig: {
          responseModalities: ["AUDIO"],
          translationConfig: {
            targetLanguageCode: targetLang,
            echoTargetLanguage: false,
          },
        },
      },
    }),
  },
  {
    name: "v1alpha_stream",
    apiVersion: "v1alpha",
    build: (targetLang) => ({
      setup: {
        model: GEMINI_LIVE_MODEL,
        inputAudioTranscription: {},
        outputAudioTranscription: {},
        generationConfig: {
          responseModalities: ["AUDIO"],
          translationConfig: {
            targetLanguageCode: targetLang,
            echoTargetLanguage: false,
          },
        },
      },
    }),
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

// ============================================================================
// 🔊 FAST 24,000 Hz 16-BIT MONO LITTLE-ENDIAN WAV BUILDER (SEAMLESS 2ms FADE)
// ============================================================================
function buildNative24kWav(pcm24kBuffers) {
  let pcmData = Buffer.concat(pcm24kBuffers);
  if (pcmData.length % 2 !== 0) {
    pcmData = pcmData.subarray(0, pcmData.length - 1);
  }
  const sampleRate = 24000;
  const dataLen = pcmData.length;
  const totalSamples = Math.floor(dataLen / 2);

  const fadeSamples = Math.min(48, Math.floor(totalSamples / 12));
  for (let i = 0; i < fadeSamples; i++) {
    const gain = i / fadeSamples;
    const firstIdx = i * 2;
    const lastIdx = (totalSamples - 1 - i) * 2;
    pcmData.writeInt16LE(
      Math.round(pcmData.readInt16LE(firstIdx) * gain),
      firstIdx
    );
    pcmData.writeInt16LE(
      Math.round(pcmData.readInt16LE(lastIdx) * gain),
      lastIdx
    );
  }

  const header = Buffer.alloc(44);
  header.write("RIFF", 0);
  header.writeUInt32LE(36 + dataLen, 4);
  header.write("WAVE", 8);
  header.write("fmt ", 12);
  header.writeUInt32LE(16, 16);
  header.writeUInt16LE(1, 20);
  header.writeUInt16LE(1, 22);
  header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(sampleRate * 2, 28);
  header.writeUInt16LE(2, 32);
  header.writeUInt16LE(16, 34);
  header.write("data", 36);
  header.writeUInt32LE(dataLen, 40);

  return {
    wavBuffer: Buffer.concat([header, pcmData]),
    durationMs: Math.round((dataLen / (sampleRate * 2)) * 1000),
  };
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

function cleanCaption(text, maxChars = 140) {
  let clean = String(text || "").replace(/\s+/g, " ").trim();
  if (!clean) return "";
  if (clean.length <= maxChars) return clean;
  const sliced = clean.slice(-maxChars);
  const firstSpace = sliced.indexOf(" ");
  return firstSpace > 0 ? sliced.slice(firstSpace + 1).trim() : sliced;
}

// ============================================================================
// 🗂️ IN-MEMORY ROOMS & PERSISTENT CONTINUOUS GEMINI 3.5 LIVE SESSIONS
// ============================================================================
const rooms = new Map();
const socketToMeta = new Map();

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
  if (sess.outFlushTimer) {
    clearTimeout(sess.outFlushTimer);
    sess.outFlushTimer = null;
  }
  sess.outPcm24kBuffers = [];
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
    targetLang,
    isSetupComplete: false,
    closed: false,
    isFirstBurst: true,
    hasLoggedFirstReply: false,
    lastAudioOutAt: 0,
    outPcm24kBuffers: [],
    pendingInputQueue: [],
    inputText: "",
    outputText: "",
    outFlushTimer: null,
  };

  listener.liveSession = sess;
  const ws = new WebSocket(getGeminiWsUrl(profile.apiVersion));
  sess.ws = ws;

  const flushAudioMicroBurst = (isTurnEnd = false) => {
    if (sess.closed) return;
    if (sess.outFlushTimer) {
      clearTimeout(sess.outFlushTimer);
      sess.outFlushTimer = null;
    }

    const mode = listener.translateMode || "both";
    const sendSubtitles = mode !== "voice_only";
    const sendAudio = mode !== "text_only";
    const now = Date.now();

    if (sendAudio && sess.outPcm24kBuffers.length > 0) {
      const chunks = sess.outPcm24kBuffers.splice(0, sess.outPcm24kBuffers.length);
      const { wavBuffer, durationMs } = buildNative24kWav(chunks);

      if (durationMs >= 60) {
        const seq = ++listener.audioSeq;
        listener.ignoreMicUntil =
          Math.max(now, listener.ignoreMicUntil || 0) + durationMs + 350;

        logTranslate(
          "VOICE_24K_SENT",
          `🔊 WAV #${seq} (${durationMs}ms, ->${targetLang}) to ${listener.email}`,
          { text: sess.outputText || sess.inputText || "" }
        );

        io.to(listener.socketId).emit("translated_audio_chunk", {
          roomId,
          sessionId: listener.roomSessionId,
          seq,
          wavBase64: wavBuffer.toString("base64"),
          audioFormat: "wav",
          sampleRate: 24000,
          durationMs,
          originalText: sendSubtitles && sess.inputText ? cleanCaption(sess.inputText) : null,
          translatedText: sendSubtitles && sess.outputText ? cleanCaption(sess.outputText) : null,
          targetLang,
          isFinal: Boolean(isTurnEnd),
          timestamp: now,
        });
      }
    } else if (sendSubtitles && isTurnEnd && (sess.outputText || sess.inputText)) {
      io.to(listener.socketId).emit("translated_subtitle", {
        roomId,
        sessionId: listener.roomSessionId,
        originalText: sess.inputText ? cleanCaption(sess.inputText) : null,
        translatedText: sess.outputText ? cleanCaption(sess.outputText) : null,
        targetLang,
        isFinal: true,
        timestamp: now,
      });
    }

    if (isTurnEnd) {
      sess.isFirstBurst = true;
      sess.inputText = "";
      sess.outputText = "";
    }
  };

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
          `✅ Continuous Gemini 3.5 Live ready (${profile.name}, ->${targetLang}) for ${listener.email}`
        );
        io.to(listener.socketId).emit("gemini_session_status", {
          connected: true,
          sessionId: listener.roomSessionId,
          mode: profile.name,
          targetLanguageCode: targetLang,
        });

        if (sess.pendingInputQueue.length > 0) {
          const queued = sess.pendingInputQueue.splice(0, sess.pendingInputQueue.length);
          for (const b64 of queued) {
            sendPcmToGemini(sess, b64);
          }
        }
        return;
      }

      const sc = response.serverContent;
      if (!sc) return;

      if (!sess.hasLoggedFirstReply) {
        sess.hasLoggedFirstReply = true;
        logTranslate("GEMINI_REPLY", `First serverContent received for ${listener.email}`, {
          hasInTx: Boolean(sc.inputTranscription?.text),
          hasOutTx: Boolean(sc.outputTranscription?.text),
          partsCount: sc.modelTurn?.parts?.length || 0,
        });
      }

      const mode = listener.translateMode || "both";
      const sendSubtitles = mode !== "voice_only";
      const sendAudio = mode !== "text_only";
      const now = Date.now();

      if (now - sess.lastAudioOutAt > 1800) {
        sess.isFirstBurst = true;
        sess.inputText = "";
        sess.outputText = "";
      }

      let hasNewText = false;

      if (sc.inputTranscription?.text) {
        const piece = String(sc.inputTranscription.text);
        if (piece.trim()) {
          hasNewText = true;
          sess.inputText = cleanCaption(`${sess.inputText} ${piece}`, 140);
        }
      }

      if (sc.outputTranscription?.text) {
        const piece = String(sc.outputTranscription.text);
        if (piece.trim()) {
          hasNewText = true;
          sess.outputText = cleanCaption(`${sess.outputText} ${piece}`, 140);
        }
      }

      const parts = sc.modelTurn?.parts || [];
      for (const part of parts) {
        if (part?.text && part.text.trim()) {
          hasNewText = true;
          sess.outputText = cleanCaption(`${sess.outputText} ${part.text.trim()}`, 140);
        }

        if (sendAudio && part?.inlineData?.data) {
          const outBuf = Buffer.from(part.inlineData.data, "base64");
          if (outBuf.length > 0) {
            sess.lastAudioOutAt = now;
            sess.outPcm24kBuffers.push(outBuf);

            // Instant micro-burst streaming (~200ms first burst, ~350ms sustained)
            const targetChunks = sess.isFirstBurst ? 2 : 3;
            if (sess.outPcm24kBuffers.length >= targetChunks) {
              sess.isFirstBurst = false;
              flushAudioMicroBurst(false);
            } else {
              clearTimeout(sess.outFlushTimer);
              sess.outFlushTimer = setTimeout(() => {
                sess.isFirstBurst = false;
                flushAudioMicroBurst(false);
              }, 140);
            }
          }
        }
      }

      if (hasNewText && sendSubtitles && (sess.outputText || sess.inputText)) {
        sess.lastAudioOutAt = now;
        io.to(listener.socketId).emit("translated_subtitle", {
          roomId,
          sessionId: listener.roomSessionId,
          originalText: sess.inputText || null,
          translatedText: sess.outputText || null,
          targetLang,
          isFinal: Boolean(sc.turnComplete),
          timestamp: now,
        });
      }

      if (sc.turnComplete || sc.generationComplete) {
        flushAudioMicroBurst(true);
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

    if (listener.liveSession === sess) {
      listener.liveSession = null;
    }

    if (failedBeforeSetup) {
      logTranslate(
        "SETUP_REJECTED",
        `Gemini closed (${profile.name}) before setupComplete for ${listener.email}`,
        { code, reason: reasonStr }
      );
      if (
        (code === 1007 || code === 1008) &&
        profileIdx + 1 < SETUP_PROFILES.length
      ) {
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

    logTranslate("WS_CLOSED", `Session closed (${code}) for ${listener.email}`, {
      reason: reasonStr,
    });

    if (listener.translatorEnabled && listener.hasMinutes && listener.listenLang) {
      listener.reconnectTimer = setTimeout(() => {
        openPersistentGeminiSession(roomId, listenerKey);
      }, 600);
    }
  });

  return sess;
}

function sendPcmToGemini(sess, pcmBase64) {
  if (!sess || sess.closed) return;
  if (sess.ws && sess.ws.readyState === WebSocket.OPEN && sess.isSetupComplete) {
    try {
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
      roomSessionId: `rs_${Date.now()}_${Math.random().toString(36).substring(2, 5)}`,
      speakLang: String(speakLang || "auto"),
      listenLang: String(listenLang || ""),
      translateMode: String(translateMode || "both"),
      translatorEnabled: Boolean(translatorEnabled),
      hasMinutes: Boolean(hasMinutes),
      preferredProfileIdx: 0,
      liveSession: null,
      reconnectTimer: null,
      isClientPlayingAudio: false,
      ignoreMicUntil: 0,
      lastInSeqReceived: 0,
      audioSeq: 0,
      preRollChunk: null,
      hangoverLeft: 0,
      isSpeaking: false,
      rxCount: 0,
      rxSentToGemini: 0,
      rxMaxRms: 0,
      lastRxLogAt: 0,
    };

    participant.socketId = socket.id;
    participant.lastInSeqReceived = 0;
    participant.isClientPlayingAudio = false;
    participant.speakLang = String(speakLang || participant.speakLang || "auto");
    participant.listenLang =
      listenLang !== undefined ? String(listenLang || "") : participant.listenLang;
    participant.translateMode = String(translateMode || participant.translateMode || "both");
    participant.translatorEnabled = Boolean(translatorEnabled);
    participant.hasMinutes = Boolean(hasMinutes);

    room.participants.set(emailKey, participant);

    logTranslate("ROOM_JOIN", `${participant.email} joined room`, {
      roomId,
      membersInRoom: Array.from(room.participants.keys()),
      listenLang: participant.listenLang,
      translatorEnabled: participant.translatorEnabled,
    });

    broadcastRoomTranslateState(roomId);

    if (participant.translatorEnabled && participant.hasMinutes && participant.listenLang) {
      openPersistentGeminiSession(roomId, emailKey);
    } else {
      closeListenerSession(participant);
    }
  });

  // Diagnostic telemetry from speaker's mic driver (shows immediately in Render logs!)
  socket.on("client_mic_status", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const emailKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    logTranslate("CLIENT_MIC_STATUS", `Mic update from ${emailKey || socket.id}`, payload);

    // If speaker's phone has no PCM module linked, warn listener immediately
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
    if (!playing) {
      participant.ignoreMicUntil = Math.max(
        participant.ignoreMicUntil || 0,
        Date.now() + 300
      );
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

    participant.speakLang = nextSpeak;
    participant.listenLang = nextListen;
    participant.translateMode = nextMode;
    participant.translatorEnabled = nextEnabled;
    participant.hasMinutes = nextMins;

    logTranslate("CONFIG_UPDATE", `${participant.email} updated config`, {
      roomId,
      listenLang: nextListen,
      translateMode: nextMode,
      translatorEnabled: nextEnabled,
      membersInRoom: Array.from(room.participants.keys()),
    });

    broadcastRoomTranslateState(roomId);

    if (participant.translatorEnabled && participant.hasMinutes && participant.listenLang) {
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
    if (speaker && speaker.isSpeaking) {
      speaker.isSpeaking = false;
      speaker.hangoverLeft = 0;
      for (const [listenerKey, listener] of room.participants.entries()) {
        if (listenerKey === speakerKey) continue;
        if (listener.liveSession) sendTrailingSilencePad(listener.liveSession);
      }
    }
  });

  // ZERO-DELAY CONTINUOUS 16kHz PCM STREAMING TO PERSISTENT GEMINI 3.5 LIVE SESSION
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

    let rms = 0;
    try {
      rms = calculatePcmBufferRms(Buffer.from(pcmBase64, "base64"));
    } catch (e) {
      return;
    }

    speaker.rxCount = (speaker.rxCount || 0) + 1;
    if (rms > (speaker.rxMaxRms || 0)) speaker.rxMaxRms = rms;

    let activeListenerCount = 0;
    const forwardChunkToListeners = (b64) => {
      for (const [listenerKey, listener] of room.participants.entries()) {
        if (listenerKey === speakerKey) continue;
        if (!listener.translatorEnabled || !listener.hasMinutes || !listener.listenLang) continue;
        activeListenerCount++;
        const sess = openPersistentGeminiSession(roomId, listenerKey);
        if (sess) {
          sendPcmToGemini(sess, b64);
          speaker.rxSentToGemini = (speaker.rxSentToGemini || 0) + 1;
        }
      }
    };

    // Sensitive 0.0025 RMS speech threshold so even soft speech starts translating immediately
    if (rms >= 0.0025) {
      if (!speaker.isSpeaking) {
        speaker.isSpeaking = true;
        if (speaker.preRollChunk) {
          forwardChunkToListeners(speaker.preRollChunk);
          speaker.preRollChunk = null;
        }
      }
      speaker.hangoverLeft = 5;
      forwardChunkToListeners(pcmBase64);
    } else if (speaker.isSpeaking) {
      if (speaker.hangoverLeft > 0) {
        speaker.hangoverLeft -= 1;
        forwardChunkToListeners(pcmBase64);
      } else {
        speaker.isSpeaking = false;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) sendTrailingSilencePad(listener.liveSession);
        }
      }
    } else {
      speaker.preRollChunk = pcmBase64;
    }

    // Throttled 3-second telemetry log so you can see live PCM frames & RMS in Render
    if (now - (speaker.lastRxLogAt || 0) >= 3000) {
      speaker.lastRxLogAt = now;
      logTranslate("MIC_RX", `PCM stream from ${speaker.email}`, {
        roomId,
        frames3s: speaker.rxCount,
        sentToGemini: speaker.rxSentToGemini || 0,
        maxRms: Number((speaker.rxMaxRms || 0).toFixed(4)),
        activeListeners: activeListenerCount,
      });
      speaker.rxCount = 0;
      speaker.rxSentToGemini = 0;
      speaker.rxMaxRms = 0;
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
    if (sess) sendPcmToGemini(sess, pcmBase64);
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
    model: GEMINI_LIVE_MODEL,
    mode: "continuous_instant_stream",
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
    console.error("⚠️ [STARTUP] GEMINI_API_KEY is NOT set in Render Environment Variables!");
  }
  logTranslate(
    "SERVER_START",
    `🚀 GeminiTranslateServer (${GEMINI_LIVE_MODEL} • continuous stream) on 0.0.0.0:${PORT}`
  );
});