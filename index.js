// GeminiTranslateServer/index.js
// Echo-proof, turn-gated, crack-free PCM streaming server for Gemini Live Translate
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
const GEMINI_LIVE_MODEL = String(
  process.env.GEMINI_LIVE_MODEL || "models/gemini-3.5-live-translate-preview"
).trim();

// 100ms pure digital zero-silence at 16kHz 16-bit mono (3200 zero bytes)
const SILENT_PCM_100MS_B64 = Buffer.alloc(3200).toString("base64");

// 24kHz 16-bit mono PCM output coalescing (48,000 bytes = 1 second)
const OUT_SAMPLE_RATE = 24000;
const OUT_COALESCE_BYTES = 13440; // ~280ms smooth block
const OUT_IDLE_FLUSH_MS = 160;
const FADE_SAMPLES = 48; // 2ms anti-click taper at chunk edges

// Strict VAD & Anti-Echo Constants
const MIN_SPEECH_RMS = 0.016; // Ignores fan/static/room hum
const SAME_ROOM_ECHO_RMS = 0.048; // High barge-in threshold while partner speaker is playing
const SPEECH_CONFIRM_FRAMES = 2; // Require 2 consecutive frames (200ms) to open a turn
const HANGOVER_FRAMES = 8; // 800ms pause tolerance inside a sentence
const ECHO_TAIL_MS = 450; // Acoustic room-decay tail after playback ends

const getGeminiWsUrl = (apiVersion = "v1beta") =>
  `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.${apiVersion}.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(
    GEMINI_API_KEY
  )}`;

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

// ============================================================================
// 🗂️ IN-MEMORY ROOMS & TURN-GATED GEMINI LIVE SESSIONS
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

function interruptListenerPlayback(
  roomId,
  listener,
  sess,
  reason = "new_turn",
  keepAwaitingSpeech = false
) {
  if (!listener || !sess) return;
  clearSessionOutBuffer(sess);

  sess.turnId += 1;
  sess.inputText = "";
  sess.outputText = "";
  sess.turnCompleteEmitted = false;
  sess.awaitingResponseForSpeech = Boolean(keepAwaitingSpeech);

  const now = Date.now();
  listener.playbackEndEstimateMs = now;
  listener.ignoreMicUntil = Math.min(listener.ignoreMicUntil || now, now + 150);

  io.to(listener.socketId).emit("translated_audio_interrupt", {
    roomId,
    sessionId: listener.roomSessionId,
    turnId: sess.turnId,
    reason,
    timestamp: now,
  });
}

function flushSessionAudioToClient(roomId, listener, sess, isFinal = false) {
  if (
    !sess ||
    sess.closed ||
    !listener ||
    !listener.translatorEnabled ||
    !sess.awaitingResponseForSpeech
  ) {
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

  const mode = listener.translateMode || "both";
  const sendSubtitles = mode !== "voice_only";

  listener.playbackEndEstimateMs =
    Math.max(now, listener.playbackEndEstimateMs || 0) + durationMs;
  listener.ignoreMicUntil = listener.playbackEndEstimateMs + ECHO_TAIL_MS;
  sess.lastAudioOutAt = now;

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
    targetLang,
    isSetupComplete: false,
    closed: false,
    turnId: 1,
    awaitingResponseForSpeech: false, // STRICT GATE: ignores any output when nobody spoke!
    turnCompleteEmitted: false,
    lastSpeechReceivedAt: 0,
    lastAudioOutAt: 0,
    pendingInputQueue: [],
    outPcmBuffers: [],
    outPcmBytes: 0,
    outFlushTimer: null,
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
          `✅ Gemini Live ready (${profile.name}, ->${targetLang}) for ${listener.email}`
        );
        io.to(listener.socketId).emit("gemini_session_status", {
          connected: true,
          sessionId: listener.roomSessionId,
          mode: profile.name,
          targetLanguageCode: targetLang,
        });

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

      // 🛑 1. HANDLE GEMINI INTERRUPT
      if (sc.interrupted) {
        interruptListenerPlayback(
          roomId,
          listener,
          sess,
          "gemini_interrupted",
          sess.awaitingResponseForSpeech
        );
        return;
      }

      const now = Date.now();

      // 🛑 2. STRICT SILENCE HALLUCINATION GATE:
      // If nobody has spoken since the last turn finished (or speech was >12s ago),
      // drop any unprompted Gemini audio & text so it NEVER repeats while silent!
      if (
        !sess.awaitingResponseForSpeech ||
        now - (sess.lastSpeechReceivedAt || 0) > 12000
      ) {
        clearSessionOutBuffer(sess);
        sess.inputText = "";
        sess.outputText = "";
        return;
      }

      const mode = listener.translateMode || "both";
      const sendSubtitles = mode !== "voice_only";
      const sendAudio = mode !== "text_only";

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

            if (sess.outPcmBytes >= OUT_COALESCE_BYTES) {
              flushSessionAudioToClient(roomId, listener, sess, false);
            } else {
              sess.outFlushTimer = setTimeout(() => {
                flushSessionAudioToClient(roomId, listener, sess, false);
              }, OUT_IDLE_FLUSH_MS);
            }
          }
        }
      }

      if (hasNewText && sendSubtitles && (sess.outputText || sess.inputText)) {
        sess.lastAudioOutAt = now;
        io.to(listener.socketId).emit("translated_subtitle", {
          roomId,
          sessionId: listener.roomSessionId,
          turnId: sess.turnId,
          originalText: sess.inputText || null,
          translatedText: sess.outputText || null,
          targetLang,
          isFinal: Boolean(sc.turnComplete || sc.generationComplete),
          timestamp: now,
        });
      }

      // 3. TURN COMPLETE -> Flush final tail, emit once, clear captions, and CLOSE gate until next real speech
      if (
        (sc.turnComplete || sc.generationComplete) &&
        !sess.turnCompleteEmitted
      ) {
        sess.turnCompleteEmitted = true;
        if (sendAudio && sess.outPcmBytes > 0) {
          flushSessionAudioToClient(roomId, listener, sess, true);
        }
        io.to(listener.socketId).emit("translated_turn_complete", {
          roomId,
          sessionId: listener.roomSessionId,
          turnId: sess.turnId,
          originalText: sendSubtitles && sess.inputText ? sess.inputText : null,
          translatedText:
            sendSubtitles && sess.outputText ? sess.outputText : null,
          targetLang,
          timestamp: now,
        });

        // Reset buffers and LOCK gate until speaker speaks a brand-new sentence
        sess.inputText = "";
        sess.outputText = "";
        sess.turnId += 1;
        sess.awaitingResponseForSpeech = false;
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
    clearSessionOutBuffer(sess);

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
  } else if (sess.pendingInputQueue.length < 8) {
    sess.pendingInputQueue.push(pcmBase64);
  }
}

// Cleanly finalizes an utterance with 200ms silence + explicit audioStreamEnd so Gemini never repeats old buffer
function finalizeSpeakerUtterance(sess) {
  if (!sess || sess.closed || !sess.isSetupComplete) return;
  if (sess.ws && sess.ws.readyState === WebSocket.OPEN) {
    for (let i = 0; i < 2; i++) {
      sendPcmToGemini(sess, SILENT_PCM_100MS_B64);
    }
    try {
      sess.ws.send(JSON.stringify({ realtimeInput: { audioStreamEnd: true } }));
    } catch (e) {}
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
      noiseFloor: 0.005,
      preRollChunks: [],
      speechStreak: 0,
      hangoverLeft: 0,
      isSpeaking: false,
    };

    participant.socketId = socket.id;
    participant.lastInSeqReceived = 0;
    participant.isClientPlayingAudio = false;
    participant.playbackEndEstimateMs = 0;
    participant.ignoreMicUntil = 0;
    participant.noiseFloor = 0.005;
    participant.speechStreak = 0;
    participant.isSpeaking = false;
    participant.preRollChunks = [];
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
    if (playing) {
      participant.ignoreMicUntil = Math.max(
        participant.ignoreMicUntil || 0,
        now + 2000
      );
    } else {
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

    if (switchedToTextOnly && participant.liveSession) {
      interruptListenerPlayback(
        roomId,
        participant,
        participant.liveSession,
        "voice_muted_by_user",
        false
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
      speaker.speechStreak = 0;
      speaker.preRollChunks = [];
      if (speaker.isSpeaking) {
        speaker.isSpeaking = false;
        speaker.hangoverLeft = 0;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) finalizeSpeakerUtterance(listener.liveSession);
        }
      }
    }
  });

  // ECHO-PROOF 16kHz PCM STREAMING WITH 2-FRAME CONFIRMED VAD & STRICT TURN GATE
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

    // 1. Block speaker's own echo if speaker's own device is playing translated audio
    if (
      pcmBase64 === "SILENCE" ||
      speaker.isClientPlayingAudio ||
      now < (speaker.ignoreMicUntil || 0)
    ) {
      speaker.speechStreak = 0;
      speaker.preRollChunks = [];
      if (speaker.isSpeaking) {
        speaker.isSpeaking = false;
        speaker.hangoverLeft = 0;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) finalizeSpeakerUtterance(listener.liveSession);
        }
      }
      return;
    }

    let alignedB64 = pcmBase64;
    let rms = 0;
    try {
      const rawBuf = Buffer.from(pcmBase64, "base64");
      const evenLen = rawBuf.length - (rawBuf.length % 2);
      if (evenLen < 4) return;
      const cleanBuf =
        evenLen === rawBuf.length ? rawBuf : rawBuf.subarray(0, evenLen);
      rms = calculatePcmBufferRms(cleanBuf);
      if (evenLen !== rawBuf.length) {
        alignedB64 = cleanBuf.toString("base64");
      }
    } catch (e) {
      return;
    }

    // Check if any listener in this room is actively playing translated speech right now
    let anyListenerPlayingNow = false;
    for (const [listenerKey, listener] of room.participants.entries()) {
      if (listenerKey === speakerKey) continue;
      if (
        listener.isClientPlayingAudio ||
        now < (listener.ignoreMicUntil || 0) ||
        (listener.playbackEndEstimateMs || 0) > now
      ) {
        anyListenerPlayingNow = true;
        break;
      }
    }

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
          sess.awaitingResponseForSpeech = true;
          sess.turnCompleteEmitted = false;
          sendPcmToGemini(sess, b64);
        }
      }
    };

    // Adaptive speech threshold + elevated barge-in threshold during active listener playback
    const baseThreshold = Math.max(
      MIN_SPEECH_RMS,
      (speaker.noiseFloor || 0.005) * 3.0
    );
    const triggerThreshold = anyListenerPlayingNow
      ? Math.max(baseThreshold, SAME_ROOM_ECHO_RMS)
      : baseThreshold;
    const sustainThreshold = Math.max(MIN_SPEECH_RMS * 0.8, baseThreshold * 0.75);

    if (speaker.isSpeaking) {
      if (rms >= sustainThreshold) {
        speaker.hangoverLeft = HANGOVER_FRAMES;
        forwardChunkToListeners(alignedB64);
      } else if (speaker.hangoverLeft > 0) {
        speaker.hangoverLeft -= 1;
        forwardChunkToListeners(alignedB64);
      } else {
        // Sentence ended -> explicitly finalize utterance with audioStreamEnd
        speaker.isSpeaking = false;
        speaker.speechStreak = 0;
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          if (listener.liveSession) finalizeSpeakerUtterance(listener.liveSession);
        }
      }
      return;
    }

    // Not currently speaking -> require 2 consecutive frames above threshold to start a turn
    if (rms >= triggerThreshold) {
      speaker.speechStreak = (speaker.speechStreak || 0) + 1;
      if (!Array.isArray(speaker.preRollChunks)) speaker.preRollChunks = [];
      speaker.preRollChunks.push(alignedB64);
      if (speaker.preRollChunks.length > 3) speaker.preRollChunks.shift();

      if (speaker.speechStreak >= SPEECH_CONFIRM_FRAMES) {
        speaker.isSpeaking = true;
        speaker.hangoverLeft = HANGOVER_FRAMES;

        // Cut off any lingering old playback on listeners before starting this new sentence
        for (const [listenerKey, listener] of room.participants.entries()) {
          if (listenerKey === speakerKey) continue;
          const sess = listener.liveSession;
          if (
            sess &&
            !sess.closed &&
            (sess.outPcmBytes > 0 || (listener.playbackEndEstimateMs || 0) > now)
          ) {
            interruptListenerPlayback(
              roomId,
              listener,
              sess,
              "speaker_new_sentence",
              true
            );
          }
        }

        const framesToFlush = speaker.preRollChunks.splice(
          0,
          speaker.preRollChunks.length
        );
        for (const frame of framesToFlush) {
          forwardChunkToListeners(frame);
        }
      }
    } else {
      speaker.speechStreak = 0;
      if (!anyListenerPlayingNow) {
        speaker.noiseFloor = Math.min(
          0.02,
          Math.max(0.003, (speaker.noiseFloor || 0.005) * 0.92 + rms * 0.08)
        );
      }
      if (!Array.isArray(speaker.preRollChunks)) speaker.preRollChunks = [];
      speaker.preRollChunks.push(alignedB64);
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
      sess.awaitingResponseForSpeech = true;
      sess.turnCompleteEmitted = false;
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
    model: GEMINI_LIVE_MODEL,
    mode: "echo_proof_turn_gated_pcm24k_stream",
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
    `🚀 GeminiTranslateServer (${GEMINI_LIVE_MODEL} • echo-proof turn-gated) on 0.0.0.0:${PORT}`
  );
});