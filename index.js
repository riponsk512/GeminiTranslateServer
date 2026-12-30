// GeminiTranslateServer/index.js
// Continuous AI-Studio-style 50ms PCM streaming + server-side C++ WAV encoding (zero Android JS Buffer load)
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
  pingTimeout: 30000,
  transports: ["websocket", "polling"],
});

const PORT = process.env.PORT || 10000;
const GEMINI_API_KEY = String(process.env.GEMINI_API_KEY || "").trim();

const PRIMARY_LIVE_MODEL = String(
  process.env.GEMINI_LIVE_MODEL || "models/gemini-3.5-live-translate-preview"
).trim();
const FALLBACK_LIVE_MODEL = "models/gemini-4-live-translate";

// Exact 50ms 16kHz 16-bit LE mono PCM (1600 bytes) -> strict 1.00x real-time clock
const IN_FRAME_BYTES = 1600;
const SILENT_PCM_50MS_B64 = Buffer.alloc(IN_FRAME_BYTES).toString("base64");

// Server-side 24kHz WAV assembly (48,000 bytes = 1 second):
// WAV #1 flushes fast (~200ms) for instant voice start; WAV #2+ coalesce (~800ms) for uncut speech
const DEFAULT_OUT_SAMPLE_RATE = 24000;
const OUT_FIRST_CHUNK_BYTES = 9600; // ~200ms fast first-word WAV
const OUT_STEADY_CHUNK_BYTES = 38400; // ~800ms smooth unbroken follow-up WAVs
const OUT_FIRST_IDLE_MS = 40;
const OUT_STEADY_IDLE_MS = 140;
const FADE_SAMPLES = 48; // 2ms anti-click taper in native Node.js C++ Buffer

// Continuous streaming thresholds (preserves soft consonants, eliminates noise-only hallucinations)
const AUDIBLE_VOICE_RMS = 0.0022;
const QUIET_HOLD_MS = 450; // Keeps untouched PCM flowing across mid-word gaps
const DIGITAL_SILENCE_TAIL_MS = 2200; // 1x real-time digital zeros after pause for fast commit
const ECHO_TAIL_MS = 220;
const CAPTION_RESET_IDLE_MS = 1500;
const SUBTITLE_THROTTLE_MS = 100;
const DUPLICATE_WINDOW_MS = 4500;

const getGeminiWsUrl = (apiVersion = "v1beta") =>
  `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.${apiVersion}.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(
    GEMINI_API_KEY
  )}`;

const buildSetupPayload = (modelName, targetLang) => ({
  setup: {
    model: modelName,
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
});

const SETUP_PROFILES = [
  {
    name: "primary_v1beta",
    apiVersion: "v1beta",
    model: PRIMARY_LIVE_MODEL,
    build: (targetLang) => buildSetupPayload(PRIMARY_LIVE_MODEL, targetLang),
  },
  {
    name: "primary_v1alpha",
    apiVersion: "v1alpha",
    model: PRIMARY_LIVE_MODEL,
    build: (targetLang) => buildSetupPayload(PRIMARY_LIVE_MODEL, targetLang),
  },
  {
    name: "fallback_v1beta",
    apiVersion: "v1beta",
    model: FALLBACK_LIVE_MODEL,
    build: (targetLang) => buildSetupPayload(FALLBACK_LIVE_MODEL, targetLang),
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

function extractSampleRate(mimeType, fallback = DEFAULT_OUT_SAMPLE_RATE) {
  if (!mimeType || typeof mimeType !== "string") return fallback;
  const match = mimeType.match(/rate=(\d+)/i);
  if (match && match[1]) {
    const parsed = Number(match[1]);
    if (parsed >= 8000 && parsed <= 48000) return parsed;
  }
  return fallback;
}

function calculatePcmBufferRms(pcmBuf) {
  if (!pcmBuf || pcmBuf.length < 4) return 0;
  const samples = Math.floor(pcmBuf.length / 2);
  const step = Math.max(1, Math.floor(samples / 64));
  let sumSq = 0;
  let count = 0;
  for (let i = 0; i < samples; i += step) {
    const val = pcmBuf.readInt16LE(i * 2) / 32768.0;
    sumSq += val * val;
    count++;
  }
  return count > 0 ? Math.sqrt(sumSq / count) : 0;
}

function applyEdgeFade(pcmBuf) {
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

function buildWavBase64FromPcm(pcmBuf, sampleRate = DEFAULT_OUT_SAMPLE_RATE) {
  const alignedLen = pcmBuf.length - (pcmBuf.length % 2);
  if (alignedLen < 64) return null;

  const cleanPcm = applyEdgeFade(pcmBuf.subarray(0, alignedLen));
  const dataSize = cleanPcm.length;

  const header = Buffer.alloc(44);
  header.write("RIFF", 0);
  header.writeUInt32LE(36 + dataSize, 4);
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
  header.writeUInt32LE(dataSize, 40);

  return Buffer.concat([header, cleanPcm]).toString("base64");
}

function appendCaptionDelta(existing, delta, maxChars = 180) {
  const rawDelta = String(delta || "");
  if (!rawDelta) return existing || "";

  let combined = `${existing || ""}${rawDelta}`.replace(/\s+/g, " ").trim();
  if (combined.length <= maxChars) return combined;

  const sliced = combined.slice(-maxChars);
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
// IN-MEMORY ROOMS & CONTINUOUS AI-STUDIO-STYLE GEMINI LIVE SESSIONS
// ============================================================================
const rooms = new Map();
const socketToMeta = new Map();

function clearSessionOutBuffer(sess) {
  if (!sess) return;
  if (sess.outFlushTimer) {
    clearTimeout(sess.outFlushTimer);
    sess.outFlushTimer = null;
  }
  if (sess.subtitleThrottleTimer) {
    clearTimeout(sess.subtitleThrottleTimer);
    sess.subtitleThrottleTimer = null;
  }
  sess.outPcmBuffers = [];
  sess.outPcmBytes = 0;
}

function emitSubtitleNow(roomId, listener, sess, isFinal = false) {
  if (!sess || sess.closed || sess.suppressCurrentTurn || !listener) return;
  if (sess.subtitleThrottleTimer) {
    clearTimeout(sess.subtitleThrottleTimer);
    sess.subtitleThrottleTimer = null;
  }

  const mode = listener.translateMode || "both";
  if (mode === "voice_only") return;
  if (!sess.outputText && !sess.inputText) return;

  const now = Date.now();
  sess.lastSubtitleEmitAt = now;

  if (now - (sess.lastTextLogAt || 0) > 1200) {
    sess.lastTextLogAt = now;
    logTranslate(
      "TEXT_OUT",
      `💬 turn=${sess.turnId} -> ${listener.email}: "${sess.outputText || sess.inputText}"`
    );
  }

  io.to(listener.socketId).emit("translated_subtitle", {
    roomId,
    sessionId: listener.roomSessionId,
    liveSessionId: sess.liveSessionId,
    turnId: sess.turnId,
    originalText: sess.inputText || null,
    translatedText: sess.outputText || null,
    targetLang: sess.targetLang,
    isFinal: Boolean(isFinal),
    timestamp: now,
  });
}

function scheduleThrottledSubtitle(roomId, listener, sess, isFinal = false) {
  if (!sess || sess.closed || sess.suppressCurrentTurn) return;
  const now = Date.now();
  if (
    isFinal ||
    !sess.lastSubtitleEmitAt ||
    now - sess.lastSubtitleEmitAt >= SUBTITLE_THROTTLE_MS
  ) {
    emitSubtitleNow(roomId, listener, sess, isFinal);
    return;
  }

  if (!sess.subtitleThrottleTimer) {
    const waitMs = Math.max(
      20,
      SUBTITLE_THROTTLE_MS - (now - sess.lastSubtitleEmitAt)
    );
    sess.subtitleThrottleTimer = setTimeout(() => {
      sess.subtitleThrottleTimer = null;
      emitSubtitleNow(roomId, listener, sess, false);
    }, waitMs);
  }
}

function hardInterruptListenerPlayback(roomId, listener, sess, reason = "user_action") {
  if (!listener || !sess) return;
  clearSessionOutBuffer(sess);

  sess.turnId += 1;
  sess.turnChunksSent = 0;
  sess.inputText = "";
  sess.outputText = "";
  sess.hasOutputTranscriptionInTurn = false;
  sess.suppressCurrentTurn = false;
  sess.resetCaptionsOnNext = false;
  sess.hasUnansweredSpeech = false;
  sess.audibleFramesInTurn = 0;

  const now = Date.now();
  listener.playbackEndEstimateMs = now;
  listener.ignoreMicUntil = Math.min(listener.ignoreMicUntil || now, now + 100);

  io.to(listener.socketId).emit("translated_audio_interrupt", {
    roomId,
    sessionId: listener.roomSessionId,
    liveSessionId: sess.liveSessionId,
    turnId: sess.turnId,
    reason,
    timestamp: now,
  });
}

function flushSessionAudioToClient(roomId, listener, sess, isFinal = false) {
  if (
    !sess ||
    sess.closed ||
    sess.suppressCurrentTurn ||
    !listener ||
    !listener.translatorEnabled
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

  const sampleRate = sess.outSampleRate || DEFAULT_OUT_SAMPLE_RATE;
  const wavBase64 = buildWavBase64FromPcm(mergedRaw, sampleRate);
  if (!wavBase64) return;

  const now = Date.now();
  const durationMs = Math.round((mergedRaw.length / (sampleRate * 2)) * 1000);
  const seq = ++listener.audioSeq;
  sess.turnChunksSent += 1;

  const mode = listener.translateMode || "both";
  const sendSubtitles = mode !== "voice_only";

  listener.playbackEndEstimateMs =
    Math.max(now, listener.playbackEndEstimateMs || 0) + durationMs;
  listener.ignoreMicUntil = listener.playbackEndEstimateMs + ECHO_TAIL_MS;

  if (now - (sess.lastAudioLogAt || 0) > 1000) {
    sess.lastAudioLogAt = now;
    logTranslate(
      "AUDIO_OUT",
      `🔊 turn=${sess.turnId} seq=${seq} -> ${listener.email} (${sess.targetLang}, ${sampleRate}Hz, ${durationMs}ms, final=${Boolean(isFinal)})`
    );
  }
  sess.lastAudioOutAt = now;

  io.to(listener.socketId).emit("translated_audio_chunk", {
    roomId,
    sessionId: listener.roomSessionId,
    liveSessionId: sess.liveSessionId,
    turnId: sess.turnId,
    seq,
    wavBase64,
    sampleRate,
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
  if (sess.keepaliveTimer) {
    clearInterval(sess.keepaliveTimer);
    sess.keepaliveTimer = null;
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
  const liveSessionId = `ls_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;

  const sess = {
    liveSessionId,
    ws: null,
    profileIdx,
    profileName: profile.name,
    model: profile.model,
    targetLang,
    outSampleRate: DEFAULT_OUT_SAMPLE_RATE,
    isSetupComplete: false,
    closed: false,
    turnId: 1,
    turnChunksSent: 0,
    hasUnansweredSpeech: false,
    audibleFramesInTurn: 0,
    lastAudibleAt: 0,
    lastInputSentAt: Date.now(),
    lastAudioOutAt: 0,
    lastAudioLogAt: 0,
    lastTextLogAt: 0,
    lastSubtitleEmitAt: 0,
    lastInputTextAt: 0,
    lastOutputTextAt: 0,
    lastCompletedOutputNorm: "",
    lastCompletedAt: 0,
    hasOutputTranscriptionInTurn: false,
    suppressCurrentTurn: false,
    resetCaptionsOnNext: false,
    pendingInputQueue: [],
    outPcmBuffers: [],
    outPcmBytes: 0,
    outFlushTimer: null,
    subtitleThrottleTimer: null,
    keepaliveTimer: null,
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

      if (response.goAway) {
        logTranslate("GO_AWAY", `Refreshing Live session for ${listener.email}`);
        openPersistentGeminiSession(roomId, listenerKey, profileIdx);
        return;
      }

      if (response.setupComplete !== undefined) {
        sess.isSetupComplete = true;
        listener.preferredProfileIdx = profileIdx;
        logTranslate(
          "LIVE_READY",
          `✅ Ready (${profile.name} / ${profile.model} -> ${targetLang}) for ${listener.email}`
        );
        io.to(listener.socketId).emit("gemini_session_status", {
          connected: true,
          sessionId: listener.roomSessionId,
          liveSessionId: sess.liveSessionId,
          mode: profile.name,
          model: profile.model,
          targetLanguageCode: targetLang,
        });

        // Fallback silence feeder ONLY if speaker's mic muted/stopped mid-sentence;
        // plus 35s idle keepalive so Gemini never closes the session
        sess.keepaliveTimer = setInterval(() => {
          if (sess.closed || !sess.isSetupComplete) return;
          const nowTs = Date.now();
          const sinceAnyInput = nowTs - (sess.lastInputSentAt || 0);
          const sinceAudible = nowTs - (sess.lastAudibleAt || 0);

          if (
            sess.hasUnansweredSpeech &&
            sess.lastAudibleAt > 0 &&
            sinceAnyInput >= 120 &&
            sinceAudible <= DIGITAL_SILENCE_TAIL_MS
          ) {
            sendPcmToGemini(sess, SILENT_PCM_50MS_B64, false);
          } else if (sinceAnyInput >= 35000) {
            sendPcmToGemini(sess, SILENT_PCM_50MS_B64, false);
          }
        }, 50);

        if (sess.pendingInputQueue.length > 0) {
          const queued = sess.pendingInputQueue.splice(
            0,
            sess.pendingInputQueue.length
          );
          for (const b64 of queued) {
            sendPcmToGemini(sess, b64, true);
          }
        }
        return;
      }

      const sc = response.serverContent || response.server_content;
      if (!sc) return;

      if (sc.interrupted) {
        clearSessionOutBuffer(sess);
        sess.resetCaptionsOnNext = true;
        sess.hasOutputTranscriptionInTurn = false;
        sess.suppressCurrentTurn = false;
        sess.turnChunksSent = 0;
        sess.turnId += 1;
        return;
      }

      const now = Date.now();
      const mode = listener.translateMode || "both";
      const sendAudio = mode !== "text_only";

      // Drop unprompted phantom hallucinations when no speech happened since last completed turn
      if (!sess.hasUnansweredSpeech) {
        clearSessionOutBuffer(sess);
        sess.inputText = "";
        sess.outputText = "";
        return;
      }

      if (now - (sess.lastAudioOutAt || 0) > 1000) {
        sess.turnChunksSent = 0;
      }

      if (sess.resetCaptionsOnNext) {
        sess.resetCaptionsOnNext = false;
        sess.inputText = "";
        sess.outputText = "";
        sess.hasOutputTranscriptionInTurn = false;
        sess.suppressCurrentTurn = false;
        sess.lastSubtitleEmitAt = 0;
        sess.turnChunksSent = 0;
      }

      let hasNewText = false;
      const inTx =
        sc.inputTranscription?.text ?? sc.input_transcription?.text ?? "";
      const outTx =
        sc.outputTranscription?.text ?? sc.output_transcription?.text ?? "";

      if (inTx) {
        if (now - (sess.lastInputTextAt || 0) > CAPTION_RESET_IDLE_MS) {
          sess.inputText = "";
        }
        sess.lastInputTextAt = now;
        const nextIn = appendCaptionDelta(sess.inputText, inTx, 180);
        if (nextIn !== sess.inputText) {
          sess.inputText = nextIn;
          hasNewText = true;
        }
      }

      if (outTx) {
        sess.hasOutputTranscriptionInTurn = true;
        if (now - (sess.lastOutputTextAt || 0) > CAPTION_RESET_IDLE_MS) {
          sess.outputText = "";
        }
        sess.lastOutputTextAt = now;
        const nextOut = appendCaptionDelta(sess.outputText, outTx, 180);
        if (nextOut !== sess.outputText) {
          sess.outputText = nextOut;
          hasNewText = true;
        }
      }

      const modelTurn = sc.modelTurn || sc.model_turn;
      const parts = modelTurn?.parts || [];
      for (const part of parts) {
        if (part?.text && part.text.trim() && !sess.hasOutputTranscriptionInTurn) {
          if (now - (sess.lastOutputTextAt || 0) > CAPTION_RESET_IDLE_MS) {
            sess.outputText = "";
          }
          sess.lastOutputTextAt = now;
          sess.outputText = appendCaptionDelta(sess.outputText, part.text, 180);
          hasNewText = true;
        }

        const inlineObj = part?.inlineData || part?.inline_data || null;
        const inlineB64 = inlineObj?.data ?? null;
        if (sendAudio && inlineB64 && !sess.suppressCurrentTurn) {
          const mimeType = inlineObj?.mimeType || inlineObj?.mime_type || "";
          sess.outSampleRate = extractSampleRate(
            mimeType,
            DEFAULT_OUT_SAMPLE_RATE
          );

          const rawBuf = Buffer.from(inlineB64, "base64");
          const alignedLen = rawBuf.length - (rawBuf.length % 2);
          if (alignedLen > 0) {
            sess.outPcmBuffers.push(rawBuf.subarray(0, alignedLen));
            sess.outPcmBytes += alignedLen;

            if (sess.outFlushTimer) {
              clearTimeout(sess.outFlushTimer);
              sess.outFlushTimer = null;
            }

            const isFirstChunk = sess.turnChunksSent === 0;
            const targetBytes = isFirstChunk
              ? OUT_FIRST_CHUNK_BYTES
              : OUT_STEADY_CHUNK_BYTES;
            const idleMs = isFirstChunk ? OUT_FIRST_IDLE_MS : OUT_STEADY_IDLE_MS;

            if (sess.outPcmBytes >= targetBytes) {
              flushSessionAudioToClient(roomId, listener, sess, false);
            } else {
              sess.outFlushTimer = setTimeout(() => {
                flushSessionAudioToClient(roomId, listener, sess, false);
              }, idleMs);
            }
          }
        }
      }

      const curOutNorm = normalizeForDedup(sess.outputText);
      if (
        curOutNorm &&
        curOutNorm.length >= 3 &&
        curOutNorm === sess.lastCompletedOutputNorm &&
        now - (sess.lastCompletedAt || 0) < DUPLICATE_WINDOW_MS &&
        sess.audibleFramesInTurn < 6
      ) {
        sess.suppressCurrentTurn = true;
        clearSessionOutBuffer(sess);
      }

      const isTurnComplete = Boolean(sc.turnComplete || sc.turn_complete);
      const isGenComplete = Boolean(
        sc.generationComplete || sc.generation_complete
      );

      if (hasNewText && !sess.suppressCurrentTurn) {
        scheduleThrottledSubtitle(
          roomId,
          listener,
          sess,
          isTurnComplete || isGenComplete
        );
      }

      if (isTurnComplete || isGenComplete) {
        if (!sess.suppressCurrentTurn && sendAudio && sess.outPcmBytes > 0) {
          flushSessionAudioToClient(roomId, listener, sess, true);
        }
        if (isTurnComplete) {
          if (!sess.suppressCurrentTurn) {
            emitSubtitleNow(roomId, listener, sess, true);
            const sendSubtitles = mode !== "voice_only";
            io.to(listener.socketId).emit("translated_turn_complete", {
              roomId,
              sessionId: listener.roomSessionId,
              liveSessionId: sess.liveSessionId,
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
            }
            sess.lastCompletedAt = now;
          }

          const speakerStillTalking = now - (sess.lastAudibleAt || 0) < 600;
          sess.hasUnansweredSpeech = speakerStillTalking;
          sess.audibleFramesInTurn = speakerStillTalking ? 2 : 0;
          sess.turnId += 1;
          sess.turnChunksSent = 0;
          sess.hasOutputTranscriptionInTurn = false;
          sess.suppressCurrentTurn = false;
          sess.resetCaptionsOnNext = true;
        }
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
    if (sess.keepaliveTimer) {
      clearInterval(sess.keepaliveTimer);
      sess.keepaliveTimer = null;
    }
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

function sendPcmToGemini(sess, pcmBase64, isAudibleVoice = false) {
  if (!sess || sess.closed || !pcmBase64) return;
  if (sess.ws && sess.ws.readyState === WebSocket.OPEN && sess.isSetupComplete) {
    try {
      const now = Date.now();
      sess.lastInputSentAt = now;
      if (isAudibleVoice) {
        sess.lastAudibleAt = now;
        sess.audibleFramesInTurn += 1;
        if (sess.audibleFramesInTurn >= 2) {
          sess.hasUnansweredSpeech = true;
        }
      }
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
  } else if (isAudibleVoice && sess.pendingInputQueue.length < 25) {
    sess.pendingInputQueue.push(pcmBase64);
  }
}

// CONTINUOUS AI-STUDIO-STYLE STREAMER:
// Streams 100% untouched mic PCM while speaking, then transitions smoothly at exact 1.00x real-time
// into clean 50ms digital zeros after a 450ms pause.
function processSpeakerPcmFrame(roomId, room, speakerKey, speaker, frameBuf) {
  const now = Date.now();
  const evenLen = frameBuf.length - (frameBuf.length % 2);
  if (evenLen < 4) return;
  const cleanBuf =
    evenLen === frameBuf.length ? frameBuf : frameBuf.subarray(0, evenLen);
  const frameB64 = cleanBuf.toString("base64");
  const rms = calculatePcmBufferRms(cleanBuf);

  const forwardToListeners = (b64, isAudibleVoice) => {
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
      if (sess) sendPcmToGemini(sess, b64, isAudibleVoice);
    }
  };

  // While speaker's own device plays translated audio, substitute clean digital zeros
  if (speaker.isClientPlayingAudio || now < (speaker.ignoreMicUntil || 0)) {
    if (speaker.inSpeechStream) {
      forwardToListeners(SILENT_PCM_50MS_B64, false);
      if (now - (speaker.lastAudibleAt || 0) > DIGITAL_SILENCE_TAIL_MS) {
        speaker.inSpeechStream = false;
      }
    }
    return;
  }

  const audibleThreshold = Math.min(
    0.006,
    Math.max(AUDIBLE_VOICE_RMS, (speaker.noiseFloor || 0.0012) * 1.9)
  );

  if (rms >= audibleThreshold) {
    speaker.lastAudibleAt = now;
    if (!speaker.inSpeechStream) {
      speaker.inSpeechStream = true;
      logTranslate(
        "SPEECH_START",
        `🎙️ Continuous stream start: ${speaker.email} (rms=${rms.toFixed(4)})`
      );
      if (
        Array.isArray(speaker.preRollChunks) &&
        speaker.preRollChunks.length > 0
      ) {
        for (const pre of speaker.preRollChunks) {
          forwardToListeners(pre, false);
        }
        speaker.preRollChunks = [];
      }
    }
    forwardToListeners(frameB64, true);
  } else if (speaker.inSpeechStream) {
    const quietElapsed = now - (speaker.lastAudibleAt || 0);
    if (quietElapsed <= QUIET_HOLD_MS) {
      forwardToListeners(frameB64, false);
    } else if (quietElapsed <= QUIET_HOLD_MS + DIGITAL_SILENCE_TAIL_MS) {
      forwardToListeners(SILENT_PCM_50MS_B64, false);
    } else {
      speaker.inSpeechStream = false;
    }
  } else {
    speaker.noiseFloor = Math.min(
      0.003,
      Math.max(0.0008, (speaker.noiseFloor || 0.0012) * 0.94 + rms * 0.06)
    );
    if (!Array.isArray(speaker.preRollChunks)) speaker.preRollChunks = [];
    speaker.preRollChunks.push(frameB64);
    if (speaker.preRollChunks.length > 4) speaker.preRollChunks.shift(); // 200ms pre-roll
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
// SOCKET.IO CONNECTION HANDLER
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
      noiseFloor: 0.0012,
      preRollChunks: [],
      inPcmCarry: Buffer.alloc(0),
      inSpeechStream: false,
      lastAudibleAt: 0,
    };

    participant.socketId = socket.id;
    participant.lastInSeqReceived = 0;
    participant.isClientPlayingAudio = false;
    participant.playbackEndEstimateMs = 0;
    participant.ignoreMicUntil = 0;
    participant.noiseFloor = 0.0012;
    participant.inSpeechStream = false;
    participant.lastAudibleAt = 0;
    participant.preRollChunks = [];
    participant.inPcmCarry = Buffer.alloc(0);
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

    if ((switchedToTextOnly || listenChanged) && participant.liveSession) {
      hardInterruptListenerPlayback(
        roomId,
        participant,
        participant.liveSession,
        switchedToTextOnly ? "voice_muted_by_user" : "language_changed"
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
      speaker.inPcmCarry = Buffer.alloc(0);
      speaker.inSpeechStream = false;
    }
  });

  socket.on("stream_mic_pcm_16k", (payload) => {
    const meta = socketToMeta.get(socket.id);
    const roomId = payload?.roomId
      ? String(payload.roomId).trim().toLowerCase()
      : meta?.roomId;
    const speakerKey = payload?.email
      ? String(payload.email).trim().toLowerCase()
      : meta?.emailKey;
    const inSeq = Number(payload?.inSeq) || 0;

    if (!roomId || !speakerKey || !rooms.has(roomId)) return;
    const room = rooms.get(roomId);
    const speaker = room.participants.get(speakerKey);
    if (!speaker) return;

    if (inSeq > 0 && inSeq <= (speaker.lastInSeqReceived || 0)) return;
    if (inSeq > 0) speaker.lastInSeqReceived = inSeq;

    if (payload?.pcmBase64 === "SILENCE") return;

    const rawList = Array.isArray(payload?.pcmChunks)
      ? payload.pcmChunks
      : payload?.pcmBase64
      ? [payload.pcmBase64]
      : [];
    if (rawList.length === 0) return;

    let combined;
    try {
      const bufs = [];
      if (speaker.inPcmCarry && speaker.inPcmCarry.length > 0) {
        bufs.push(speaker.inPcmCarry);
      }
      for (const b64 of rawList) {
        if (typeof b64 === "string" && b64.length > 0) {
          bufs.push(Buffer.from(b64, "base64"));
        }
      }
      if (bufs.length === 0) return;
      combined = bufs.length === 1 ? bufs[0] : Buffer.concat(bufs);
    } catch (e) {
      return;
    }

    let offset = 0;
    while (offset + IN_FRAME_BYTES <= combined.length) {
      const frame = combined.subarray(offset, offset + IN_FRAME_BYTES);
      offset += IN_FRAME_BYTES;
      processSpeakerPcmFrame(roomId, room, speakerKey, speaker, frame);
    }
    speaker.inPcmCarry =
      offset < combined.length
        ? Buffer.from(combined.subarray(offset))
        : Buffer.alloc(0);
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
    if (sess) sendPcmToGemini(sess, pcmBase64, true);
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
    model: PRIMARY_LIVE_MODEL,
    fallbackModel: FALLBACK_LIVE_MODEL,
    mode: "ai_studio_continuous_50ms_server_wav",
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
    `🚀 GeminiTranslateServer (${PRIMARY_LIVE_MODEL} • AI Studio continuous 50ms + server WAV) on 0.0.0.0:${PORT}`
  );
});