// GeminiTranslateServer/index.js
// Accurate, fast-start, echo-gated, duplicate-free Gemini Live Translate relay server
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

const PRIMARY_LIVE_MODEL = String(
  process.env.GEMINI_LIVE_MODEL || "models/gemini-4-live-translate"
).trim();
const FALLBACK_LIVE_MODEL = "models/gemini-3.5-live-translate-preview";

// Exact 100ms 16kHz 16-bit LE mono PCM (3200 bytes) — matches Android bufferSize 1:1
const IN_FRAME_BYTES = 3200;
const SILENT_PCM_100MS_B64 = Buffer.alloc(IN_FRAME_BYTES).toString("base64");

// 24kHz 16-bit mono RAW PCM streaming (48,000 bytes = 1 second)
const DEFAULT_OUT_SAMPLE_RATE = 24000;
const OUT_FIRST_CHUNK_BYTES = 6400; // ~133ms fast first-word start
const OUT_STEADY_CHUNK_BYTES = 14400; // ~300ms steady raw blocks for seamless client stitching
const OUT_FIRST_IDLE_MS = 40;
const OUT_STEADY_IDLE_MS = 80;

// Calibrated Android audioSource:7 VAD (real speech is 0.012-0.098 RMS; noise/echo is <0.004)
const MIN_SPEECH_RMS = 0.0055;
const MAX_ADAPTIVE_THRESHOLD = 0.012;
const TRIGGER_CONSECUTIVE_FRAMES = 2; // 200ms real voice required (blocks clicks/breaths/taps)
const HANGOVER_FRAMES = 5; // 500ms bridges mid-sentence word pauses without cutting words
const POST_SPEECH_SILENCE_MS = 2200; // Strictly 1x real-time silence stops immediately on turnComplete
const ECHO_TAIL_MS = 320;
const CAPTION_RESET_IDLE_MS = 1600;
const DUPLICATE_WINDOW_MS = 5000;

const getGeminiWsUrl = (apiVersion = "v1beta") =>
  `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.${apiVersion}.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(
    GEMINI_API_KEY
  )}`;

// Clean native Gemini Live Translate setup (NO aggressive START/END_SENSITIVITY_HIGH chopping)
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
    name: "gemini4_v1beta",
    apiVersion: "v1beta",
    model: PRIMARY_LIVE_MODEL,
    build: (targetLang) => buildSetupPayload(PRIMARY_LIVE_MODEL, targetLang),
  },
  {
    name: "gemini35_v1beta",
    apiVersion: "v1beta",
    model: FALLBACK_LIVE_MODEL,
    build: (targetLang) => buildSetupPayload(FALLBACK_LIVE_MODEL, targetLang),
  },
  {
    name: "gemini35_v1alpha",
    apiVersion: "v1alpha",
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
// 🗂️ IN-MEMORY ROOMS & STRICT RESPONSE-GATED GEMINI LIVE SESSIONS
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
  sess.awaitingResponse = false;

  const now = Date.now();
  listener.playbackEndEstimateMs = now;
  listener.ignoreMicUntil = Math.min(listener.ignoreMicUntil || now, now + 120);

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

  const alignedLen = mergedRaw.length - (mergedRaw.length % 2);
  if (alignedLen < 64) return;

  const sampleRate = sess.outSampleRate || DEFAULT_OUT_SAMPLE_RATE;
  const cleanRaw = mergedRaw.subarray(0, alignedLen);
  const b64 = cleanRaw.toString("base64");
  const now = Date.now();
  const durationMs = Math.round((cleanRaw.length / (sampleRate * 2)) * 1000);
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
    pcm24kBase64: b64,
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
  if (sess.silenceClockTimer) {
    clearInterval(sess.silenceClockTimer);
    sess.silenceClockTimer = null;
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
    awaitingResponse: false,
    realSpeechFramesInTurn: 0,
    lastRealSpeechAt: 0,
    lastInputSentAt: Date.now(),
    lastAudioOutAt: 0,
    lastAudioLogAt: 0,
    lastTextLogAt: 0,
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
    silenceClockTimer: null,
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

        // Strict 1x real-time (100ms) digital-silence clock:
        // Runs ONLY while awaitingResponse after real speech, and stops immediately on turnComplete
        sess.silenceClockTimer = setInterval(() => {
          if (sess.closed || !sess.isSetupComplete) return;
          const nowTs = Date.now();
          const sinceRealSpeech = nowTs - (sess.lastRealSpeechAt || 0);
          const sinceAnyInput = nowTs - (sess.lastInputSentAt || 0);

          if (
            sess.awaitingResponse &&
            sess.lastRealSpeechAt > 0 &&
            sinceRealSpeech >= 110 &&
            sinceRealSpeech <= POST_SPEECH_SILENCE_MS &&
            sinceAnyInput >= 95
          ) {
            sendPcmToGemini(sess, SILENT_PCM_100MS_B64, false);
          } else if (sinceAnyInput >= 35000) {
            // Single quiet keepalive every 35s prevents Gemini's 120s idle close
            sendPcmToGemini(sess, SILENT_PCM_100MS_B64, false);
          }
        }, 100);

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
      const sendSubtitles = mode !== "voice_only";
      const sendAudio = mode !== "text_only";

      // 🛑 STRICT SILENCE HALLUCINATION BLOCKER:
      // If nobody sent real speech since the last completed turn, drop phantom Gemini loops immediately!
      if (!sess.awaitingResponse) {
        clearSessionOutBuffer(sess);
        sess.inputText = "";
        sess.outputText = "";
        return;
      }

      if (now - (sess.lastAudioOutAt || 0) > 1200) {
        sess.turnChunksSent = 0;
      }

      if (sess.resetCaptionsOnNext) {
        sess.resetCaptionsOnNext = false;
        sess.inputText = "";
        sess.outputText = "";
        sess.hasOutputTranscriptionInTurn = false;
        sess.suppressCurrentTurn = false;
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

      // 🛑 DUPLICATE TURN GUARD:
      // Suppress identical repeated translation within 5s when triggered by brief/residual speech
      const curOutNorm = normalizeForDedup(sess.outputText);
      if (
        curOutNorm &&
        curOutNorm.length >= 3 &&
        curOutNorm === sess.lastCompletedOutputNorm &&
        now - (sess.lastCompletedAt || 0) < DUPLICATE_WINDOW_MS &&
        sess.realSpeechFramesInTurn < 6
      ) {
        sess.suppressCurrentTurn = true;
        clearSessionOutBuffer(sess);
      }

      const isTurnComplete = Boolean(sc.turnComplete || sc.turn_complete);
      const isGenComplete = Boolean(
        sc.generationComplete || sc.generation_complete
      );

      if (
        !sess.suppressCurrentTurn &&
        hasNewText &&
        sendSubtitles &&
        (sess.outputText || sess.inputText)
      ) {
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
          targetLang,
          isFinal: isTurnComplete || isGenComplete,
          timestamp: now,
        });
      }

      if (isTurnComplete || isGenComplete) {
        if (!sess.suppressCurrentTurn && sendAudio && sess.outPcmBytes > 0) {
          flushSessionAudioToClient(roomId, listener, sess, true);
        }
        if (isTurnComplete) {
          if (!sess.suppressCurrentTurn) {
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

          // Close gate unless speaker is actively speaking right now
          const speakerStillTalking = now - (sess.lastRealSpeechAt || 0) < 650;
          sess.awaitingResponse = speakerStillTalking;
          if (!speakerStillTalking) {
            sess.lastRealSpeechAt = 0;
          }
          sess.realSpeechFramesInTurn = 0;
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
    if (sess.silenceClockTimer) {
      clearInterval(sess.silenceClockTimer);
      sess.silenceClockTimer = null;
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

function sendPcmToGemini(sess, pcmBase64, isRealSpeech = true) {
  if (!sess || sess.closed || !pcmBase64) return;
  if (sess.ws && sess.ws.readyState === WebSocket.OPEN && sess.isSetupComplete) {
    try {
      const now = Date.now();
      sess.lastInputSentAt = now;
      if (isRealSpeech) {
        sess.lastRealSpeechAt = now;
        sess.awaitingResponse = true;
        sess.realSpeechFramesInTurn += 1;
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
  } else if (isRealSpeech && sess.pendingInputQueue.length < 15) {
    sess.pendingInputQueue.push(pcmBase64);
  }
}

function processSpeakerPcmFrame(roomId, room, speakerKey, speaker, frameBuf) {
  const evenLen = frameBuf.length - (frameBuf.length % 2);
  if (evenLen < 4) return;
  const cleanBuf =
    evenLen === frameBuf.length ? frameBuf : frameBuf.subarray(0, evenLen);
  const frameB64 = cleanBuf.toString("base64");
  const rms = calculatePcmBufferRms(cleanBuf);

  const forwardToListeners = (b64, isRealSpeech) => {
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
      if (sess) sendPcmToGemini(sess, b64, isRealSpeech);
    }
  };

  const triggerThreshold = Math.min(
    MAX_ADAPTIVE_THRESHOLD,
    Math.max(MIN_SPEECH_RMS, (speaker.noiseFloor || 0.002) * 2.4)
  );

  if (rms >= triggerThreshold) {
    if (!speaker.isSpeaking) {
      if (!Array.isArray(speaker.preRollChunks)) speaker.preRollChunks = [];
      speaker.preRollChunks.push(frameB64);
      speaker.speechStreak = (speaker.speechStreak || 0) + 1;

      if (speaker.speechStreak >= TRIGGER_CONSECUTIVE_FRAMES) {
        speaker.isSpeaking = true;
        speaker.speechStreak = 0;
        speaker.hangoverLeft = HANGOVER_FRAMES;
        logTranslate(
          "SPEECH_START",
          `🎙️ Speech from ${speaker.email} (rms=${rms.toFixed(4)}, thr=${triggerThreshold.toFixed(4)})`
        );
        // Losslessly flush 200ms pre-roll + both trigger frames in exact chronological order
        const onsetFrames = speaker.preRollChunks.splice(
          0,
          speaker.preRollChunks.length
        );
        for (const f of onsetFrames) {
          forwardToListeners(f, true);
        }
      }
    } else {
      speaker.hangoverLeft = HANGOVER_FRAMES;
      forwardToListeners(frameB64, true);
    }
  } else if (speaker.isSpeaking) {
    if (speaker.hangoverLeft > 0) {
      speaker.hangoverLeft -= 1;
      forwardToListeners(frameB64, true);
    } else {
      // Smooth 1x real-time handoff to digital silence (100ms frame, NO double-bursting)
      speaker.isSpeaking = false;
      speaker.speechStreak = 0;
      forwardToListeners(SILENT_PCM_100MS_B64, false);
    }
  } else {
    speaker.speechStreak = 0;
    speaker.noiseFloor = Math.min(
      0.005,
      Math.max(0.0012, (speaker.noiseFloor || 0.002) * 0.94 + rms * 0.06)
    );
    if (!Array.isArray(speaker.preRollChunks)) speaker.preRollChunks = [];
    speaker.preRollChunks.push(frameB64);
    if (speaker.preRollChunks.length > 2) speaker.preRollChunks.shift(); // 200ms clean pre-roll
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
      noiseFloor: 0.002,
      preRollChunks: [],
      inPcmCarry: Buffer.alloc(0),
      speechStreak: 0,
      hangoverLeft: 0,
      isSpeaking: false,
    };

    participant.socketId = socket.id;
    participant.lastInSeqReceived = 0;
    participant.isClientPlayingAudio = false;
    participant.playbackEndEstimateMs = 0;
    participant.ignoreMicUntil = 0;
    participant.noiseFloor = 0.002;
    participant.isSpeaking = false;
    participant.speechStreak = 0;
    participant.hangoverLeft = 0;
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
      speaker.isSpeaking = false;
      speaker.speechStreak = 0;
      speaker.hangoverLeft = 0;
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

    const now = Date.now();
    if (
      payload?.pcmBase64 === "SILENCE" ||
      speaker.isClientPlayingAudio ||
      now < (speaker.ignoreMicUntil || 0)
    ) {
      speaker.preRollChunks = [];
      speaker.inPcmCarry = Buffer.alloc(0);
      speaker.isSpeaking = false;
      speaker.speechStreak = 0;
      speaker.hangoverLeft = 0;
      return;
    }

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
    mode: "clean_gated_exact100ms_pcm24k",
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
    `🚀 GeminiTranslateServer (${PRIMARY_LIVE_MODEL} • clean gated exact-100ms PCM24k) on 0.0.0.0:${PORT}`
  );
});