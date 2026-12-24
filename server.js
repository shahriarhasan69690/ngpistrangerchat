const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 1e4
});

const GEMINI_API_KEY = (process.env.GEMINI_API_KEY || '').trim();
const GEMINI_MODEL = (process.env.GEMINI_MODEL || '').trim();
const GROQ_API_KEY = (process.env.GROQ_API_KEY || '').trim();
const GROQ_MODEL = (process.env.GROQ_MODEL || '').trim();
const AI_WAIT_MS = Math.max(3, Number(process.env.AI_WAIT_SECONDS) || 10) * 1000;
const AI_MAX_REPLIES = Math.max(1, Number(process.env.AI_MAX_REPLIES) || 25);
const AI_BOT_ID = 'AI_BOT';

function isAiConfigured() {
  return Boolean((GEMINI_API_KEY && GEMINI_MODEL) || (GROQ_API_KEY && GROQ_MODEL));
}

const AI_SYSTEM_PROMPT = [
  'You are chatting casually 1-on-1 with a college student in Bangladesh inside NpiStrangers.',
  'Reply naturally in 1 to 2 short, friendly sentences like a real chat message—never write essays, lists, or bullet points.',
  'Match the user language: if they write Banglish (Bengali in English letters), reply in natural casual Banglish; if they write Bangla script, reply in Bangla; if English, reply in English.',
  'Keep the vibe relaxed, funny, and friendly (campus, food, chai/coffee, cricket/football, exams, movies, late-night talk).',
  'Do not ask for or share phone numbers, links, passwords, addresses, or real personal details.',
  'If asked directly whether you are an AI, answer honestly and casually that you are the AI Friend keeping them company until someone else joins.'
].join(' ');

app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (_req, res) => {
  res.json({
    app: 'ngpistrangerchat',
    status: 'ok',
    online: io.engine.clientsCount,
    ai: isAiConfigured()
  });
});

const waitingQueue = [];
const queueTimers = new Map();
const pairs = new Map();
const socketRoom = new Map();
const roomHistory = new Map();
const roomMeta = new Map();
const reportedRooms = new Set();
const aiSessions = new Map();

const URL_REGEX = /(https?:\/\/|www\.)\S+|\b[a-z0-9-]+\.(com|net|org|bd|xyz|io|me|info|tk|top|site|link|gg|ly|app|live)\b/i;
const BD_PHONE_REGEX = /(?:\+?88)?01[3-9]\d{7,9}/;
const REPLY_HEADER_REGEX = /^([↩↪]「[^\n」]{1,150}」\s*)([\s\S]*)$/;
const MAX_DIGITS = 6;
const ALLOWED_REACTIONS = ['❤️', '😂', '😮', '😢', '😡', '👍'];
const ALLOWED_REACTION_SET = new Set(ALLOWED_REACTIONS);

// This or That (Secret Mutual Reveal) — Campus Life (8) + Deep Mood (8)
const THIS_OR_THAT_QUESTIONS = [
  // Campus Life
  { cat: 'campus', category: 'Campus Life', q: 'ক্লাসে বসার জায়গা:', a: 'ব্যাকবেঞ্চ', b: 'ফ্রন্টবেঞ্চ' },
  { cat: 'campus', category: 'Campus Life', q: 'সকাল ৮টার ক্লাস:', a: 'ক্লাসে যাব', b: 'ঘুম + বাংক' },
  { cat: 'campus', category: 'Campus Life', q: 'পরীক্ষার আগের রাত:', a: 'সারা রাত পড়া', b: 'আল্লাহ ভরসা' },
  { cat: 'campus', category: 'Campus Life', q: 'কোনটা বেশি ভয়ংকর:', a: 'ভাইভা', b: 'লিখিত পরীক্ষা' },
  { cat: 'campus', category: 'Campus Life', q: 'ফ্রি পিরিয়ডে:', a: 'টংয়ে চা-আড্ডা', b: 'রুমে ঘুম' },
  { cat: 'campus', category: 'Campus Life', q: 'খাওয়ার স্ট্রাগল:', a: 'মেসের মিল', b: 'হোটেলের ভাত' },
  { cat: 'campus', category: 'Campus Life', q: 'পড়া না পারলে:', a: 'সাইলেন্ট থাকা', b: 'ভুয়া অজুহাত' },
  { cat: 'campus', category: 'Campus Life', q: 'মেইন টার্গেট:', a: 'ভালো CGPA', b: 'মাস্তি ও মেমোরি' },

  // Deep Mood
  { cat: 'mood', category: 'Deep Mood', q: 'আড্ডার নেশা:', a: 'চা', b: 'কফি' },
  { cat: 'mood', category: 'Deep Mood', q: 'বিরিয়ানির যুদ্ধ:', a: 'কাচ্চি', b: 'তেহারি' },
  { cat: 'mood', category: 'Deep Mood', q: 'ঘুমের রুটিন:', a: 'রাত জাগা পেঁচা', b: 'আর্লি বার্ড' },
  { cat: 'mood', category: 'Deep Mood', q: 'সেরা আবহাওয়া:', a: 'বৃষ্টির দুপুর', b: 'শীতের রাত' },
  { cat: 'mood', category: 'Deep Mood', q: 'মুভি মুড:', a: 'হরর/থ্রিলার', b: 'কমেডি/রোমান্টিক' },
  { cat: 'mood', category: 'Deep Mood', q: 'খেলার টান:', a: 'ফুটবল', b: 'ক্রিকেট' },
  { cat: 'mood', category: 'Deep Mood', q: 'কোনটা বেশি দরকার:', a: 'প্রচুর টাকা', b: 'মনের শান্তি' },
  { cat: 'mood', category: 'Deep Mood', q: 'টাইম মেশিন পেলে:', a: 'অতীত বদলাব', b: 'ভবিষ্যৎ দেখব' }
];

// Ekhane nijer moto word/phrase add ba remove korte parbi (quote + comma diye)
const BANNED_EN_WORDS = [
  'sex', 'sexy', 'porn', 'xxx', 'nude', 'fuck', 'bitch',
  'bal', 'baler',
  'madarchud', 'madarchod',
  'bainchod', 'bainchud', 'banchod',
  'bokaxuda', 'bokachoda', 'bokacoda',
  'dhon',
  'xudani', 'chudani', 'cudani',
  'marmo tore', 'marmu tore',
  'gua marmu', 'gua marmo', 'guya marmu',
  'putki marmu', 'putki marmo'
];

const BANNED_BN_WORDS = [
  'সেক্স', 'বাল', 'বালের',
  'মাদারচোদ', 'মাদারচুদ',
  'বাইনচোদ', 'বাইনচুদ', 'বানচোদ',
  'বোকাসোদা', 'বোকাচোদা', 'বোকাচুদা',
  'ধন',
  'চুদানি', 'চোদানি',
  'মারমো তোরে', 'মারমু তোরে',
  'গুয়া মারমু', 'গুয়া মারমু',
  'পুটকি মারমু', 'পুটকি মারমো'
];

function escapeRegex(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function buildPattern(list) {
  return list
    .map((item) => escapeRegex(item.trim()).replace(/\s+/g, '\\s*'))
    .join('|');
}

function toEnglishDigits(str) {
  return str.replace(/[০-৯]/g, (d) => '০১২৩৪৫৬৭৮৯'.indexOf(d));
}

function hasTooManyDigits(str) {
  return (toEnglishDigits(str).match(/\d/g) || []).length > MAX_DIGITS;
}

function normalizeBn(str) {
  return String(str || '').replace(/\u09DF/g, '\u09AF\u09BC');
}

const BANNED_EN_REGEX = BANNED_EN_WORDS.length
  ? new RegExp(`\\b(?:${buildPattern(BANNED_EN_WORDS)})\\b`, 'i')
  : null;

const BANNED_BN_REGEX = BANNED_BN_WORDS.length
  ? new RegExp(`(?:^|[^\\u0980-\\u09FF])(?:${buildPattern(BANNED_BN_WORDS.map(normalizeBn))})(?=$|[^\\u0980-\\u09FF])`)
  : null;

function containsBadWord(text) {
  const clean = normalizeBn(text).replace(/[\u200B-\u200D\uFEFF]/g, '');
  const spaced = clean.replace(/[._\-*]+/g, ' ').replace(/\s+/g, ' ');
  const compact = clean.replace(/[._\-*]+/g, '').replace(/\s+/g, ' ');

  if (BANNED_EN_REGEX && (BANNED_EN_REGEX.test(spaced) || BANNED_EN_REGEX.test(compact))) {
    return true;
  }
  if (BANNED_BN_REGEX && (BANNED_BN_REGEX.test(spaced) || BANNED_BN_REGEX.test(compact))) {
    return true;
  }
  return false;
}

function containsBlockedContent(text) {
  if (URL_REGEX.test(text)) {
    return 'Sending links is not allowed for safety.';
  }

  const digitsOnly = toEnglishDigits(text).replace(/[\s\-().,_]/g, '');
  if (BD_PHONE_REGEX.test(digitsOnly)) {
    return 'Sending phone numbers is not allowed for safety.';
  }

  const replyMatch = text.match(REPLY_HEADER_REGEX);
  const replyHeader = replyMatch ? replyMatch[1] : '';
  const bodyText = replyMatch ? replyMatch[2] : text;
  if (hasTooManyDigits(bodyText) || (replyHeader && hasTooManyDigits(replyHeader))) {
    return `You cannot send more than ${MAX_DIGITS} digits in one message.`;
  }

  if (containsBadWord(text)) {
    return 'Warning: Inappropriate language is not allowed.';
  }
  return null;
}

function createRoomMeta() {
  return {
    nextId: 1,
    nextGameId: 1,
    lastSentId: new Map(),
    seenUpTo: new Map(),
    reactions: new Map(),
    games: new Map(),
    activeGameId: null,
    usedGameIdx: new Set(),
    lastGameStartAt: 0
  };
}

function clearQueueTimer(socketId) {
  const timer = queueTimers.get(socketId);
  if (timer) {
    clearTimeout(timer);
    queueTimers.delete(socketId);
  }
}

function removeFromQueue(socketId) {
  clearQueueTimer(socketId);
  const idx = waitingQueue.findIndex((s) => s.id === socketId);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function scheduleAiTimer(session, fn, delayMs) {
  const timer = setTimeout(() => {
    session.pendingTimers.delete(timer);
    fn();
  }, delayMs);
  session.pendingTimers.add(timer);
  return timer;
}

function clearAiSession(socketId) {
  const session = aiSessions.get(socketId);
  if (!session) return;
  if (session.debounceTimer) {
    clearTimeout(session.debounceTimer);
    session.debounceTimer = null;
  }
  for (const timer of session.pendingTimers) {
    clearTimeout(timer);
  }
  session.pendingTimers.clear();
  aiSessions.delete(socketId);
}

function isSessionLive(socket, session) {
  return Boolean(socket.connected && aiSessions.get(socket.id) === session);
}

function normalizeAiHistory(rawHistory) {
  const merged = [];
  for (const item of rawHistory) {
    if (!item || typeof item.text !== 'string' || !item.text.trim()) continue;
    const role = item.role === 'assistant' ? 'assistant' : 'user';
    const text = item.text.trim();
    if (merged.length > 0 && merged[merged.length - 1].role === role) {
      merged[merged.length - 1].text += `\n${text}`;
    } else {
      merged.push({ role, text });
    }
  }
  while (merged.length > 0 && merged[0].role !== 'user') {
    merged.shift();
  }
  return merged.slice(-14);
}

async function fetchWithTimeout(url, options, timeoutMs = 12000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

async function callGemini(messages) {
  if (!GEMINI_API_KEY || !GEMINI_MODEL) return null;
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(GEMINI_MODEL)}:generateContent`;
  try {
    const res = await fetchWithTimeout(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-goog-api-key': GEMINI_API_KEY
      },
      body: JSON.stringify({
        system_instruction: { parts: [{ text: AI_SYSTEM_PROMPT }] },
        contents: messages.map((m) => ({
          role: m.role === 'assistant' ? 'model' : 'user',
          parts: [{ text: m.text }]
        })),
        generationConfig: {
          temperature: 0.9,
          maxOutputTokens: 300
        }
      })
    });

    if (!res.ok) {
      const errBody = await res.text().catch(() => '');
      console.error(`[Gemini error] ${res.status}:`, errBody.slice(0, 220));
      return null;
    }

    const data = await res.json();
    const parts = data?.candidates?.[0]?.content?.parts || [];
    const text = parts
      .filter((p) => !p.thought && typeof p.text === 'string')
      .map((p) => p.text)
      .join('')
      .trim();
    return text || null;
  } catch (err) {
    console.error('[Gemini exception]:', err.message);
    return null;
  }
}

async function callGroq(messages) {
  if (!GROQ_API_KEY || !GROQ_MODEL) return null;
  try {
    const res = await fetchWithTimeout('https://api.groq.com/openai/v1/chat/completions', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${GROQ_API_KEY}`
      },
      body: JSON.stringify({
        model: GROQ_MODEL,
        messages: [
          { role: 'system', content: AI_SYSTEM_PROMPT },
          ...messages.map((m) => ({ role: m.role, content: m.text }))
        ],
        temperature: 0.9,
        max_tokens: 200
      })
    });

    if (!res.ok) {
      const errBody = await res.text().catch(() => '');
      console.error(`[Groq error] ${res.status}:`, errBody.slice(0, 220));
      return null;
    }

    const data = await res.json();
    const text = data?.choices?.[0]?.message?.content;
    return typeof text === 'string' && text.trim() ? text.trim() : null;
  } catch (err) {
    console.error('[Groq exception]:', err.message);
    return null;
  }
}

async function generateAiReply(rawHistory) {
  const messages = normalizeAiHistory(rawHistory);
  if (messages.length === 0) return null;

  const reply = (await callGemini(messages)) || (await callGroq(messages));
  if (!reply) return null;
  return reply.replace(/\r/g, '').trim().slice(0, 480);
}

function queueAiReply(socket, session, delayMs = 900) {
  if (!isSessionLive(socket, session)) return;
  if (session.debounceTimer) {
    clearTimeout(session.debounceTimer);
  }
  session.debounceTimer = setTimeout(async () => {
    session.debounceTimer = null;
    if (!isSessionLive(socket, session)) return;

    if (session.busy) {
      session.pendingFollowUp = true;
      return;
    }

    if (session.replyCount >= AI_MAX_REPLIES) {
      if (!session.limitNoticed) {
        session.limitNoticed = true;
        socket.emit('system_notice', 'AI chat limit reached for this round. Tap Next to start fresh!');
      }
      return;
    }

    session.busy = true;
    const startedAt = Date.now();
    socket.emit('typing', true);

    let reply = null;
    try {
      reply = await generateAiReply(session.history);
    } catch (err) {
      console.error('[AI handler error]:', err.message);
    }

    if (!isSessionLive(socket, session)) return;

    const targetDelay = Math.min(2600, 650 + (reply ? reply.length * 16 : 350));
    const waitMs = Math.max(0, targetDelay - (Date.now() - startedAt));

    scheduleAiTimer(session, () => {
      if (!isSessionLive(socket, session)) return;
      socket.emit('typing', false);

      if (!reply) {
        session.busy = false;
        session.pendingFollowUp = false;
        socket.emit('system_notice', 'AI is a bit busy right now, try again in a few seconds.');
        return;
      }

      session.history.push({ role: 'assistant', text: reply });
      if (session.history.length > 20) session.history.shift();
      session.replyCount += 1;

      const meta = roomMeta.get(session.roomId);
      const aiMsgId = meta ? meta.nextId++ : 0;
      if (meta) meta.lastSentId.set(AI_BOT_ID, aiMsgId);

      const history = roomHistory.get(session.roomId);
      if (history) {
        history.push({ from: 'ai', text: reply, time: new Date().toISOString() });
        if (history.length > 50) history.shift();
      }

      socket.emit('message', { id: aiMsgId, text: reply });
      session.busy = false;

      if (session.pendingFollowUp) {
        session.pendingFollowUp = false;
        queueAiReply(socket, session, 900);
      }
    }, waitMs);
  }, delayMs);
}

function startAiChat(socket) {
  if (!isAiConfigured()) return;
  if (!socket.connected || pairs.has(socket.id) || aiSessions.has(socket.id)) return;
  if (!waitingQueue.some((s) => s.id === socket.id)) return;

  removeFromQueue(socket.id);
  const roomId = crypto.randomBytes(8).toString('hex');
  const session = {
    roomId,
    history: [],
    replyCount: 0,
    busy: false,
    pendingFollowUp: false,
    limitNoticed: false,
    debounceTimer: null,
    pendingTimers: new Set()
  };

  socketRoom.set(socket.id, roomId);
  roomHistory.set(roomId, []);
  roomMeta.set(roomId, createRoomMeta());
  aiSessions.set(socket.id, session);

  socket.emit('matched', { isAi: true });
}

function leaveCurrentChat(socket, notifyPartner = true) {
  removeFromQueue(socket.id);
  clearAiSession(socket.id);
  const partner = pairs.get(socket.id);
  const roomId = socketRoom.get(socket.id);

  if (partner) {
    pairs.delete(socket.id);
    pairs.delete(partner.id);
    socketRoom.delete(partner.id);
    if (notifyPartner && partner.connected) {
      partner.emit('partner_left');
    }
  }
  socketRoom.delete(socket.id);

  if (roomId) {
    roomHistory.delete(roomId);
    roomMeta.delete(roomId);
    for (const key of reportedRooms) {
      if (key.startsWith(roomId + ':')) reportedRooms.delete(key);
    }
  }
}

function tryMatch(socket) {
  removeFromQueue(socket.id);

  while (waitingQueue.length > 0) {
    const partner = waitingQueue.shift();
    if (!partner) continue;
    clearQueueTimer(partner.id);
    if (!partner.connected || partner.id === socket.id || pairs.has(partner.id) || aiSessions.has(partner.id)) {
      continue;
    }

    const roomId = crypto.randomBytes(8).toString('hex');
    pairs.set(socket.id, partner);
    pairs.set(partner.id, socket);
    socketRoom.set(socket.id, roomId);
    socketRoom.set(partner.id, roomId);
    roomHistory.set(roomId, []);
    roomMeta.set(roomId, createRoomMeta());

    socket.emit('matched', { isAi: false });
    partner.emit('matched', { isAi: false });
    return;
  }

  waitingQueue.push(socket);
  socket.emit('searching');

  if (isAiConfigured()) {
    const timer = setTimeout(() => {
      queueTimers.delete(socket.id);
      startAiChat(socket);
    }, AI_WAIT_MS);
    queueTimers.set(socket.id, timer);
  }
}

function emitTotReveal(roomId, game, socketA, choiceA, socketBOrNull, choiceB) {
  game.revealed = true;
  const matched = choiceA === choiceB;

  const history = roomHistory.get(roomId);
  if (history) {
    history.push({
      from: 'system',
      text: `[This or That - ${game.category}] ${game.q} (${game[choiceA]} / ${game[choiceB]})`,
      time: new Date().toISOString()
    });
    if (history.length > 50) history.shift();
  }

  socketA.emit('tot_reveal', {
    gameId: game.id,
    myPick: choiceA,
    partnerPick: choiceB,
    matched
  });
  if (socketBOrNull && socketBOrNull.connected) {
    socketBOrNull.emit('tot_reveal', {
      gameId: game.id,
      myPick: choiceB,
      partnerPick: choiceA,
      matched
    });
  }
}

function scheduleAiTotPick(socket, aiSession, game) {
  if (game.aiPickScheduled) return;
  game.aiPickScheduled = true;

  const delay = 1800 + Math.floor(Math.random() * 1800);
  scheduleAiTimer(aiSession, () => {
    if (!isSessionLive(socket, aiSession)) return;
    if (game.revealed || game.picks.has(AI_BOT_ID)) return;

    const aiChoice = Math.random() < 0.5 ? 'a' : 'b';
    game.picks.set(AI_BOT_ID, aiChoice);
    const userChoice = game.picks.get(socket.id) || null;

    if (!userChoice) {
      socket.emit('tot_update', { gameId: game.id, status: 'partner_picked' });
      return;
    }

    emitTotReveal(aiSession.roomId, game, socket, userChoice, null, aiChoice);
  }, delay);
}

function broadcastOnline() {
  io.emit('online_count', io.engine.clientsCount);
}

async function sendReportToTelegram(reportText) {
  const token = process.env.TELEGRAM_BOT_TOKEN;
  const chatId = process.env.TELEGRAM_CHAT_ID;
  if (!token || !chatId) return;

  try {
    await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        chat_id: chatId,
        text: reportText.slice(0, 4000)
      })
    });
  } catch (err) {
    console.error('Telegram report failed:', err.message);
  }
}

io.on('connection', (socket) => {
  broadcastOnline();
  let msgTimestamps = [];
  let reactTimestamps = [];

  socket.on('find', () => {
    leaveCurrentChat(socket, true);
    tryMatch(socket);
  });

  socket.on('stop', () => {
    leaveCurrentChat(socket, true);
    socket.emit('stopped');
  });

  socket.on('message', (rawText) => {
    if (typeof rawText !== 'string') return;
    const text = rawText.trim().slice(0, 500);
    if (!text) return;

    const partner = pairs.get(socket.id);
    const aiSession = aiSessions.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!roomId || (!aiSession && (!partner || !partner.connected))) return;

    const now = Date.now();
    msgTimestamps = msgTimestamps.filter((t) => now - t < 1000);
    if (msgTimestamps.length >= 3) {
      socket.emit('system_notice', 'Please slow down (spam protection).');
      return;
    }
    msgTimestamps.push(now);

    const blockReason = containsBlockedContent(text);
    if (blockReason) {
      socket.emit('system_notice', blockReason);
      return;
    }

    const meta = roomMeta.get(roomId);
    const msgId = meta ? meta.nextId++ : 0;
    if (meta) {
      meta.lastSentId.set(socket.id, msgId);
    }

    const history = roomHistory.get(roomId);
    if (history) {
      history.push({ from: socket.id, text, time: new Date().toISOString() });
      if (history.length > 50) history.shift();
    }

    socket.emit('message_sent', { id: msgId, text });

    if (aiSession) {
      const replyMatch = text.match(REPLY_HEADER_REGEX);
      const cleanForAi = (replyMatch ? replyMatch[2] : text).trim();
      if (cleanForAi) {
        aiSession.history.push({ role: 'user', text: cleanForAi });
        if (aiSession.history.length > 20) aiSession.history.shift();
      }

      if (msgId >= 1) {
        scheduleAiTimer(aiSession, () => {
          if (!isSessionLive(socket, aiSession)) return;
          socket.emit('messages_seen', msgId);
        }, 650);
      }

      queueAiReply(socket, aiSession, 900);
      return;
    }

    partner.emit('message', { id: msgId, text });
  });

  socket.on('tot_start', (payload) => {
    const partner = pairs.get(socket.id);
    const aiSession = aiSessions.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!roomId || (!aiSession && (!partner || !partner.connected))) return;

    const meta = roomMeta.get(roomId);
    if (!meta || THIS_OR_THAT_QUESTIONS.length === 0) return;

    const now = Date.now();
    const currentGame = meta.activeGameId ? meta.games.get(meta.activeGameId) : null;
    if (currentGame && !currentGame.revealed && now - currentGame.createdAt < 8000) {
      socket.emit('system_notice', 'Finish the current question first (or wait a few seconds).');
      return;
    }
    if (now - meta.lastGameStartAt < 1200) return;

    const rawMode = payload && typeof payload === 'object' ? String(payload.mode || 'all') : 'all';
    const safeMode = rawMode === 'campus' || rawMode === 'mood' ? rawMode : 'all';

    const poolIndices = [];
    for (let i = 0; i < THIS_OR_THAT_QUESTIONS.length; i++) {
      if (safeMode === 'all' || THIS_OR_THAT_QUESTIONS[i].cat === safeMode) {
        poolIndices.push(i);
      }
    }
    if (poolIndices.length === 0) return;

    let available = poolIndices.filter((i) => !meta.usedGameIdx.has(i));
    if (available.length === 0) {
      poolIndices.forEach((i) => meta.usedGameIdx.delete(i));
      available = poolIndices;
    }

    const idx = available[Math.floor(Math.random() * available.length)];
    meta.usedGameIdx.add(idx);
    meta.lastGameStartAt = now;

    const tpl = THIS_OR_THAT_QUESTIONS[idx];
    const gameId = meta.nextGameId++;
    const game = {
      id: gameId,
      mode: safeMode,
      category: tpl.category,
      q: tpl.q,
      a: tpl.a,
      b: tpl.b,
      picks: new Map(),
      revealed: false,
      aiPickScheduled: false,
      createdAt: now
    };

    meta.games.set(gameId, game);
    meta.activeGameId = gameId;
    if (meta.games.size > 40) {
      const oldestKey = meta.games.keys().next().value;
      meta.games.delete(oldestKey);
    }

    socket.emit('tot_question', {
      gameId,
      mode: game.mode,
      category: game.category,
      q: game.q,
      a: game.a,
      b: game.b,
      startedBy: 'me'
    });

    if (aiSession) {
      scheduleAiTotPick(socket, aiSession, game);
      return;
    }

    partner.emit('tot_question', {
      gameId,
      mode: game.mode,
      category: game.category,
      q: game.q,
      a: game.a,
      b: game.b,
      startedBy: 'stranger'
    });
  });

  socket.on('tot_pick', (payload) => {
    if (!payload || typeof payload !== 'object') return;
    const partner = pairs.get(socket.id);
    const aiSession = aiSessions.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!roomId || (!aiSession && (!partner || !partner.connected))) return;

    const meta = roomMeta.get(roomId);
    if (!meta) return;

    const gameId = Number(payload.gameId);
    const choice = payload.choice === 'a' || payload.choice === 'b' ? payload.choice : null;
    if (!Number.isInteger(gameId) || gameId < 1 || !choice) return;

    const game = meta.games.get(gameId);
    if (!game || game.revealed) return;
    if (game.picks.has(socket.id)) return;

    game.picks.set(socket.id, choice);

    if (aiSession) {
      const aiChoice = game.picks.get(AI_BOT_ID) || null;
      if (!aiChoice) {
        socket.emit('tot_update', { gameId, status: 'waiting', myPick: choice });
        scheduleAiTotPick(socket, aiSession, game);
        return;
      }
      emitTotReveal(roomId, game, socket, choice, null, aiChoice);
      return;
    }

    const partnerChoice = game.picks.get(partner.id) || null;
    if (!partnerChoice) {
      socket.emit('tot_update', { gameId, status: 'waiting', myPick: choice });
      partner.emit('tot_update', { gameId, status: 'partner_picked' });
      return;
    }

    emitTotReveal(roomId, game, socket, choice, partner, partnerChoice);
  });

  socket.on('react', (payload) => {
    if (!payload || typeof payload !== 'object') return;
    const partner = pairs.get(socket.id);
    const aiSession = aiSessions.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!roomId || (!aiSession && (!partner || !partner.connected))) return;

    const meta = roomMeta.get(roomId);
    if (!meta) return;

    const msgId = Number(payload.id);
    if (!Number.isInteger(msgId) || msgId < 1 || msgId >= meta.nextId) return;

    const emoji = payload.emoji === null || payload.emoji === '' ? '' : String(payload.emoji);
    if (emoji && !ALLOWED_REACTION_SET.has(emoji)) return;

    const now = Date.now();
    reactTimestamps = reactTimestamps.filter((t) => now - t < 1000);
    if (reactTimestamps.length >= 8) return;
    reactTimestamps.push(now);

    let bySocket = meta.reactions.get(msgId);
    const prevMine = bySocket ? bySocket[socket.id] || null : null;
    if (!emoji && !prevMine) return;

    if (!bySocket) {
      bySocket = {};
      meta.reactions.set(msgId, bySocket);
      if (meta.reactions.size > 200) {
        const oldestKey = meta.reactions.keys().next().value;
        meta.reactions.delete(oldestKey);
      }
    }

    if (!emoji || prevMine === emoji) {
      delete bySocket[socket.id];
    } else {
      bySocket[socket.id] = emoji;
    }

    const otherId = aiSession ? AI_BOT_ID : partner.id;
    const myEmoji = bySocket[socket.id] || null;
    const partnerEmoji = bySocket[otherId] || null;

    if (!myEmoji && !partnerEmoji) {
      meta.reactions.delete(msgId);
    }

    socket.emit('message_reaction', { id: msgId, mine: myEmoji, theirs: partnerEmoji });
    if (!aiSession && partner && partner.connected) {
      partner.emit('message_reaction', { id: msgId, mine: partnerEmoji, theirs: myEmoji });
    }
  });

  socket.on('seen', (rawId) => {
    const partner = pairs.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!partner || !partner.connected || !roomId) return;

    const meta = roomMeta.get(roomId);
    if (!meta) return;

    const msgId = Number(rawId);
    const maxPartnerMsgId = meta.lastSentId.get(partner.id) || 0;
    if (!Number.isInteger(msgId) || msgId < 1 || maxPartnerMsgId < 1) return;

    const safeId = Math.min(msgId, maxPartnerMsgId);
    const prevSeen = meta.seenUpTo.get(socket.id) || 0;
    if (safeId <= prevSeen) return;

    meta.seenUpTo.set(socket.id, safeId);
    partner.emit('messages_seen', safeId);
  });

  socket.on('typing', (isTyping) => {
    const partner = pairs.get(socket.id);
    if (partner && partner.connected) {
      partner.emit('typing', Boolean(isTyping));
    }
  });

  socket.on('report', () => {
    const roomId = socketRoom.get(socket.id);
    if (!roomId) return;

    const guardKey = `${roomId}:${socket.id}`;
    if (reportedRooms.has(guardKey)) {
      socket.emit('system_notice', 'This chat has already been reported.');
      return;
    }
    reportedRooms.add(guardKey);

    const history = roomHistory.get(roomId) || [];
    const lines = history.map((m) => {
      if (m.from === 'system') return m.text;
      if (m.from === 'ai') return `[AI Friend] ${m.text}`;
      return `[${m.from === socket.id ? 'Reporter' : 'Stranger'}] ${m.text}`;
    });
    const reportText = `🚨 ngpistrangerchat Report (Room: ${roomId})\n\n${lines.join('\n') || '(No messages)'}`;

    console.log(reportText);
    sendReportToTelegram(reportText);
    socket.emit('system_notice', 'Report submitted and the chat has been ended.');
    leaveCurrentChat(socket, true);
    socket.emit('stopped');
  });

  socket.on('disconnect', () => {
    leaveCurrentChat(socket, true);
    setTimeout(broadcastOnline, 100);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`ngpistrangerchat running on port ${PORT} (AI ready: ${isAiConfigured()})`);
});
