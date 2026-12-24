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

app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (_req, res) => {
  res.json({ app: 'ngpistrangerchat', status: 'ok', online: io.engine.clientsCount });
});

const waitingQueue = [];
const pairs = new Map();
const socketRoom = new Map();
const roomHistory = new Map();
const roomMeta = new Map();
const reportedRooms = new Set();

const URL_REGEX = /(https?:\/\/|www\.)\S+|\b[a-z0-9-]+\.(com|net|org|bd|xyz|io|me|info|tk|top|site|link|gg|ly|app|live)\b/i;
const BD_PHONE_REGEX = /(?:\+?88)?01[3-9]\d{7,9}/;
const REPLY_HEADER_REGEX = /^([↩↪]「[^\n」]{1,150}」\s*)([\s\S]*)$/;
const MAX_DIGITS = 6;
const ALLOWED_REACTIONS = ['❤️', '😂', '😮', '😢', '😡', '👍'];
const ALLOWED_REACTION_SET = new Set(ALLOWED_REACTIONS);

// This or That (Secret Mutual Reveal) — Campus Life (8) + Deep Mood (8)
// cat values: 'campus' | 'mood' — pore icchamoto add/remove korte parbi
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

function removeFromQueue(socketId) {
  const idx = waitingQueue.findIndex((s) => s.id === socketId);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function leaveCurrentChat(socket, notifyPartner = true) {
  removeFromQueue(socket.id);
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
    if (!partner || !partner.connected || partner.id === socket.id || pairs.has(partner.id)) {
      continue;
    }

    const roomId = crypto.randomBytes(8).toString('hex');
    pairs.set(socket.id, partner);
    pairs.set(partner.id, socket);
    socketRoom.set(socket.id, roomId);
    socketRoom.set(partner.id, roomId);
    roomHistory.set(roomId, []);
    roomMeta.set(roomId, {
      nextId: 1,
      nextGameId: 1,
      lastSentId: new Map(),
      seenUpTo: new Map(),
      reactions: new Map(),
      games: new Map(),
      activeGameId: null,
      usedGameIdx: new Set(),
      lastGameStartAt: 0
    });

    socket.emit('matched');
    partner.emit('matched');
    return;
  }

  waitingQueue.push(socket);
  socket.emit('searching');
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
    const roomId = socketRoom.get(socket.id);
    if (!partner || !partner.connected || !roomId) return;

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
    partner.emit('message', { id: msgId, text });
  });

  socket.on('tot_start', (payload) => {
    const partner = pairs.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!partner || !partner.connected || !roomId) return;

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
    const roomId = socketRoom.get(socket.id);
    if (!partner || !partner.connected || !roomId) return;

    const meta = roomMeta.get(roomId);
    if (!meta) return;

    const gameId = Number(payload.gameId);
    const choice = payload.choice === 'a' || payload.choice === 'b' ? payload.choice : null;
    if (!Number.isInteger(gameId) || gameId < 1 || !choice) return;

    const game = meta.games.get(gameId);
    if (!game || game.revealed) return;
    if (game.picks.has(socket.id)) return;

    game.picks.set(socket.id, choice);
    const partnerChoice = game.picks.get(partner.id) || null;

    if (!partnerChoice) {
      socket.emit('tot_update', { gameId, status: 'waiting', myPick: choice });
      partner.emit('tot_update', { gameId, status: 'partner_picked' });
      return;
    }

    game.revealed = true;
    const matched = choice === partnerChoice;

    const history = roomHistory.get(roomId);
    if (history) {
      history.push({
        from: 'system',
        text: `[This or That - ${game.category}] ${game.q} (${game[choice]} / ${game[partnerChoice]})`,
        time: new Date().toISOString()
      });
      if (history.length > 50) history.shift();
    }

    socket.emit('tot_reveal', {
      gameId,
      myPick: choice,
      partnerPick: partnerChoice,
      matched
    });
    partner.emit('tot_reveal', {
      gameId,
      myPick: partnerChoice,
      partnerPick: choice,
      matched
    });
  });

  socket.on('react', (payload) => {
    if (!payload || typeof payload !== 'object') return;
    const partner = pairs.get(socket.id);
    const roomId = socketRoom.get(socket.id);
    if (!partner || !partner.connected || !roomId) return;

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

    const myEmoji = bySocket[socket.id] || null;
    const partnerEmoji = bySocket[partner.id] || null;

    if (!myEmoji && !partnerEmoji) {
      meta.reactions.delete(msgId);
    }

    socket.emit('message_reaction', { id: msgId, mine: myEmoji, theirs: partnerEmoji });
    partner.emit('message_reaction', { id: msgId, mine: partnerEmoji, theirs: myEmoji });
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
  console.log(`ngpistrangerchat running on port ${PORT}`);
});
