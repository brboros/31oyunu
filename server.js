const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static('public'));

const rooms = new Map();
const RECONNECT_GRACE_MS = 90 * 1000;
const lastEmojiAt = new Map();
const ALLOWED_EMOJIS = new Set(['🥤', '🥔', '🧇', '🫧', '🍫']);
const VALID_MODES = new Set(['1-31', '31-61', '1-100-31']);
const VALID_STAKES = new Set(['Kola', 'Cips', 'Gofret', 'Soda', 'Çikolata']);

function rangeNumbers(start, end) {
  const arr = [];
  for (let i = start; i <= end; i++) arr.push(i);
  return arr;
}

function sampleRandomNumbers(min, max, count) {
  const pool = rangeNumbers(min, max);
  for (let i = pool.length - 1; i > 0; i--) {
    const j = crypto.randomInt(0, i + 1);
    [pool[i], pool[j]] = [pool[j], pool[i]];
  }
  return pool.slice(0, count);
}

function buildBoardNumbers(mode, poolSize = 31) {
  if (poolSize === 10) return rangeNumbers(1, 10);
  if (mode === '31-61') return rangeNumbers(31, 61);
  if (mode === '1-100-31') return sampleRandomNumbers(1, 100, 31);
  return rangeNumbers(1, 31);
}

function modeLabel(mode) {
  if (mode === '31-61') return '31–61';
  if (mode === '1-100-31') return '1–100 (Karışık 31)';
  return '1–31';
}

function normalizeStake(stake) {
  return VALID_STAKES.has(stake) ? stake : 'Kola';
}

function createRoom(code, hostId, maxPlayers = 15, gameMode = '1-31', stake = 'Kola') {
  const mode = VALID_MODES.has(gameMode) ? gameMode : '1-31';
  const boardNumbers = buildBoardNumbers(mode, 31);
  return {
    code,
    hostId,
    maxPlayers: Math.min(15, Math.max(2, Number(maxPlayers) || 15)),
    gameMode: mode,
    stake: normalizeStake(stake),
    phase: 'lobby', // 'lobby' | 'choose' | 'call' | 'done'
    poolSize: boardNumbers.length,
    boardNumbers,
    turnIndex: 0,
    calledNums: [],
    foundNums: [],
    clashNums: [],
    tieBreakUsed: false,
    players: [] // { id, token, socketId, name, active, connected, disconnectTimer, role, lobbySpectator, myNumber, safeCount, lossCount }
  };
}

function activePlayers(room) {
  return room.players.filter(p => p.active);
}

function publicRoomState(room) {
  const act = activePlayers(room);
  const currentTurnPlayer = act.length ? act[room.turnIndex % act.length] : null;
  return {
    code: room.code,
    hostId: room.hostId,
    maxPlayers: room.maxPlayers,
    gameMode: room.gameMode,
    modeLabel: modeLabel(room.gameMode),
    stake: room.stake,
    phase: room.phase,
    poolSize: room.poolSize,
    boardNumbers: room.boardNumbers,
    calledNums: room.calledNums,
    foundNums: room.foundNums,
    clashNums: room.clashNums,
    currentTurnPlayerId: currentTurnPlayer ? currentTurnPlayer.id : null,
    players: room.players.map(p => ({
      id: p.id,
      name: p.name,
      active: p.active,
      connected: p.connected,
      role: p.role,
      hasPicked: p.myNumber !== null,
      safeCount: p.safeCount || 0,
      lossCount: p.lossCount || 0
    }))
  };
}

function broadcastRoom(room, logMessage, eliminationEvent = null, loserEvent = null) {
  room.players.forEach(p => {
    if (!p.socketId || !p.connected) return;
    const sock = io.sockets.sockets.get(p.socketId);
    if (!sock) return;
    sock.emit('room_state', {
      room: publicRoomState(room),
      you: {
        id: p.id,
        token: p.token,
        name: p.name,
        active: p.active,
        role: p.role,
        myNumber: p.myNumber
      },
      log: logMessage || null,
      eliminationEvent,
      loserEvent
    });
  });
}

function clearDisconnectTimer(player) {
  if (player.disconnectTimer) {
    clearTimeout(player.disconnectTimer);
    player.disconnectTimer = null;
  }
}

function resetGameState(room, nextMode = null, nextStake = null) {
  if (nextMode && VALID_MODES.has(nextMode)) {
    room.gameMode = nextMode;
  }
  if (nextStake && VALID_STAKES.has(nextStake)) {
    room.stake = nextStake;
  }
  const boardNumbers = buildBoardNumbers(room.gameMode, 31);
  room.boardNumbers = boardNumbers;
  room.poolSize = boardNumbers.length;
  room.phase = 'choose';
  room.turnIndex = 0;
  room.calledNums = [];
  room.foundNums = [];
  room.clashNums = [];
  room.tieBreakUsed = false;

  room.players.forEach(p => {
    clearDisconnectTimer(p);
    const staysSpectator = Boolean(p.lobbySpectator);
    p.active = !staysSpectator;
    p.role = staysSpectator ? 'spectator' : 'active';
    p.myNumber = null;
    if (typeof p.safeCount !== 'number') p.safeCount = 0;
    if (typeof p.lossCount !== 'number') p.lossCount = 0;
  });
}

function closeRoom(roomCode, reason = 'Oda kurucusu tarafından kapatıldı.') {
  const room = rooms.get(roomCode);
  if (!room) return;

  io.to(roomCode).emit('stop_game_over_music');

  room.players.forEach(p => {
    clearDisconnectTimer(p);
    lastEmojiAt.delete(p.id);
    if (p.socketId) {
      const sock = io.sockets.sockets.get(p.socketId);
      if (sock) {
        sock.emit('room_closed', { code: roomCode, reason });
        sock.leave(roomCode);
      }
    }
  });

  rooms.delete(roomCode);
}

io.on('connection', (socket) => {
  let currentRoomCode = null;
  let playerId = null;

  socket.on('create_room', ({ name, maxPlayers, customCode, gameMode, stake, joinRole }) => {
    const code = String(customCode || '').trim();
    if (!/^\d{6}$/.test(code)) {
      return socket.emit('error_msg', 'Oda numarası tam 6 haneli ve sadece rakamlardan oluşmalıdır.');
    }
    if (rooms.has(code)) {
      return socket.emit('error_msg', 'Bu oda numarası zaten kullanımda. Başka bir 6 haneli numara girin.');
    }

    const isSpectator = joinRole === 'spectator';
    const room = createRoom(code, null, maxPlayers, gameMode, stake);
    playerId = crypto.randomUUID();
    const token = crypto.randomUUID();

    room.hostId = playerId;
    room.players.push({
      id: playerId,
      token,
      socketId: socket.id,
      name: (name || 'Oyuncu 1').trim().slice(0, 20),
      active: !isSpectator,
      connected: true,
      disconnectTimer: null,
      role: isSpectator ? 'spectator' : 'active',
      lobbySpectator: isSpectator,
      myNumber: null,
      safeCount: 0,
      lossCount: 0
    });

    rooms.set(code, room);
    currentRoomCode = code;
    socket.join(code);
    broadcastRoom(
      room,
      `${room.players[0].name} odayı ${isSpectator ? 'seyirci olarak ' : ''}kurdu (Oda: ${code}, Mod: ${modeLabel(room.gameMode)}, İddia: ${room.stake}).`
    );
  });

  socket.on('set_game_mode', ({ gameMode }) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.hostId !== playerId) {
      return socket.emit('error_msg', 'Modu yalnızca oda kurucusu değiştirebilir.');
    }
    if (!VALID_MODES.has(gameMode)) {
      return socket.emit('error_msg', 'Geçersiz oyun modu.');
    }
    if (room.phase !== 'lobby' && room.phase !== 'done') {
      return socket.emit('error_msg', 'Oyun devam ederken mod değiştirilemez.');
    }
    room.gameMode = gameMode;
    room.boardNumbers = buildBoardNumbers(gameMode, 31);
    room.poolSize = room.boardNumbers.length;
    broadcastRoom(room, `Oyun modu ${modeLabel(gameMode)} olarak güncellendi.`);
  });

  socket.on('set_stake', ({ stake }) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.hostId !== playerId) {
      return socket.emit('error_msg', 'İddiayı yalnızca oda kurucusu seçebilir.');
    }
    if (!VALID_STAKES.has(stake)) {
      return socket.emit('error_msg', 'Geçersiz iddia seçeneği.');
    }
    if (room.phase !== 'lobby' && room.phase !== 'done') {
      return socket.emit('error_msg', 'Oyun devam ederken iddia değiştirilemez.');
    }
    room.stake = stake;
    broadcastRoom(room, `Kaybedenin iddiası "${stake}" olarak belirlendi.`);
  });

  socket.on('join_room', ({ code, name, joinRole }) => {
    const cleanCode = String(code || '').trim();
    if (!/^\d{6}$/.test(cleanCode)) {
      return socket.emit('error_msg', 'Oda numarası 6 haneli rakam olmalıdır.');
    }

    const room = rooms.get(cleanCode);
    if (!room) return socket.emit('error_msg', 'Oda bulunamadı.');
    if (room.phase !== 'lobby') return socket.emit('error_msg', 'Oyun başladı, yeni kişi alınmıyor.');
    if (room.players.length >= room.maxPlayers) return socket.emit('error_msg', 'Oda dolu (maks. 15 kişi).');

    const isSpectator = joinRole === 'spectator';
    playerId = crypto.randomUUID();
    const token = crypto.randomUUID();
    const player = {
      id: playerId,
      token,
      socketId: socket.id,
      name: (name || `Oyuncu ${room.players.length + 1}`).trim().slice(0, 20),
      active: !isSpectator,
      connected: true,
      disconnectTimer: null,
      role: isSpectator ? 'spectator' : 'active',
      lobbySpectator: isSpectator,
      myNumber: null,
      safeCount: 0,
      lossCount: 0
    };

    room.players.push(player);
    currentRoomCode = cleanCode;
    socket.join(cleanCode);
    broadcastRoom(room, `${player.name} odaya ${isSpectator ? 'seyirci olarak ' : 'oyuncu olarak '}katıldı.`);
  });

  socket.on('toggle_lobby_role', () => {
    const room = rooms.get(currentRoomCode);
    if (!room) return;
    if (room.phase !== 'lobby') {
      return socket.emit('error_msg', 'Rol değişikliği yalnızca oyun başlamadan önce lobide yapılabilir.');
    }

    const me = room.players.find(p => p.id === playerId);
    if (!me) return;

    const nextSpectator = !me.lobbySpectator;
    me.lobbySpectator = nextSpectator;
    me.role = nextSpectator ? 'spectator' : 'active';
    me.active = !nextSpectator;
    me.myNumber = null;

    broadcastRoom(
      room,
      `${me.name} lobide rolünü ${nextSpectator ? 'Seyirci 👀' : 'Oyuncu 🎮'} olarak değiştirdi.`
    );
  });

  socket.on('rejoin_room', ({ code, token }) => {
    const cleanCode = String(code || '').trim();
    const room = rooms.get(cleanCode);
    if (!room) return socket.emit('rejoin_failed', 'Oda artık mevcut değil.');

    const player = room.players.find(p => p.token === token);
    if (!player) return socket.emit('rejoin_failed', 'Oyuncu oturumu bulunamadı.');

    clearDisconnectTimer(player);
    player.socketId = socket.id;
    player.connected = true;
    if (typeof player.safeCount !== 'number') player.safeCount = 0;
    if (typeof player.lossCount !== 'number') player.lossCount = 0;
    playerId = player.id;
    currentRoomCode = cleanCode;
    socket.join(cleanCode);

    broadcastRoom(room, `${player.name} yeniden bağlandı.`);
  });

  socket.on('start_game', ({ gameMode, stake } = {}) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.hostId !== playerId) return;

    if (stake && VALID_STAKES.has(stake)) room.stake = stake;
    if (gameMode && VALID_MODES.has(gameMode)) room.gameMode = gameMode;

    const participantCount = room.players.filter(p => !p.lobbySpectator).length;
    if (participantCount < 2) {
      return socket.emit('error_msg', 'Oyun için en az 2 oyuncu gerekli (seyirciler sayılmaz).');
    }

    resetGameState(room, room.gameMode, room.stake);
    io.to(room.code).emit('stop_game_over_music');
    broadcastRoom(room, `Oyun başladı (${modeLabel(room.gameMode)}, İddia: ${room.stake}). Oyuncular numarasını seçsin.`);
  });

  socket.on('restart_game', ({ gameMode, stake } = {}) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.hostId !== playerId) {
      return socket.emit('error_msg', 'Yeni oyunu yalnızca oda kurucusu başlatabilir.');
    }
    const connectedParticipants = room.players.filter(p => p.connected && !p.lobbySpectator).length;
    if (connectedParticipants < 2) {
      return socket.emit('error_msg', 'Yeni oyun için en az 2 bağlı oyuncu gerekli.');
    }

    resetGameState(room, gameMode, stake);
    io.to(room.code).emit('stop_game_over_music');
    broadcastRoom(room, `Yeni oyun başladı (${modeLabel(room.gameMode)}, İddia: ${room.stake})! Skorlar korundu.`);
  });

  socket.on('close_room', () => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.hostId !== playerId) {
      return socket.emit('error_msg', 'Odayı yalnızca oda kurucusu kapatabilir.');
    }
    const codeToClose = room.code;
    currentRoomCode = null;
    playerId = null;
    closeRoom(codeToClose, 'Oda kurucusu odayı kapattı.');
  });

  socket.on('kick_player', ({ targetPlayerId }) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.hostId !== playerId) {
      return socket.emit('error_msg', 'Oyuncu atma yetkisi yalnızca oda kurucusundadır.');
    }
    if (!targetPlayerId || targetPlayerId === playerId) {
      return socket.emit('error_msg', 'Kendini odadan atamazsın.');
    }

    const idx = room.players.findIndex(p => p.id === targetPlayerId);
    if (idx === -1) {
      return socket.emit('error_msg', 'Oyuncu odada bulunamadı.');
    }

    const target = room.players[idx];
    clearDisconnectTimer(target);
    lastEmojiAt.delete(target.id);

    if (target.socketId) {
      const targetSock = io.sockets.sockets.get(target.socketId);
      if (targetSock) {
        targetSock.emit('stop_game_over_music');
        targetSock.emit('kicked_from_room', {
          code: room.code,
          reason: 'Oda kurucusu seni odadan çıkardı.'
        });
        targetSock.leave(room.code);
      }
    }

    room.players.splice(idx, 1);

    const remaining = activePlayers(room);
    let loserEvent = null;

    if (room.phase === 'call' && remaining.length === 1) {
      remaining[0].active = false;
      remaining[0].role = 'loser';
      remaining[0].lossCount = (remaining[0].lossCount || 0) + 1;
      room.phase = 'done';
      loserEvent = {
        loserId: remaining[0].id,
        loserName: remaining[0].name,
        stake: room.stake,
        poolSize: room.poolSize,
        at: Date.now()
      };
      broadcastRoom(
        room,
        `${target.name} odadan atıldı. Sonda kalan ${remaining[0].name} kaybetti! İddia: ${room.stake}.`,
        null,
        loserEvent
      );
      return;
    }

    if (room.phase === 'choose' && remaining.length >= 2 && remaining.every(p => p.myNumber !== null)) {
      room.phase = 'call';
      room.turnIndex = 0;
    } else if (remaining.length > 0) {
      room.turnIndex = room.turnIndex % remaining.length;
    } else {
      room.turnIndex = 0;
    }

    broadcastRoom(room, `${target.name} oda kurucusu tarafından odadan atıldı.`);
  });

  socket.on('pick_my_number', ({ num }) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.phase !== 'choose') return;
    const n = Number(num);
    if (!Number.isInteger(n) || !room.boardNumbers.includes(n)) return;

    const me = room.players.find(p => p.id === playerId);
    if (!me || !me.active || me.role === 'spectator') return;

    if (me.myNumber !== null) {
      return socket.emit('error_msg', 'Seçtiğin numara kilitlendi; oyun sonuçlanana kadar değiştiremezsin.');
    }

    me.myNumber = n;
    const act = activePlayers(room);
    if (act.every(p => p.myNumber !== null)) {
      room.phase = 'call';
      room.turnIndex = 0;
      broadcastRoom(room, 'Herkes numarasını seçti. Açık numara bulma aşaması başladı!');
    } else {
      broadcastRoom(room, `${me.name} kişisel numarasını belirledi.`);
    }
  });

  socket.on('call_number', ({ num }) => {
    const room = rooms.get(currentRoomCode);
    if (!room || room.phase !== 'call') return;
    const n = Number(num);
    if (!Number.isInteger(n) || !room.boardNumbers.includes(n)) return;

    const act = activePlayers(room);
    const caller = act[room.turnIndex % act.length];
    if (!caller || caller.id !== playerId) {
      return socket.emit('error_msg', 'Şu an işaretleme sırası sende değil.');
    }
    if (caller.myNumber === n) {
      return socket.emit('error_msg', 'Kendi seçtiğin numarayı işaretleyemezsin.');
    }
    if (room.calledNums.includes(n) || room.foundNums.includes(n) || room.clashNums.includes(n)) {
      return socket.emit('error_msg', 'Bu numara zaten işaretlendi.');
    }

    const owners = act.filter(p => p.myNumber === n);
    let msg = '';
    let eliminationEvent = null;
    let loserEvent = null;

    if (owners.length === 0) {
      room.calledNums.push(n);
      msg = `${caller.name}, #${n} işaretledi (kimseye ait değil).`;
    } else if (owners.length === 1) {
      room.foundNums.push(n);
      owners[0].active = false;
      owners[0].role = 'safe';
      owners[0].safeCount = (owners[0].safeCount || 0) + 1;
      eliminationEvent = {
        type: 'found',
        number: n,
        playerIds: [owners[0].id],
        names: [owners[0].name],
        at: Date.now()
      };
      msg = `BULUNDU! ${caller.name}, #${n} işaretledi. ${owners[0].name} kurtuldu ve seyirciye geçti.`;
    } else {
      room.clashNums.push(n);
      owners.forEach(p => {
        p.active = false;
        p.role = 'safe';
        p.safeCount = (p.safeCount || 0) + 1;
      });
      eliminationEvent = {
        type: 'clash',
        number: n,
        playerIds: owners.map(p => p.id),
        names: owners.map(p => p.name),
        at: Date.now()
      };
      msg = `ÇAKIŞMA (#${n})! ${owners.map(p => p.name).join(', ')} kurtulup oyundan çıktı.`;
    }

    const remaining = activePlayers(room);
    if (remaining.length === 1) {
      remaining[0].active = false;
      remaining[0].role = 'loser';
      remaining[0].lossCount = (remaining[0].lossCount || 0) + 1;
      room.phase = 'done';
      loserEvent = {
        loserId: remaining[0].id,
        loserName: remaining[0].name,
        stake: room.stake,
        poolSize: room.poolSize,
        at: Date.now()
      };
      msg += ` OYUN BİTTİ! Sonda kalan ${remaining[0].name} kaybetti! İddia: ${room.stake}.`;
    } else if (remaining.length === 0) {
      room.phase = 'done';
      msg += ' Aktif oyuncu kalmadı.';
    } else if (remaining.length > 1 && remaining.every(p => p.myNumber === remaining[0].myNumber)) {
      room.boardNumbers = rangeNumbers(1, 10);
      room.poolSize = room.boardNumbers.length;
      room.tieBreakUsed = true;
      room.phase = 'choose';
      room.turnIndex = 0;
      room.calledNums = [];
      room.foundNums = [];
      room.clashNums = [];
      remaining.forEach(p => { p.myNumber = null; });
      msg += ` Sona kalan ${remaining.length} kişi aynı numarada! 1–10 ile ikinci oyun başladı.`;
    } else {
      room.turnIndex = (room.turnIndex + 1) % remaining.length;
    }

    broadcastRoom(room, msg, eliminationEvent, loserEvent);
  });

  socket.on('send_emoji', ({ emoji }) => {
    if (!currentRoomCode || !playerId) return;
    if (!ALLOWED_EMOJIS.has(emoji)) return;

    const room = rooms.get(currentRoomCode);
    if (!room) return;

    const sender = room.players.find(p => p.id === playerId);
    if (!sender || !sender.connected) return;

    const now = Date.now();
    const prev = lastEmojiAt.get(playerId) || 0;
    if (now - prev < 1500) return;
    lastEmojiAt.set(playerId, now);

    io.to(currentRoomCode).emit('emoji_reaction', {
      id: crypto.randomUUID(),
      playerId: sender.id,
      senderName: sender.name,
      emoji,
      at: now
    });
  });

  socket.on('disconnect', () => {
    const room = rooms.get(currentRoomCode);
    if (!room) return;
    const p = room.players.find(pl => pl.id === playerId);
    if (!p) return;

    p.connected = false;
    clearDisconnectTimer(p);

    if (room.players.every(pl => !pl.connected)) {
      rooms.delete(room.code);
      return;
    }

    broadcastRoom(room, `${p.name} bağlantıyı kaybetti (90 sn içinde dönerse numarası korunur).`);

    p.disconnectTimer = setTimeout(() => {
      if (!rooms.has(room.code) || p.connected) return;
      p.active = false;
      p.role = 'spectator';

      if (room.hostId === p.id) {
        const nextHost = room.players.find(pl => pl.connected);
        if (nextHost) {
          room.hostId = nextHost.id;
        }
      }

      const remaining = activePlayers(room);
      let loserEvent = null;
      if (room.phase === 'call' && remaining.length === 1) {
        remaining[0].active = false;
        remaining[0].role = 'loser';
        remaining[0].lossCount = (remaining[0].lossCount || 0) + 1;
        room.phase = 'done';
        loserEvent = {
          loserId: remaining[0].id,
          loserName: remaining[0].name,
          stake: room.stake,
          poolSize: room.poolSize,
          at: Date.now()
        };
        broadcastRoom(room, `${p.name} geri dönmedi. Sonda kalan ${remaining[0].name} kaybetti! İddia: ${room.stake}.`, null, loserEvent);
      } else {
        if (remaining.length > 0) {
          room.turnIndex = room.turnIndex % remaining.length;
        }
        broadcastRoom(room, `${p.name} süre dolduğu için seyirciye alındı.`);
      }
    }, RECONNECT_GRACE_MS);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Sunucu çalışıyor: http://localhost:${PORT}`));
