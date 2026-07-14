/**
 * Self-hosted Live Streaming Server
 * - No third-party APIs (no Zoom / Google / etc.)
 * - Plain Node.js HTTP static server + WebSocket signaling for WebRTC
 * - Supports MULTIPLE independent meetings at once, each with its own
 *   unique meeting code. A student can only join the meeting whose
 *   code they were given by the host.
 *
 * Run:
 *   npm install
 *   node server.js
 * Then share:  http://<your-server-ip-or-domain>:PORT/
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

// ===== SECURITY: Host password (only people who know this can become a host / create a meeting) =====
const HOST_SECRET_CODE = 'TTnn10@&host';

// ===================== Static file server =====================
const PUBLIC_DIR = path.join(__dirname, 'public');
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
};

const server = http.createServer((req, res) => {
  let filePath = req.url === '/' ? '/index.html' : req.url;
  filePath = path.join(PUBLIC_DIR, path.normalize(filePath).replace(/^(\.\.[\/\\])+/, ''));

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain' });
      res.end('404 Not Found');
      return;
    }
    const ext = path.extname(filePath);
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

// ===================== WebSocket signaling =====================
const wss = new WebSocketServer({ server });

/**
 * rooms: meetingCode -> {
 *   hostId, chatEnabled,
 *   clients: Map<clientId, {ws, role, name}>
 * }
 */
const rooms = new Map();

// clientId -> meetingCode  (so we can find a client's room on message/close)
const clientRoom = new Map();

function uid() {
  return Math.random().toString(36).slice(2) + Date.now().toString(36);
}

// How long (ms) a meeting stays "alive" after the host's connection drops
// (e.g. browser tab minimized/backgrounded, brief network hiccup) before we
// actually end it and kick students out. This is what stops "Live" -> "Offline"
// -> broken meeting when a host just switches tabs for a moment.
const HOST_GRACE_MS = 60000;

// Generates a short, easy-to-share meeting code, e.g. "K7X-42Q"
function genMeetingCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no confusing 0/O/1/I
  let code;
  do {
    let s = '';
    for (let i = 0; i < 6; i++) s += chars[crypto.randomInt(chars.length)];
    code = s.slice(0, 3) + '-' + s.slice(3);
  } while (rooms.has(code));
  return code;
}

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function broadcastToStudents(room, obj) {
  for (const [, c] of room.clients) {
    if (c.role === 'student') send(c.ws, obj);
  }
}

function sendParticipantsToHost(room) {
  if (!room.hostId) return;
  const host = room.clients.get(room.hostId);
  if (!host) return;
  const list = [];
  for (const [id, c] of room.clients) {
    if (c.role === 'student') list.push({ id, name: c.name, status: c.status || 'active', isCoHost: id === room.coHostId });
  }
  send(host.ws, {
    type: 'participants',
    list,
    coHostId: room.coHostId,
    coHostScreenAllowed: room.coHostScreenAllowed,
  });
}

// ===================== Poll helpers =====================
// Tallies up current answers into { counts, total, percentages } for a poll.
function computePollResults(poll) {
  const counts = poll.options.map(() => 0);
  for (const [, optIdx] of poll.answers) {
    if (counts[optIdx] !== undefined) counts[optIdx]++;
  }
  const total = counts.reduce((a, b) => a + b, 0);
  const percentages = counts.map((c) => (total > 0 ? Math.round((c / total) * 100) : 0));
  return { counts, total, percentages };
}

// Sends the current poll (question/options/live tally) to the host and, if
// present, the co-host - the only two roles allowed to create/manage polls.
function sendPollStateToControllers(room) {
  if (!room.poll) return;
  const { counts, total, percentages } = computePollResults(room.poll);
  const payload = {
    type: 'poll-state',
    pollId: room.poll.id,
    question: room.poll.question,
    options: room.poll.options,
    counts,
    total,
    percentages,
    open: room.poll.open,
  };
  if (room.hostId) {
    const host = room.clients.get(room.hostId);
    if (host) send(host.ws, payload);
  }
  if (room.coHostId) {
    const co = room.clients.get(room.coHostId);
    if (co) send(co.ws, payload);
  }
}

// Fully clears co-host status/permission for a room and tells everyone who needs to know.
function clearCoHost(room, { notifyOldCoHost = true } = {}) {
  const oldCoHostId = room.coHostId;
  room.coHostId = null;
  room.coHostScreenAllowed = false;
  if (oldCoHostId) {
    const old = room.clients.get(oldCoHostId);
    if (old && notifyOldCoHost) {
      send(old.ws, { type: 'cohost-status', value: false });
      send(old.ws, { type: 'cohost-screen-permission', value: false });
    }
  }
  if (room.hostId) {
    const host = room.clients.get(room.hostId);
    if (host) send(host.ws, { type: 'cohost-ended', id: oldCoHostId });
  }
}

// ===================== Heartbeat (keeps idle/backgrounded tabs connected) =====================
// Without this, some hosting platforms / reverse proxies will silently close a
// WebSocket that's had no traffic for a while - exactly what happens when a
// browser tab is minimized or switched away from, since JS timers get
// throttled and stop sending anything. Pinging every 20s keeps the socket
// alive and lets us detect genuinely-dead connections quickly.
const HEARTBEAT_MS = 20000;
function heartbeat() { this.isAlive = true; }

wss.on('connection', (ws) => {
  const id = uid();
  ws.isAlive = true;
  ws.on('pong', heartbeat);

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }

    switch (msg.type) {
      // ---- Join ----
      case 'join': {
        const name = (msg.name || 'Guest').toString().slice(0, 40);

        if (msg.role === 'host') {
          if (msg.code !== HOST_SECRET_CODE) {
            send(ws, { type: 'host-error', message: 'Security code වැරදියි. Host විදිහට join වෙන්න බෑ.' });
            ws.close();
            return;
          }
          // Create a brand-new meeting/room with its own unique code
          const meetingCode = genMeetingCode();
          const hostSecret = uid();
          const room = {
            hostId: id,
            hostSecret,
            hostGraceTimer: null,
            chatEnabled: true,
            clients: new Map(),
            studentDefaultMic: msg.studentDefaultMic !== false,
            studentDefaultCam: msg.studentDefaultCam !== false,
            // ---- Co-host state ----
            coHostId: null,           // studentId currently promoted to co-host (only one at a time)
            coHostScreenAllowed: false, // has the host granted the co-host permission to screen share?
            hostCamOn: true,          // last known state of the HOST's own camera (used to gate co-host screen share)
            hostScreenOn: false,      // last known state of the HOST's own screen-share (for cam-off overlay logic)
            // ---- Poll state ----
            poll: null,               // { id, question, options:[string], answers: Map<studentId, optionIdx>, open:bool }
            // ---- Banned devices ----
            // Persistent client tokens (kept even after the student's socket is
            // gone) of everyone this host has removed ("kick") from THIS meeting.
            // Anyone whose token is in here can never re-join this same meeting
            // code again, even with a different name.
            bannedTokens: new Set(),
          };
          room.clients.set(id, { ws, role: 'host', name });
          rooms.set(meetingCode, room);
          clientRoom.set(id, meetingCode);

          send(ws, { type: 'joined', id, isHost: true, chatEnabled: room.chatEnabled, meetingCode, hostSecret });
          sendParticipantsToHost(room);
        } else {
          // Student must supply the meeting code given by their host
          const meetingCode = (msg.meetingCode || '').toString().trim().toUpperCase();
          const room = rooms.get(meetingCode);

          if (!room) {
            send(ws, { type: 'join-error', message: 'Meeting code එක වැරදියි, හෝ ඒ meeting එක තවම පටන් ගෙන නැහැ.' });
            ws.close();
            return;
          }

          // A persistent per-browser token (kept in the student's localStorage,
          // survives page reloads/rejoin) - lets us recognize "the same person"
          // even after their old socket is gone, so a host's "kick" sticks.
          const clientToken = (msg.clientToken || '').toString().slice(0, 100);
          if (clientToken && room.bannedTokens.has(clientToken)) {
            send(ws, { type: 'join-error', message: 'Host විසින් ඔබව මේ meeting එකෙන් remove කර ඇති නිසා, ආයේ මේ meeting code එකෙන් join වෙන්න බෑ.' });
            ws.close();
            return;
          }

          room.clients.set(id, { ws, role: 'student', name, clientToken });
          clientRoom.set(id, meetingCode);

          send(ws, {
            type: 'joined',
            id,
            isHost: false,
            chatEnabled: room.chatEnabled,
            hostOnline: !!room.hostId,
            meetingCode,
            studentDefaultMic: room.studentDefaultMic !== false,
            studentDefaultCam: room.studentDefaultCam !== false,
            hostName: room.hostId ? (room.clients.get(room.hostId) || {}).name : null,
            hostCamOn: room.hostCamOn !== false,
            hostScreenOn: !!room.hostScreenOn,
          });

          if (room.hostId) {
            const host = room.clients.get(room.hostId);
            send(host.ws, { type: 'new-student', id, name });
          }
          sendParticipantsToHost(room);
          broadcastToStudents(room, { type: 'system', text: `${name} join වුනා` });

          // If a poll is already running/closed, let this newly-joined student see it too.
          if (room.poll) {
            send(ws, {
              type: 'poll-new',
              pollId: room.poll.id,
              question: room.poll.question,
              options: room.poll.options,
              open: room.poll.open,
            });
          }
        }
        break;
      }

      // ---- Host: resume an existing meeting after a brief disconnect (tab
      //      minimized/backgrounded, network blip) WITHOUT ending the meeting
      //      or handing out a new meeting code. Only works within HOST_GRACE_MS
      //      of the previous host connection dropping, and only with the
      //      correct hostSecret from the original 'joined' response. ----
      case 'rejoin-host': {
        const meetingCode = (msg.meetingCode || '').toString().trim().toUpperCase();
        const room = rooms.get(meetingCode);
        if (!room || !msg.hostSecret || msg.hostSecret !== room.hostSecret) {
          send(ws, { type: 'join-error', message: 'Meeting eka resume karanna bෑ. Ayeth aluthin start karanna.' });
          ws.close();
          return;
        }
        if (room.hostGraceTimer) { clearTimeout(room.hostGraceTimer); room.hostGraceTimer = null; }
        room.hostId = id;
        room.clients.set(id, { ws, role: 'host', name: (msg.name || 'Host').toString().slice(0, 40) });
        clientRoom.set(id, meetingCode);

        const studentIds = [];
        for (const [cid, c] of room.clients) if (c.role === 'student') studentIds.push(cid);

        send(ws, { type: 'joined', id, isHost: true, chatEnabled: room.chatEnabled, meetingCode, hostSecret: room.hostSecret, resumed: true, studentIds });
        sendParticipantsToHost(room);
        broadcastToStudents(room, { type: 'host-reconnected', hostName: name });
        break;
      }

      // ---- WebRTC signaling relay (host <-> specific student, within the same room) ----
      case 'offer':
      case 'answer':
      case 'ice': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room) return;
        // Students can address the host generically as 'host' without knowing its real id
        const toId = msg.to === 'host' ? room.hostId : msg.to;
        const target = room.clients.get(toId);
        if (target) {
          send(target.ws, { ...msg, to: toId, from: id });
        }
        break;
      }

      // ---- Student: broadcast own mic/cam state to host ----
      case 'student-media-state': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room) return;
        const c = room.clients.get(id);
        if (!c || c.role !== 'student') return;
        if (room.hostId) {
          const host = room.clients.get(room.hostId);
          send(host.ws, { type: 'student-media-state', id, mic: !!msg.mic, cam: !!msg.cam });
        }
        break;
      }

      // ---- Host: force a student's (or all students') mic/cam on or off ----
      case 'force-media': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        const field = msg.field === 'cam' ? 'cam' : 'mic';
        const payload = { type: 'force-media', field, value: !!msg.value };
        if (msg.target === 'all') {
          broadcastToStudents(room, payload);
        } else {
          const target = room.clients.get(msg.target);
          if (target && target.role === 'student') send(target.ws, payload);
        }
        break;
      }

      // ---- Chat ----
      case 'chat': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room) return;
        const c = room.clients.get(id);
        if (!c) return;
        if (!room.chatEnabled && c.role !== 'host') return;
        const text = (msg.text || '').toString().slice(0, 500);
        if (!text.trim()) return;
        const payload = { type: 'chat', name: c.name, role: c.role, text, ts: Date.now() };
        for (const [, cc] of room.clients) send(cc.ws, payload);
        break;
      }

      // ---- Host: temporarily move a student to the Waiting Room ----
      case 'to-waiting': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        const target = room.clients.get(msg.target);
        if (!target || target.role !== 'student') return;
        target.status = 'waiting';
        send(target.ws, { type: 'waiting-room', value: true });
        sendParticipantsToHost(room);
        break;
      }

      // ---- Host: bring a student back from the Waiting Room ----
      case 'release-waiting': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        const target = room.clients.get(msg.target);
        if (!target || target.role !== 'student') return;
        target.status = 'active';
        send(target.ws, { type: 'waiting-room', value: false });
        sendParticipantsToHost(room);
        break;
      }

      // ---- Host: permanently remove a student from the meeting ----
      case 'kick': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        const target = room.clients.get(msg.target);
        if (!target || target.role !== 'student') return;
        if (target.clientToken) room.bannedTokens.add(target.clientToken);
        send(target.ws, { type: 'kicked' });
        target.ws.close();
        break;
      }

      // ---- Host: toggle chat on/off for students ----
      case 'toggle-chat': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        room.chatEnabled = !!msg.enabled;
        for (const [, cc] of room.clients) send(cc.ws, { type: 'chat-state', enabled: room.chatEnabled });
        break;
      }

      // ---- Host: broadcast own mic/cam/screen state (so students UI can show status) ----
      case 'host-media-state': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        room.hostCamOn = !!msg.cam;
        room.hostScreenOn = !!msg.screen;
        broadcastToStudents(room, {
          type: 'host-media-state',
          mic: !!msg.mic,
          cam: !!msg.cam,
          screen: !!msg.screen,
        });
        break;
      }

      // ---- Host: promote a student to be the (single) co-host ----
      case 'make-cohost': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        const target = room.clients.get(msg.target);
        if (!target || target.role !== 'student') return;
        // Only one co-host at a time - demote whoever had it before.
        if (room.coHostId && room.coHostId !== msg.target) clearCoHost(room);
        room.coHostId = msg.target;
        room.coHostScreenAllowed = false;
        send(target.ws, { type: 'cohost-status', value: true });
        send(target.ws, { type: 'cohost-screen-permission', value: false });
        sendParticipantsToHost(room);
        break;
      }

      // ---- Host: remove co-host status from whoever currently has it ----
      case 'revoke-cohost': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId) return;
        if (room.coHostId === msg.target || !msg.target) {
          clearCoHost(room);
          sendParticipantsToHost(room);
        }
        break;
      }

      // ---- Host: allow/disallow the current co-host to screen share ----
      case 'allow-cohost-screen': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || id !== room.hostId || !room.coHostId) return;
        const value = !!msg.value;
        room.coHostScreenAllowed = value;
        const co = room.clients.get(room.coHostId);
        if (co) send(co.ws, { type: 'cohost-screen-permission', value });
        sendParticipantsToHost(room);
        break;
      }

      // ---- Co-host: their screen share ended (manually or track ended) ----
      case 'cohost-screen-ended': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room) return;
        if (room.hostId) {
          const host = room.clients.get(room.hostId);
          if (host) send(host.ws, { type: 'cohost-screen-ended', id });
        }
        break;
      }

      // ---- Host or Co-host: create a new poll and send it to every student ----
      case 'create-poll': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room) return;
        const isAllowed = id === room.hostId || (room.coHostId && id === room.coHostId);
        if (!isAllowed) return;

        const question = (msg.question || '').toString().trim().slice(0, 300);
        const options = Array.isArray(msg.options)
          ? msg.options.map((o) => (o || '').toString().trim().slice(0, 120)).filter((o) => o.length > 0).slice(0, 8)
          : [];
        if (!question || options.length < 2) return; // need a question + at least 2 options

        room.poll = {
          id: uid(),
          question,
          options,
          answers: new Map(), // studentId -> chosen option index
          open: true,
        };

        broadcastToStudents(room, {
          type: 'poll-new',
          pollId: room.poll.id,
          question: room.poll.question,
          options: room.poll.options,
          open: true,
        });
        sendPollStateToControllers(room);
        break;
      }

      // ---- Student: submit an answer to the current poll (once only) ----
      case 'poll-answer': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room) return;
        const c = room.clients.get(id);
        if (!c || c.role !== 'student') return;
        const poll = room.poll;
        if (!poll || !poll.open || poll.id !== msg.pollId) return;

        // Already answered this poll -> reject, do not let them change/resubmit.
        if (poll.answers.has(id)) {
          const results = computePollResults(poll);
          send(ws, {
            type: 'poll-result-you',
            pollId: poll.id,
            question: poll.question,
            options: poll.options,
            yourAnswer: poll.answers.get(id),
            alreadyAnswered: true,
            ...results,
          });
          return;
        }

        const optIdx = Number(msg.optionIndex);
        if (!Number.isInteger(optIdx) || optIdx < 0 || optIdx >= poll.options.length) return;

        poll.answers.set(id, optIdx);

        const results = computePollResults(poll);
        send(ws, {
          type: 'poll-result-you',
          pollId: poll.id,
          question: poll.question,
          options: poll.options,
          yourAnswer: optIdx,
          alreadyAnswered: false,
          ...results,
        });
        sendPollStateToControllers(room);
        break;
      }

      // ---- Host or Co-host: close the current poll and share final results with everyone ----
      case 'end-poll': {
        const meetingCode = clientRoom.get(id);
        const room = meetingCode && rooms.get(meetingCode);
        if (!room || !room.poll) return;
        const isAllowed = id === room.hostId || (room.coHostId && id === room.coHostId);
        if (!isAllowed) return;

        room.poll.open = false;
        const results = computePollResults(room.poll);
        broadcastToStudents(room, {
          type: 'poll-ended',
          pollId: room.poll.id,
          question: room.poll.question,
          options: room.poll.options,
          ...results,
        });
        sendPollStateToControllers(room);
        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => {
    const meetingCode = clientRoom.get(id);
    clientRoom.delete(id);
    if (!meetingCode) return;
    const room = rooms.get(meetingCode);
    if (!room) return;

    const c = room.clients.get(id);
    room.clients.delete(id);

    if (id === room.hostId) {
      room.hostId = null;
      // Don't end the meeting immediately - the host might just have switched
      // tabs, minimized the browser, or hit a brief network blip. Give them
      // HOST_GRACE_MS to send 'rejoin-host' and resume the SAME meeting code
      // before we actually tell students the meeting ended.
      broadcastToStudents(room, { type: 'host-reconnecting' });
      if (room.hostGraceTimer) clearTimeout(room.hostGraceTimer);
      room.hostGraceTimer = setTimeout(() => {
        const stillRoom = rooms.get(meetingCode);
        if (stillRoom && !stillRoom.hostId) {
          broadcastToStudents(stillRoom, { type: 'host-left' });
          rooms.delete(meetingCode);
        }
      }, HOST_GRACE_MS);
    } else if (c) {
      if (room.hostId) {
        const host = room.clients.get(room.hostId);
        send(host.ws, { type: 'student-left', id });
      }
      // If the co-host disconnects, clear their status/permission so the host
      // isn't left thinking someone is still able to screen share.
      if (id === room.coHostId) clearCoHost(room, { notifyOldCoHost: false });
      broadcastToStudents(room, { type: 'system', text: `${c.name} stream එකෙන් ගියා` });
      sendParticipantsToHost(room);
    }
  });
});

const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeatInterval));

server.listen(PORT, () => {
  console.log(`Server running: http://localhost:${PORT}`);
});
