require('dotenv').config();
const { Client, GatewayIntentBits, Collection, ActivityType } = require('discord.js');
const express       = require('express');
const session       = require('express-session');
const passport      = require('passport');
const Discord       = require('passport-discord');
const http          = require('http');
const WebSocket     = require('ws');
const path          = require('path');
const fs            = require('fs');

// ─── Config ───────────────────────────────────────────────────────────────────
const PORT           = process.env.PORT           || 3000;
const TOKEN          = process.env.DISCORD_TOKEN;
const PREFIX         = process.env.BOT_PREFIX     || '!';
const SESSION_SECRET = process.env.SESSION_SECRET || 'changeme';
const CLIENT_ID      = process.env.DISCORD_CLIENT_ID;
const CLIENT_SECRET  = process.env.DISCORD_CLIENT_SECRET;
const CALLBACK_URL   = process.env.DISCORD_CALLBACK_URL || `http://localhost:${PORT}/auth/callback`;
const OWNER_ID       = process.env.OWNER_ID;
const AUTH_ENABLED   = !!(CLIENT_ID && CLIENT_SECRET);

// ─── Log buffer ───────────────────────────────────────────────────────────────
const LOG_LIMIT = 300;
const logs      = [];
const wsClients = new Set();

function broadcast(type, data) {
  const p = JSON.stringify({ type, data });
  for (const c of wsClients) if (c.readyState === WebSocket.OPEN) c.send(p);
}

function log(level, msg) {
  const entry = { ts: new Date().toISOString(), level, msg };
  logs.push(entry);
  if (logs.length > LOG_LIMIT) logs.shift();
  broadcast('log', entry);
  const col = { info:'\x1b[36m', warn:'\x1b[33m', error:'\x1b[31m', discord:'\x1b[35m' };
  process.stdout.write(`${col[level]||''}[${level.toUpperCase()}]\x1b[0m ${entry.ts} — ${msg}\n`);
}

// ─── Bot state ─────────────────────────────────────────────────────────────────
const botState = {
  status:    'stopped',   // 'stopped' | 'connecting' | 'online' | 'error'
  username:  null,
  tag:       null,
  avatar:    null,
  id:        null,
  guilds:    0,
  users:     0,
  ping:      0,
  startTime: null,
  uptime:    0,
  commandsLoaded: 0,
  eventsLoaded:   0,
  commandsRan:    0,
  messagesProcessed: 0,
};
function broadcastState() { broadcast('state', botState); }

// ─── Discord Client ───────────────────────────────────────────────────────────
let client = null;
let pingInterval = null;

function createClient() {
  return new Client({
    intents: [
      GatewayIntentBits.Guilds,
      GatewayIntentBits.GuildMessages,
      GatewayIntentBits.MessageContent,
      GatewayIntentBits.GuildMembers,
    ],
  });
}

// ─── Load user's bot files ────────────────────────────────────────────────────
// Commands from bot/commands/  — each file exports { name, execute, ... }
// Events   from bot/events/    — each file exports { name, once?, execute }
function loadModules(c) {
  c.commands = new Collection();
  let cmdCount = 0;
  let evtCount = 0;

  const cmdDir = path.join(__dirname, 'bot', 'commands');
  if (fs.existsSync(cmdDir)) {
    for (const file of fs.readdirSync(cmdDir).filter(f => f.endsWith('.js'))) {
      try {
        // Clear require cache so restart picks up changes
        delete require.cache[require.resolve(path.join(cmdDir, file))];
        const cmd = require(path.join(cmdDir, file));
        if (cmd.name) { c.commands.set(cmd.name, cmd); cmdCount++; log('info', `Command loaded: ${cmd.name}`); }
      } catch (e) { log('error', `Failed to load command ${file}: ${e.message}`); }
    }
  } else {
    log('warn', 'bot/commands/ not found — create it and add your command files');
  }

  const evtDir = path.join(__dirname, 'bot', 'events');
  if (fs.existsSync(evtDir)) {
    for (const file of fs.readdirSync(evtDir).filter(f => f.endsWith('.js'))) {
      try {
        delete require.cache[require.resolve(path.join(evtDir, file))];
        const evt = require(path.join(evtDir, file));
        if (!evt.name) continue;
        const fn = (...args) => evt.execute(...args, c);
        evt.once ? c.once(evt.name, fn) : c.on(evt.name, fn);
        evtCount++;
        log('info', `Event loaded: ${evt.name}`);
      } catch (e) { log('error', `Failed to load event ${file}: ${e.message}`); }
    }
  }

  botState.commandsLoaded = cmdCount;
  botState.eventsLoaded   = evtCount;
  log('info', `Loaded ${cmdCount} command(s), ${evtCount} event(s)`);
}

// ─── Built-in message handler (prefix commands) ───────────────────────────────
function attachBuiltins(c) {
  c.on('messageCreate', async (msg) => {
    botState.messagesProcessed++;
    if (msg.author.bot || !msg.content.startsWith(PREFIX)) return;
    const args    = msg.content.slice(PREFIX.length).trim().split(/\s+/);
    const cmdName = args.shift().toLowerCase();
    const command = c.commands?.get(cmdName);
    if (!command) return;
    try {
      botState.commandsRan++;
      await command.execute(msg, args, c);
      log('discord', `CMD: ${cmdName} by ${msg.author.tag} in ${msg.guild?.name || 'DM'}`);
      broadcastState();
    } catch (e) {
      log('error', `Command ${cmdName}: ${e.message}`);
      msg.reply('Something went wrong.').catch(() => {});
    }
  });

  c.on('guildCreate', (g) => { botState.guilds = c.guilds.cache.size; log('discord', `Joined: ${g.name}`); broadcastState(); });
  c.on('guildDelete', (g) => { botState.guilds = c.guilds.cache.size; log('discord', `Left: ${g.name}`); broadcastState(); });
  c.on('error', (e) => { botState.status = 'error'; log('error', `Client error: ${e.message}`); broadcastState(); });

  c.on('shardDisconnect', () => {
    clearInterval(pingInterval);
    botState.status = 'stopped'; botState.startTime = null;
    log('warn', 'Disconnected'); broadcastState();
  });
  c.on('shardReconnecting', () => { botState.status = 'connecting'; log('warn', 'Reconnecting...'); broadcastState(); });
  c.on('shardResume',       () => { botState.status = 'online';     log('info', 'Resumed');        broadcastState(); });
}

// ─── Start / Stop / Restart ───────────────────────────────────────────────────
async function startBot() {
  if (client && botState.status === 'online') return { ok: false, error: 'Already online' };
  if (!TOKEN || TOKEN === 'your_bot_token_here') {
    log('error', 'DISCORD_TOKEN not set in .env — cannot start');
    return { ok: false, error: 'DISCORD_TOKEN not set in .env' };
  }

  // Create fresh client
  if (client) { try { client.destroy(); } catch (_) {} }
  client = createClient();
  loadModules(client);
  attachBuiltins(client);

  client.once('ready', () => {
    botState.status    = 'online';
    botState.startTime = Date.now();
    botState.username  = client.user.username;
    botState.tag       = client.user.tag;
    botState.id        = client.user.id;
    botState.avatar    = client.user.displayAvatarURL({ size: 128 });
    botState.guilds    = client.guilds.cache.size;
    botState.users     = client.guilds.cache.reduce((a, g) => a + g.memberCount, 0);
    botState.ping      = client.ws.ping;
    log('discord', `Logged in as ${client.user.tag} (${client.guilds.cache.size} guilds)`);
    broadcastState();
    client.user.setActivity('your server', { type: ActivityType.Watching }).catch(() => {});

    pingInterval = setInterval(() => {
      if (!client || botState.status !== 'online') return;
      botState.ping   = client.ws.ping;
      botState.guilds = client.guilds.cache.size;
      botState.users  = client.guilds.cache.reduce((a, g) => a + g.memberCount, 0);
      botState.uptime = client.uptime || 0;
      broadcastState();
    }, 5000);
  });

  botState.status = 'connecting';
  broadcastState();
  log('info', 'Connecting to Discord...');

  try {
    await client.login(TOKEN);
    return { ok: true };
  } catch (e) {
    botState.status = 'error';
    log('error', `Login failed: ${e.message}`);
    broadcastState();
    return { ok: false, error: e.message };
  }
}

async function stopBot() {
  if (!client || botState.status === 'stopped') return { ok: false, error: 'Not running' };
  clearInterval(pingInterval);
  log('warn', 'Stopping bot...');
  try { client.destroy(); } catch (_) {}
  client = null;
  botState.status    = 'stopped';
  botState.startTime = null;
  botState.username  = null;
  botState.tag       = null;
  botState.avatar    = null;
  botState.guilds    = 0;
  botState.users     = 0;
  botState.ping      = 0;
  botState.uptime    = 0;
  broadcastState();
  log('info', 'Bot stopped');
  return { ok: true };
}

async function restartBot() {
  log('info', 'Restarting bot...');
  await stopBot();
  await new Promise(r => setTimeout(r, 1000));
  return startBot();
}

// ─── Express ──────────────────────────────────────────────────────────────────
const app = express();
app.use(express.json());
app.use(session({ secret: SESSION_SECRET, resave: false, saveUninitialized: false, cookie: { maxAge: 7*24*60*60*1000 } }));
app.use(passport.initialize());
app.use(passport.session());

if (AUTH_ENABLED) {
  passport.use(new Discord.Strategy(
    { clientID: CLIENT_ID, clientSecret: CLIENT_SECRET, callbackURL: CALLBACK_URL, scope: ['identify'] },
    (at, rt, profile, done) => {
      if (OWNER_ID && profile.id !== OWNER_ID) return done(null, false);
      return done(null, profile);
    }
  ));
}
passport.serializeUser((u, done) => done(null, u));
passport.deserializeUser((u, done) => done(null, u));

function requireAuth(req, res, next) {
  if (!AUTH_ENABLED) return next();
  if (req.isAuthenticated()) return next();
  if (req.path.startsWith('/api/')) return res.status(401).json({ error: 'Unauthorized' });
  res.redirect('/login.html');
}

// Public
app.get('/ping', (req, res) => res.json({ ok: true, status: botState.status, uptime: botState.uptime }));
app.get('/auth/login',    AUTH_ENABLED ? passport.authenticate('discord') : (req, res) => res.redirect('/'));
app.get('/auth/callback', AUTH_ENABLED ? passport.authenticate('discord', { failureRedirect: '/login.html?error=denied' }) : (req, res) => res.redirect('/'), (req, res) => res.redirect('/'));
app.get('/auth/logout',   (req, res) => { req.logout(() => res.redirect('/login.html')); });
app.get('/auth/status',   (req, res) => res.json({ authEnabled: AUTH_ENABLED, authed: AUTH_ENABLED ? req.isAuthenticated() : true, user: req.user || null }));
app.use('/login.html', express.static(path.join(__dirname, 'public')));
app.use('/style.css',  express.static(path.join(__dirname, 'public')));

// Protected API
app.get ('/api/state',       requireAuth, (req, res) => res.json(botState));
app.get ('/api/logs',        requireAuth, (req, res) => res.json(logs));
app.post('/api/bot/start',   requireAuth, async (req, res) => res.json(await startBot()));
app.post('/api/bot/stop',    requireAuth, async (req, res) => res.json(await stopBot()));
app.post('/api/bot/restart', requireAuth, async (req, res) => res.json(await restartBot()));

// Protected static
app.use(requireAuth, express.static(path.join(__dirname, 'public')));
app.get('*', requireAuth, (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));

// ─── HTTP + WebSocket ─────────────────────────────────────────────────────────
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
  wsClients.add(ws);
  ws.send(JSON.stringify({ type: 'state', data: botState }));
  ws.send(JSON.stringify({ type: 'logs',  data: logs }));
  ws.on('close', () => wsClients.delete(ws));
});

server.listen(PORT, () => {
  log('info', `Dashboard  → http://localhost:${PORT}`);
  log('info', `Keep-alive → http://localhost:${PORT}/ping`);
  if (!AUTH_ENABLED) log('warn', 'Auth disabled — dashboard is open (set DISCORD_CLIENT_ID to enable)');
  if (!TOKEN || TOKEN === 'your_bot_token_here')
    log('warn', 'DISCORD_TOKEN not set — set it in .env then hit Start');
});
