var express = require('express');
var multer = require('multer');
var XLSX;
try { XLSX = require('xlsx'); } catch(e) { console.warn('xlsx not available - import features disabled'); XLSX = null; }
var pdfParse;
try { pdfParse = require('pdf-parse'); } catch(e) { console.warn('pdf-parse not available - PDF import disabled'); pdfParse = null; }
var crypto = require('crypto');
var fs = require('fs');
var path = require('path');

var http = require('http');
var https = require('https');

var app = express();
var PORT = process.env.PORT || 3000;
var DATA_DIR = process.env.RAILWAY_VOLUME_MOUNT_PATH || './data';

// RouteBoard integration - set this env var or it defaults to the known URL
var ROUTEBOARD_URL = process.env.ROUTEBOARD_URL || 'https://web-production-e8914.up.railway.app';

// Helper to POST a job to RouteBoard
function postToRouteBoard(jobPayload, callback) {
  var postData = JSON.stringify(jobPayload);
  var urlObj;
  try { urlObj = new URL(ROUTEBOARD_URL + '/api/jobs'); } catch(e) { console.error('Invalid ROUTEBOARD_URL:', e.message); if (callback) callback(e); return; }
  var lib = urlObj.protocol === 'https:' ? https : http;
  var opts = {
    hostname: urlObj.hostname,
    port: urlObj.port || (urlObj.protocol === 'https:' ? 443 : 80),
    path: urlObj.pathname,
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(postData) }
  };
  var req = lib.request(opts, function(res) {
    var body = '';
    res.on('data', function(chunk) { body += chunk; });
    res.on('end', function() {
      console.log('RouteBoard job created: ' + res.statusCode + ' ' + body.slice(0, 200));
      if (callback) callback(null, body);
    });
  });
  req.on('error', function(e) { console.error('RouteBoard POST error:', e.message); if (callback) callback(e); });
  req.write(postData);
  req.end();
}

// Helper to GET RouteBoard data (drivers, etc)
function getFromRouteBoard(path, callback) {
  var urlObj;
  try { urlObj = new URL(ROUTEBOARD_URL + path); } catch(e) { if (callback) callback(e); return; }
  var lib = urlObj.protocol === 'https:' ? https : http;
  var opts = { hostname: urlObj.hostname, port: urlObj.port || (urlObj.protocol === 'https:' ? 443 : 80), path: urlObj.pathname, method: 'GET' };
  var req = lib.request(opts, function(res) {
    var body = '';
    res.on('data', function(chunk) { body += chunk; });
    res.on('end', function() {
      try { callback(null, JSON.parse(body)); } catch(e) { callback(e); }
    });
  });
  req.on('error', function(e) { callback(e); });
  req.end();
}
var DATA_FILE = path.join(DATA_DIR, 'manifest-data.json');
var upload = multer({ dest: path.join(DATA_DIR, 'uploads/') });

// Ensure data directories exist
if (!fs.existsSync(DATA_DIR)) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}
var PROFILES_DIR = path.join(DATA_DIR, 'profiles');
if (!fs.existsSync(PROFILES_DIR)) {
  fs.mkdirSync(PROFILES_DIR, { recursive: true });
}

// Initialize data
var defaultData = {
  generators: [],
  transporters: [],
  facilities: [],
  wasteStreams: [],
  manifests: [],
  profiles: []
};

function loadData() {
  try {
    if (fs.existsSync(DATA_FILE)) {
      var raw = fs.readFileSync(DATA_FILE, 'utf8');
      return JSON.parse(raw);
    }
  } catch (e) {
    console.error('Error loading data:', e);
  }
  return JSON.parse(JSON.stringify(defaultData));
}

function saveData(data) {
  fs.writeFileSync(DATA_FILE, JSON.stringify(data, null, 2));
}

var data = loadData();
// Ensure profiles array exists for older data files
if (!data.profiles) { data.profiles = []; saveData(data); }
// Ensure labels array exists for older data files
if (!data.labels) { data.labels = []; saveData(data); }
// One-time cleanup: remove all existing manifest-generated labels (test prints) and any batch-print leftovers
var labelsBefore = (data.labels || []).length;
data.labels = (data.labels || []).filter(function(l) { return !l._batchPrint; });
if (!data._labelCleanupDone) {
  data.labels = (data.labels || []).filter(function(l) { return !l.manifestId; });
  data._labelCleanupDone = true;
}
if (data.labels.length < labelsBefore) { console.log('Cleaned up ' + (labelsBefore - data.labels.length) + ' leftover manifest-generated labels'); saveData(data); }

// ============================================================
// QR DRUM TRACKING - PHASE 1: AUTH + SCANNING
// ============================================================

// --- Users data model ---
var USERS_FILE = path.join(DATA_DIR, 'users.json');

function loadUsers() {
  try {
    if (fs.existsSync(USERS_FILE)) {
      var raw = fs.readFileSync(USERS_FILE, 'utf8');
      return JSON.parse(raw);
    }
  } catch (e) {
    console.error('Error loading users:', e);
  }
  return { users: [] };
}

function saveUsers(usersData) {
  fs.writeFileSync(USERS_FILE, JSON.stringify(usersData, null, 2));
}

var usersData = loadUsers();

// --- PIN hashing helpers ---
function hashPin(pin, salt) {
  if (!salt) {
    salt = crypto.randomBytes(32).toString('hex');
  }
  var hash = crypto.pbkdf2Sync(pin, salt, 100000, 64, 'sha512').toString('hex');
  return { hash: hash, salt: salt };
}

function verifyPin(pin, storedHash, storedSalt) {
  var result = hashPin(pin, storedSalt);
  return result.hash === storedHash;
}

// --- Seed admin user on startup ---
if (usersData.users.length === 0) {
  var adminPin = hashPin('1234');
  usersData.users.push({
    id: Date.now().toString(),
    name: 'Keith',
    role: 'admin',
    pinHash: adminPin.hash,
    pinSalt: adminPin.salt,
    active: true,
    createdAt: new Date().toISOString()
  });
  saveUsers(usersData);
  console.log('Seeded admin user: Keith (PIN: 1234)');
}

// --- Session management ---
var SESSION_SECRET = process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex');
var sessions = {};
var SESSION_MAX_AGE = 30 * 24 * 60 * 60 * 1000; // 30 days

function generateSessionId() {
  return crypto.randomBytes(32).toString('hex');
}

function signValue(value) {
  var signature = crypto.createHmac('sha256', SESSION_SECRET).update(value).digest('hex');
  return value + '.' + signature;
}

function unsignValue(signedValue) {
  if (!signedValue || typeof signedValue !== 'string') return null;
  var parts = signedValue.split('.');
  if (parts.length !== 2) return null;
  var value = parts[0];
  var signature = parts[1];
  var expected = crypto.createHmac('sha256', SESSION_SECRET).update(value).digest('hex');
  if (expected !== signature) return null;
  return value;
}

function createSession(userId, role, userName) {
  var sessionId = generateSessionId();
  sessions[sessionId] = {
    userId: userId,
    role: role,
    userName: userName,
    createdAt: Date.now(),
    expiresAt: Date.now() + SESSION_MAX_AGE
  };
  return signValue(sessionId);
}

function validateSession(cookieValue) {
  var sessionId = unsignValue(cookieValue);
  if (!sessionId) return null;
  var session = sessions[sessionId];
  if (!session) return null;
  if (Date.now() > session.expiresAt) {
    delete sessions[sessionId];
    return null;
  }
  return session;
}

function destroySession(cookieValue) {
  var sessionId = unsignValue(cookieValue);
  if (sessionId && sessions[sessionId]) {
    delete sessions[sessionId];
  }
}

// Clean expired sessions every 15 minutes
setInterval(function() {
  var now = Date.now();
  var keys = Object.keys(sessions);
  for (var i = 0; i < keys.length; i++) {
    if (sessions[keys[i]].expiresAt < now) {
      delete sessions[keys[i]];
    }
  }
}, 15 * 60 * 1000);

// --- Cookie parsing helper ---
function parseCookies(req) {
  var cookies = {};
  var header = req.headers.cookie;
  if (!header) return cookies;
  var pairs = header.split(';');
  for (var i = 0; i < pairs.length; i++) {
    var pair = pairs[i].trim();
    var idx = pair.indexOf('=');
    if (idx > 0) {
      var key = pair.substring(0, idx).trim();
      var val = decodeURIComponent(pair.substring(idx + 1).trim());
      cookies[key] = val;
    }
  }
  return cookies;
}

// --- Rate limiting for login ---
var loginAttempts = {};

function checkRateLimit(userId) {
  var now = Date.now();
  var windowMs = 15 * 60 * 1000; // 15 minutes
  var maxAttempts = 5;
  if (!loginAttempts[userId]) {
    loginAttempts[userId] = [];
  }
  // Filter to only recent attempts
  loginAttempts[userId] = loginAttempts[userId].filter(function(ts) {
    return (now - ts) < windowMs;
  });
  return loginAttempts[userId].length < maxAttempts;
}

function recordLoginAttempt(userId) {
  if (!loginAttempts[userId]) {
    loginAttempts[userId] = [];
  }
  loginAttempts[userId].push(Date.now());
}

// --- Role hierarchy helper ---
var ROLE_LEVELS = { driver: 1, office: 2, admin: 3 };

function hasRole(userRole, requiredRole) {
  return (ROLE_LEVELS[userRole] || 0) >= (ROLE_LEVELS[requiredRole] || 0);
}

// Middleware
app.use(express.json({ limit: '50mb' }));
app.use(express.urlencoded({ extended: true }));

// --- Auth endpoints (no auth required) ---

// Get active users (for login screen)
app.get('/api/auth/users', function(req, res) {
  var safeUsers = usersData.users.filter(function(u) {
    return u.active !== false;
  }).map(function(u) {
    return { id: u.id, name: u.name, role: u.role };
  });
  res.json(safeUsers);
});

// Login
app.post('/api/auth/login', function(req, res) {
  var userId = req.body.userId;
  var pin = req.body.pin;
  if (!userId || !pin) {
    return res.status(400).json({ error: 'User ID and PIN required' });
  }
  // Rate limit check
  if (!checkRateLimit(userId)) {
    return res.status(429).json({ error: 'Too many login attempts. Try again in 15 minutes.' });
  }
  // Find user
  var user = null;
  for (var i = 0; i < usersData.users.length; i++) {
    if (usersData.users[i].id === userId && usersData.users[i].active !== false) {
      user = usersData.users[i];
      break;
    }
  }
  if (!user) {
    recordLoginAttempt(userId);
    return res.status(401).json({ error: 'Invalid credentials' });
  }
  // Verify PIN
  if (!verifyPin(pin, user.pinHash, user.pinSalt)) {
    recordLoginAttempt(userId);
    return res.status(401).json({ error: 'Invalid credentials' });
  }
  // Create session
  var cookieValue = createSession(user.id, user.role, user.name);
  res.setHeader('Set-Cookie', 'ies_session=' + encodeURIComponent(cookieValue) + '; Path=/; HttpOnly; SameSite=Lax; Max-Age=' + Math.floor(SESSION_MAX_AGE / 1000));
  res.json({ success: true, user: { id: user.id, name: user.name, role: user.role } });
});

// Logout
app.post('/api/auth/logout', function(req, res) {
  var cookies = parseCookies(req);
  var cookieValue = cookies.ies_session;
  if (cookieValue) {
    destroySession(cookieValue);
  }
  res.setHeader('Set-Cookie', 'ies_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0');
  res.json({ success: true });
});

// Get current session info
app.get('/api/auth/me', function(req, res) {
  var cookies = parseCookies(req);
  var cookieValue = cookies.ies_session;
  var session = cookieValue ? validateSession(cookieValue) : null;
  if (!session) {
    return res.status(401).json({ error: 'Not authenticated' });
  }
  res.json({ userId: session.userId, userName: session.userName, role: session.role });
});

// --- Auth + Role middleware ---
app.use(function(req, res, next) {
  // Skip auth for login-related paths
  if (req.path === '/login' || req.path === '/login.html') return next();
  if (req.path === '/api/auth/users' || req.path === '/api/auth/login' || req.path === '/api/auth/logout' || req.path === '/api/auth/me') return next();
  if (req.path === '/api/events') return next(); // SSE endpoint - allow through for real-time updates

  // Skip auth for static assets
  var ext = path.extname(req.path).toLowerCase();
  if (ext === '.js' || ext === '.css' || ext === '.png' || ext === '.jpg' || ext === '.jpeg' || ext === '.gif' || ext === '.ico' || ext === '.woff' || ext === '.woff2' || ext === '.ttf' || ext === '.svg' || ext === '.map') {
    return next();
  }

  // Check session
  var cookies = parseCookies(req);
  var cookieValue = cookies.ies_session;
  var session = cookieValue ? validateSession(cookieValue) : null;

  if (!session) {
    // API requests get 401, page requests get redirect
    if (req.path.indexOf('/api/') === 0) {
      return res.status(401).json({ error: 'Authentication required' });
    }
    return res.redirect('/login');
  }

  // Attach session info to request
  req.userId = session.userId;
  req.userRole = session.role;
  req.userName = session.userName;

  // Role-based access control
  var p = req.path;

  // Admin routes
  if (p.indexOf('/admin') === 0 || p.indexOf('/api/admin/') === 0) {
    if (!hasRole(req.userRole, 'admin')) {
      if (p.indexOf('/api/') === 0) {
        return res.status(403).json({ error: 'Admin access required' });
      }
      return res.redirect('/scan');
    }
    return next();
  }

  // Driver-accessible routes: scan pages, scan API, manifest picker + stub creation, facilities list
  var isManifestPicker = (p === '/api/manifests' && (req.method === 'GET' || req.method === 'POST'));
  var isFacilitiesList = (p === '/api/yard-facilities' && req.method === 'GET');
  if (p.indexOf('/scan') === 0 || p.indexOf('/api/scans') === 0 || p.indexOf('/api/unassigned-scans') === 0 || isManifestPicker || isFacilitiesList) {
    if (!hasRole(req.userRole, 'driver')) {
      if (p.indexOf('/api/') === 0) {
        return res.status(403).json({ error: 'Access denied' });
      }
      return res.redirect('/login');
    }
    return next();
  }

  // Everything else requires office or above
  if (!hasRole(req.userRole, 'office')) {
    if (p.indexOf('/api/') === 0) {
      return res.status(403).json({ error: 'Office access required' });
    }
    // Drivers get redirected to scan page
    if (req.userRole === 'driver') {
      return res.redirect('/scan');
    }
    return res.redirect('/login');
  }

  next();
});

// --- Admin user management endpoints ---

// List all users (admin only - enforced by middleware above)
app.get('/api/admin/users', function(req, res) {
  var safeUsers = usersData.users.map(function(u) {
    return { id: u.id, name: u.name, role: u.role, active: u.active, createdAt: u.createdAt };
  });
  res.json(safeUsers);
});

// Create user (admin only)
app.post('/api/admin/users', function(req, res) {
  var name = (req.body.name || req.body.displayName || '').trim();
  var pin = (req.body.pin || '').trim();
  var role = req.body.role || 'driver';
  if (!name || !pin) {
    return res.status(400).json({ error: 'Name and PIN required' });
  }
  if (pin.length < 4) {
    return res.status(400).json({ error: 'PIN must be at least 4 characters' });
  }
  if (['driver', 'office', 'admin'].indexOf(role) === -1) {
    return res.status(400).json({ error: 'Invalid role. Must be driver, office, or admin.' });
  }
  // Check duplicate name
  var duplicate = false;
  for (var i = 0; i < usersData.users.length; i++) {
    if (usersData.users[i].name.toLowerCase() === name.toLowerCase() && usersData.users[i].active !== false) {
      duplicate = true;
      break;
    }
  }
  if (duplicate) {
    return res.status(400).json({ error: 'A user with that name already exists' });
  }
  var pinData = hashPin(pin);
  var newUser = {
    id: Date.now().toString(),
    name: name,
    role: role,
    pinHash: pinData.hash,
    pinSalt: pinData.salt,
    active: true,
    createdAt: new Date().toISOString()
  };
  usersData.users.push(newUser);
  saveUsers(usersData);
  res.json({ id: newUser.id, name: newUser.name, role: newUser.role, active: newUser.active, createdAt: newUser.createdAt });
});

// Update user (admin only)
app.put('/api/admin/users/:id', function(req, res) {
  var userId = req.params.id;
  var user = null;
  var userIdx = -1;
  for (var i = 0; i < usersData.users.length; i++) {
    if (usersData.users[i].id === userId) {
      user = usersData.users[i];
      userIdx = i;
      break;
    }
  }
  if (!user) {
    return res.status(404).json({ error: 'User not found' });
  }
  if (req.body.name !== undefined) {
    user.name = req.body.name.trim();
  }
  if (req.body.role !== undefined) {
    if (['driver', 'office', 'admin'].indexOf(req.body.role) === -1) {
      return res.status(400).json({ error: 'Invalid role' });
    }
    user.role = req.body.role;
  }
  if (req.body.pin !== undefined && req.body.pin.trim() !== '') {
    if (req.body.pin.trim().length < 4) {
      return res.status(400).json({ error: 'PIN must be at least 4 characters' });
    }
    var pinData = hashPin(req.body.pin.trim());
    user.pinHash = pinData.hash;
    user.pinSalt = pinData.salt;
  }
  if (req.body.active !== undefined) {
    user.active = req.body.active;
  }
  usersData.users[userIdx] = user;
  saveUsers(usersData);
  res.json({ id: user.id, name: user.name, role: user.role, active: user.active, createdAt: user.createdAt });
});

// Delete/deactivate user (admin only)
app.delete('/api/admin/users/:id', function(req, res) {
  var userId = req.params.id;
  for (var i = 0; i < usersData.users.length; i++) {
    if (usersData.users[i].id === userId) {
      usersData.users[i].active = false;
      saveUsers(usersData);
      return res.json({ success: true });
    }
  }
  res.status(404).json({ error: 'User not found' });
});

// SSE connections
var sseClients = [];
app.get('/api/events', function(req, res) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive'
  });
  res.write('data: connected\n\n');
  sseClients.push(res);
  req.on('close', function() {
    sseClients = sseClients.filter(function(c) { return c !== res; });
  });
});

function broadcast(event, payload) {
  var msg = 'event: ' + event + '\ndata: ' + JSON.stringify(payload) + '\n\n';
  sseClients.forEach(function(c) { c.write(msg); });
}

// Get all data
app.get('/api/data', function(req, res) {
  res.json(data);
});

// CRUD for each collection
var collections = ['generators', 'transporters', 'facilities', 'wasteStreams', 'manifests'];

collections.forEach(function(col) {
  // Get all
  app.get('/api/' + col, function(req, res) {
    res.json(data[col] || []);
  });

  // Create
  app.post('/api/' + col, function(req, res) {
    var item = req.body;
    item.id = Date.now().toString();
    item.createdAt = new Date().toISOString();
    if (!data[col]) data[col] = [];
    data[col].push(item);
    saveData(data);
    broadcast('update', { collection: col, action: 'create', item: item });
    res.json(item);
  });

  // Update
  app.put('/api/' + col + '/:id', function(req, res) {
    var idx = -1;
    for (var i = 0; i < (data[col] || []).length; i++) {
      if (data[col][i].id === req.params.id) { idx = i; break; }
    }
    if (idx === -1) return res.status(404).json({ error: 'Not found' });
    data[col][idx] = Object.assign({}, data[col][idx], req.body);
    saveData(data);
    broadcast('update', { collection: col, action: 'update', item: data[col][idx] });
    res.json(data[col][idx]);
  });

  // Delete single
  app.delete('/api/' + col + '/:id', function(req, res) {
    var before = (data[col] || []).length;
    data[col] = (data[col] || []).filter(function(item) { return item.id !== req.params.id; });
    if (data[col].length === before) return res.status(404).json({ error: 'Not found' });
    saveData(data);
    broadcast('update', { collection: col, action: 'delete', id: req.params.id });
    res.json({ success: true });
  });
});

// Helper: mark a manifest as printed (status -> completed)
function fileManifestAsPrinted(manifestId) {
  var manifests = data.manifests || [];
  for (var i = 0; i < manifests.length; i++) {
    if (manifests[i].id === manifestId) {
      if (!manifests[i].printHistory) manifests[i].printHistory = [];
      manifests[i].printHistory.push({ printedAt: new Date().toISOString() });
      manifests[i].lastPrintedAt = new Date().toISOString();
      manifests[i].status = 'completed';
      saveData(data);
      broadcast('update', { collection: 'manifests', action: 'update', item: manifests[i] });
      return manifests[i];
    }
  }
  return null;
}

// Helper: mark a BOL as printed (status -> completed)
function fileBolAsPrinted(bolId) {
  var bols = data.bols || [];
  for (var i = 0; i < bols.length; i++) {
    if (bols[i].id === bolId) {
      if (!bols[i].printHistory) bols[i].printHistory = [];
      bols[i].printHistory.push({ printedAt: new Date().toISOString() });
      bols[i].lastPrintedAt = new Date().toISOString();
      bols[i].status = 'completed';
      saveData(data);
      return bols[i];
    }
  }
  return null;
}

// Parse per-field offsets from base64-encoded fo query param
function parseFieldOffsets(req) {
  var fo = req.query.fo;
  if (!fo) return {};
  try {
    var decoded = JSON.parse(Buffer.from(decodeURIComponent(fo), 'base64').toString('utf8'));
    // Convert short keys {r,c} to {row,col}
    var result = {};
    var keys = Object.keys(decoded);
    for (var i = 0; i < keys.length; i++) {
      result[keys[i]] = { row: decoded[keys[i]].r || 0, col: decoded[keys[i]].c || 0 };
    }
    return result;
  } catch(e) { return {}; }
}

// Apply per-field offsets to a MAP object (modifies in place, so pass a copy)
function applyFieldOffsets(MAP, fieldOffsets) {
  var keys = Object.keys(fieldOffsets);
  for (var i = 0; i < keys.length; i++) {
    var fk = keys[i];
    if (MAP[fk]) {
      MAP[fk] = { row: (MAP[fk].row || 0) + (fieldOffsets[fk].row || 0), col: (MAP[fk].col || 0) + (fieldOffsets[fk].col || 0) };
    }
  }
}

// Parse per-field offsets for continuation (22A) pages from fo22a query param
function parseFieldOffsets22a(req) {
  var fo = req.query.fo22a;
  if (!fo) return {};
  try {
    var decoded = JSON.parse(Buffer.from(decodeURIComponent(fo), 'base64').toString('utf8'));
    var result = {};
    var keys = Object.keys(decoded);
    for (var i = 0; i < keys.length; i++) {
      result[keys[i]] = { row: decoded[keys[i]].r || 0, col: decoded[keys[i]].c || 0 };
    }
    return result;
  } catch(e) { return {}; }
}

// Apply per-field offsets to a 22A continuation MAP (handles both .row and .rowOffset fields)
function applyFieldOffsets22a(contMap, fieldOffsets) {
  var keys = Object.keys(fieldOffsets);
  for (var i = 0; i < keys.length; i++) {
    var fk = keys[i];
    if (contMap[fk]) {
      var orig = contMap[fk];
      var newEntry = {};
      var okeys = Object.keys(orig);
      for (var j = 0; j < okeys.length; j++) { newEntry[okeys[j]] = orig[okeys[j]]; }
      if (typeof newEntry.row === 'number') {
        newEntry.row += (fieldOffsets[fk].row || 0);
      } else if (typeof newEntry.rowOffset === 'number') {
        newEntry.rowOffset += (fieldOffsets[fk].row || 0);
      }
      if (typeof newEntry.col === 'number') {
        newEntry.col += (fieldOffsets[fk].col || 0);
      }
      contMap[fk] = newEntry;
    }
  }
}

// Waste Streams routes (HTML uses /api/waste-streams with hyphen)
app.get('/api/waste-streams', function(req, res) { res.json(data.wasteStreams || []); });
app.post('/api/waste-streams', function(req, res) {
  var item = req.body; item.id = Date.now().toString(); item.createdAt = new Date().toISOString();
  if (!data.wasteStreams) data.wasteStreams = [];
  data.wasteStreams.push(item); saveData(data);
  broadcast('update', { collection: 'wasteStreams', action: 'create', item: item }); res.json(item);
});
app.put('/api/waste-streams/:id', function(req, res) {
  var idx = -1;
  for (var i = 0; i < (data.wasteStreams || []).length; i++) { if (data.wasteStreams[i].id === req.params.id) { idx = i; break; } }
  if (idx === -1) return res.status(404).json({ error: 'Not found' });
  data.wasteStreams[idx] = Object.assign({}, data.wasteStreams[idx], req.body); saveData(data);
  broadcast('update', { collection: 'wasteStreams', action: 'update', item: data.wasteStreams[idx] }); res.json(data.wasteStreams[idx]);
});
app.delete('/api/waste-streams/:id', function(req, res) {
  var before = (data.wasteStreams || []).length;
  data.wasteStreams = (data.wasteStreams || []).filter(function(item) { return item.id !== req.params.id; });
  if (data.wasteStreams.length === before) return res.status(404).json({ error: 'Not found' });
  saveData(data); broadcast('update', { collection: 'wasteStreams', action: 'delete', id: req.params.id }); res.json({ success: true });
});

// ===== PROFILES (stored PDFs) =====
// List all stored profiles
app.get('/api/profiles', function(req, res) {
  res.json(data.profiles || []);
});

// Serve a profile PDF file
app.get('/api/profiles/:id/pdf', function(req, res) {
  var profile = null;
  for (var i = 0; i < (data.profiles || []).length; i++) {
    if (data.profiles[i].id === req.params.id) { profile = data.profiles[i]; break; }
  }
  if (!profile) return res.status(404).json({ error: 'Profile not found' });
  var filePath = path.join(PROFILES_DIR, profile.filename);
  if (!fs.existsSync(filePath)) return res.status(404).json({ error: 'PDF file not found' });
  res.setHeader('Content-Type', 'application/pdf');
  res.setHeader('Content-Disposition', 'inline; filename="' + profile.originalName + '"');
  fs.createReadStream(filePath).pipe(res);
});

// Delete a stored profile
app.delete('/api/profiles/:id', function(req, res) {
  var idx = -1;
  for (var i = 0; i < (data.profiles || []).length; i++) {
    if (data.profiles[i].id === req.params.id) { idx = i; break; }
  }
  if (idx === -1) return res.status(404).json({ error: 'Not found' });
  var profile = data.profiles[idx];
  // Delete the PDF file
  var filePath = path.join(PROFILES_DIR, profile.filename);
  try { fs.unlinkSync(filePath); } catch (e) {}
  data.profiles.splice(idx, 1);
  saveData(data);
  broadcast('update', { collection: 'profiles', action: 'delete', id: req.params.id });
  res.json({ success: true });
});

// Merge/move profiles from one generator to another
app.post('/api/profiles/merge', function(req, res) {
  var fromGen = req.body.from;
  var toGen = req.body.to;
  if (!fromGen || !toGen) return res.status(400).json({ error: 'Both "from" and "to" generator names required' });
  var count = 0;
  for (var i = 0; i < (data.profiles || []).length; i++) {
    if (data.profiles[i].generatorName === fromGen) {
      data.profiles[i].generatorName = toGen;
      count++;
    }
  }
  if (count === 0) return res.status(404).json({ error: 'No profiles found for generator "' + fromGen + '"' });
  saveData(data);
  broadcast('update', { collection: 'profiles', action: 'merge' });
  res.json({ success: true, moved: count });
});

// Helper: save an imported profile PDF
function saveProfilePDF(reqFile, profileId, source, wasteStreamName, generatorName, originalFilename) {
  var ext = path.extname(originalFilename || reqFile.originalname || '.pdf');
  var safeFilename = profileId + '-' + Date.now() + ext;
  var destPath = path.join(PROFILES_DIR, safeFilename);
  fs.copyFileSync(reqFile.path, destPath);
  var profileRecord = {
    id: Date.now().toString(),
    profileId: profileId,
    source: source,
    wasteStreamName: wasteStreamName,
    generatorName: generatorName,
    originalName: originalFilename || reqFile.originalname || 'profile.pdf',
    filename: safeFilename,
    fileSize: reqFile.size || 0,
    importedAt: new Date().toISOString()
  };
  if (!data.profiles) data.profiles = [];
  data.profiles.push(profileRecord);
  saveData(data);
  broadcast('update', { collection: 'profiles', action: 'create', item: profileRecord });
  return profileRecord;
}

// Delete ALL generators
app.delete('/api/generators', function(req, res) {
  var count = data.generators.length;
  data.generators = [];
  saveData(data);
  broadcast('update', { collection: 'generators', action: 'clearAll' });
  res.json({ success: true, deleted: count });
});

// QuickBooks Import
app.post('/api/import/quickbooks', upload.single('file'), function(req, res) {
  try {
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });
    var workbook = XLSX.readFile(req.file.path);
    var sheetName = workbook.SheetNames[0];
    var sheet = workbook.Sheets[sheetName];
    var rows = XLSX.utils.sheet_to_json(sheet, { header: 1 });

    // Find the header row (look for "Customer full name" or similar)
    var headerRowIdx = -1;
    var headers = [];
    for (var r = 0; r < Math.min(rows.length, 10); r++) {
      var row = rows[r];
      if (!row) continue;
      for (var c = 0; c < row.length; c++) {
        var cell = String(row[c] || '').toLowerCase().trim();
        if (cell.indexOf('customer') !== -1 && cell.indexOf('name') !== -1) {
          headerRowIdx = r;
          headers = row.map(function(h) { return String(h || '').trim(); });
          break;
        }
      }
      if (headerRowIdx !== -1) break;
    }

    if (headerRowIdx === -1) {
      return res.status(400).json({ error: 'Could not find header row with Customer name column' });
    }

    // Flexible column finder
    function findCol(keywords) {
      for (var i = 0; i < headers.length; i++) {
        var h = headers[i].toLowerCase();
        var match = true;
        for (var k = 0; k < keywords.length; k++) {
          if (h.indexOf(keywords[k].toLowerCase()) === -1) { match = false; break; }
        }
        if (match) return i;
      }
      return -1;
    }

    var nameCol = findCol(['customer', 'name']);
    var phoneCol = findCol(['phone']);
    var billCol = findCol(['bill']);
    var shipCol = findCol(['ship']);
    var epaCol = findCol(['epa']);

    // Parse address string like "4780 E Carmen Ave Fresno CA 93702"
    function parseAddress(addr) {
      if (!addr) return { street: '', city: '', state: '', zip: '' };
      var str = String(addr).trim();
      var parts = str.split(',');
      if (parts.length >= 2) {
        var street = parts[0].trim();
        var rest = parts.slice(1).join(',').trim();
        var stateZipMatch = rest.match(/\s*([A-Za-z]{2})\s+(\d{5}(-\d{4})?)\s*$/);
        if (stateZipMatch) {
          var city = rest.substring(0, rest.length - stateZipMatch[0].length).trim().replace(/,\s*$/, '');
          return { street: street, city: city, state: stateZipMatch[1].toUpperCase(), zip: stateZipMatch[2] };
        }
        var fallback = rest.match(/^(.+?)\s+([A-Za-z]{2})\s+(\d{5}(-\d{4})?)/);
        if (fallback) {
          return { street: street, city: fallback[1].trim(), state: fallback[2].toUpperCase(), zip: fallback[3] };
        }
        return { street: street, city: rest, state: '', zip: '' };
      }
      var noComma = str.match(/^(.+?)\s+([A-Za-z]+)\s+([A-Za-z]{2})\s+(\d{5}(-\d{4})?)$/);
      if (noComma) {
        return { street: noComma[1], city: noComma[2], state: noComma[3].toUpperCase(), zip: noComma[4] };
      }
      return { street: str, city: '', state: '', zip: '' };
    }

    var imported = 0;
    var skipped = 0;
    var batchId = 'import_' + Date.now();
    for (var r2 = headerRowIdx + 1; r2 < rows.length; r2++) {
      var dataRow = rows[r2];
      if (!dataRow || !dataRow[nameCol]) continue;
      var name = String(dataRow[nameCol] || '').trim();
      if (!name) continue;

      var exists = false;
      for (var d = 0; d < data.generators.length; d++) {
        if (data.generators[d].name === name) { exists = true; break; }
      }
      if (exists) { skipped++; continue; }

      var phone = phoneCol !== -1 ? String(dataRow[phoneCol] || '').trim() : '';
      var billAddr = billCol !== -1 ? parseAddress(dataRow[billCol]) : { street: '', city: '', state: '', zip: '' };
      var shipAddr = shipCol !== -1 ? parseAddress(dataRow[shipCol]) : { street: '', city: '', state: '', zip: '' };
      var epaId = epaCol !== -1 ? String(dataRow[epaCol] || '').trim() : '';

      data.generators.push({
        id: Date.now().toString() + '_' + r2,
        name: name,
        epaId: epaId,
        phone: phone,
        contactName: '',
        emergencyPhone: '',
        mailAddress: billAddr.street,
        mailCity: billAddr.city,
        mailState: billAddr.state,
        mailZip: billAddr.zip,
        siteAddress: shipAddr.street,
        city: shipAddr.city,
        state: shipAddr.state,
        zip: shipAddr.zip,
        createdAt: new Date().toISOString(),
        _importBatchId: batchId
      });
      imported++;
    }

    // Track import batch
    if (!data._importBatches) data._importBatches = [];
    if (imported > 0) {
      data._importBatches.push({
        id: batchId,
        type: 'generators',
        count: imported,
        skipped: skipped,
        importedAt: new Date().toISOString(),
        description: 'QuickBooks generators'
      });
    }

    saveData(data);
    broadcast('update', { collection: 'generators', action: 'import' });
    try { fs.unlinkSync(req.file.path); } catch (e) {}

    res.json({
      success: true,
      imported: imported,
      skipped: skipped,
      batchId: batchId,
      total: data.generators.length,
      columns: { name: nameCol, phone: phoneCol, bill: billCol, ship: shipCol, epa: epaCol },
      headers: headers
    });
  } catch (err) {
    console.error('Import error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// BULK IMPORT - Generic CSV/Excel for Transporters, Facilities, Profiles
// ============================================================

// Helper: flexible column finder for import
function findImportCol(headers, keywords) {
  for (var i = 0; i < headers.length; i++) {
    var h = headers[i].toLowerCase();
    var match = true;
    for (var k = 0; k < keywords.length; k++) {
      if (h.indexOf(keywords[k].toLowerCase()) === -1) { match = false; break; }
    }
    if (match) return i;
  }
  return -1;
}

// Helper: parse address string
function parseImportAddress(addr) {
  if (!addr) return { street: '', city: '', state: '', zip: '' };
  var str = String(addr).trim();
  var parts = str.split(',');
  if (parts.length >= 3) {
    var street = parts[0].trim();
    var city = parts[1].trim();
    var rest = parts.slice(2).join(',').trim();
    var szMatch = rest.match(/([A-Za-z]{2})\s+(\d{5}(-\d{4})?)/);
    if (szMatch) return { street: street, city: city, state: szMatch[1].toUpperCase(), zip: szMatch[2] };
    return { street: street, city: city, state: rest.replace(/\d/g,'').trim(), zip: rest.replace(/[^\d-]/g,'').trim() };
  }
  if (parts.length === 2) {
    var szMatch2 = parts[1].trim().match(/([A-Za-z]{2})\s+(\d{5}(-\d{4})?)/);
    if (szMatch2) return { street: parts[0].trim(), city: '', state: szMatch2[1].toUpperCase(), zip: szMatch2[2] };
  }
  var noComma = str.match(/^(.+?),?\s+([A-Za-z]+),?\s+([A-Za-z]{2})\s+(\d{5}(-\d{4})?)$/);
  if (noComma) return { street: noComma[1], city: noComma[2], state: noComma[3].toUpperCase(), zip: noComma[4] };
  return { street: str, city: '', state: '', zip: '' };
}

// Bulk import transporters
app.post('/api/import/transporters', upload.single('file'), function(req, res) {
  try {
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });
    var workbook = XLSX.readFile(req.file.path);
    var sheet = workbook.Sheets[workbook.SheetNames[0]];
    var rows = XLSX.utils.sheet_to_json(sheet, { header: 1 });

    // Find header row
    var headerRowIdx = 0;
    var headers = (rows[0] || []).map(function(h) { return String(h || '').trim(); });
    for (var r = 0; r < Math.min(rows.length, 10); r++) {
      var row = rows[r] || [];
      for (var c = 0; c < row.length; c++) {
        var cell = String(row[c] || '').toLowerCase();
        if (cell.indexOf('name') !== -1 || cell.indexOf('transporter') !== -1 || cell.indexOf('company') !== -1) {
          headerRowIdx = r;
          headers = row.map(function(h) { return String(h || '').trim(); });
          break;
        }
      }
    }

    var nameCol = findImportCol(headers, ['name']);
    if (nameCol === -1) nameCol = findImportCol(headers, ['company']);
    if (nameCol === -1) nameCol = findImportCol(headers, ['transporter']);
    if (nameCol === -1) nameCol = 0;
    var epaCol = findImportCol(headers, ['epa']);
    var phoneCol = findImportCol(headers, ['phone']);
    var addressCol = findImportCol(headers, ['address']);
    if (addressCol === -1) addressCol = findImportCol(headers, ['street']);
    var cityCol = findImportCol(headers, ['city']);
    var stateCol = findImportCol(headers, ['state']);
    var zipCol = findImportCol(headers, ['zip']);

    var imported = 0; var skipped = 0;
    var batchId = 'import_' + Date.now();
    for (var r2 = headerRowIdx + 1; r2 < rows.length; r2++) {
      var dataRow = rows[r2];
      if (!dataRow || !dataRow[nameCol]) continue;
      var name = String(dataRow[nameCol] || '').trim();
      if (!name) continue;
      var exists = false;
      for (var d = 0; d < (data.transporters || []).length; d++) {
        if ((data.transporters[d].name || '').toLowerCase() === name.toLowerCase()) { exists = true; break; }
      }
      if (exists) { skipped++; continue; }

      var addr = addressCol !== -1 ? String(dataRow[addressCol] || '').trim() : '';
      var city = cityCol !== -1 ? String(dataRow[cityCol] || '').trim() : '';
      var state = stateCol !== -1 ? String(dataRow[stateCol] || '').trim() : '';
      var zip = zipCol !== -1 ? String(dataRow[zipCol] || '').trim() : '';
      if (!city && !state && addr) { var pa = parseImportAddress(addr); addr = pa.street; city = pa.city; state = pa.state; zip = pa.zip; }

      if (!data.transporters) data.transporters = [];
      data.transporters.push({
        id: Date.now().toString() + '_t' + r2,
        name: name,
        epaId: epaCol !== -1 ? String(dataRow[epaCol] || '').trim() : '',
        phone: phoneCol !== -1 ? String(dataRow[phoneCol] || '').trim() : '',
        siteAddress: addr, city: city, state: state, zip: zip,
        createdAt: new Date().toISOString(),
        _importBatchId: batchId
      });
      imported++;
    }

    if (!data._importBatches) data._importBatches = [];
    if (imported > 0) {
      data._importBatches.push({ id: batchId, type: 'transporters', count: imported, skipped: skipped, importedAt: new Date().toISOString(), description: 'Bulk transporters' });
    }
    saveData(data);
    broadcast('update', { collection: 'transporters', action: 'import' });
    try { fs.unlinkSync(req.file.path); } catch (e) {}
    res.json({ success: true, imported: imported, skipped: skipped, batchId: batchId });
  } catch (err) { console.error('Import transporters error:', err); res.status(500).json({ error: err.message }); }
});

// Bulk import facilities (TSDFs)
app.post('/api/import/facilities', upload.single('file'), function(req, res) {
  try {
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });
    var workbook = XLSX.readFile(req.file.path);
    var sheet = workbook.Sheets[workbook.SheetNames[0]];
    var rows = XLSX.utils.sheet_to_json(sheet, { header: 1 });

    var headerRowIdx = 0;
    var headers = (rows[0] || []).map(function(h) { return String(h || '').trim(); });
    for (var r = 0; r < Math.min(rows.length, 10); r++) {
      var row = rows[r] || [];
      for (var c = 0; c < row.length; c++) {
        var cell = String(row[c] || '').toLowerCase();
        if (cell.indexOf('name') !== -1 || cell.indexOf('facility') !== -1 || cell.indexOf('tsdf') !== -1) {
          headerRowIdx = r;
          headers = row.map(function(h) { return String(h || '').trim(); });
          break;
        }
      }
    }

    var nameCol = findImportCol(headers, ['name']);
    if (nameCol === -1) nameCol = findImportCol(headers, ['facility']);
    if (nameCol === -1) nameCol = findImportCol(headers, ['tsdf']);
    if (nameCol === -1) nameCol = 0;
    var epaCol = findImportCol(headers, ['epa']);
    var phoneCol = findImportCol(headers, ['phone']);
    var addressCol = findImportCol(headers, ['address']);
    if (addressCol === -1) addressCol = findImportCol(headers, ['street']);
    var cityCol = findImportCol(headers, ['city']);
    var stateCol = findImportCol(headers, ['state']);
    var zipCol = findImportCol(headers, ['zip']);

    var imported = 0; var skipped = 0;
    var batchId = 'import_' + Date.now();
    for (var r2 = headerRowIdx + 1; r2 < rows.length; r2++) {
      var dataRow = rows[r2];
      if (!dataRow || !dataRow[nameCol]) continue;
      var name = String(dataRow[nameCol] || '').trim();
      if (!name) continue;
      var exists = false;
      for (var d = 0; d < (data.facilities || []).length; d++) {
        if ((data.facilities[d].name || '').toLowerCase() === name.toLowerCase()) { exists = true; break; }
      }
      if (exists) { skipped++; continue; }

      var addr = addressCol !== -1 ? String(dataRow[addressCol] || '').trim() : '';
      var city = cityCol !== -1 ? String(dataRow[cityCol] || '').trim() : '';
      var state = stateCol !== -1 ? String(dataRow[stateCol] || '').trim() : '';
      var zip = zipCol !== -1 ? String(dataRow[zipCol] || '').trim() : '';
      if (!city && !state && addr) { var pa = parseImportAddress(addr); addr = pa.street; city = pa.city; state = pa.state; zip = pa.zip; }

      if (!data.facilities) data.facilities = [];
      data.facilities.push({
        id: Date.now().toString() + '_f' + r2,
        name: name,
        epaId: epaCol !== -1 ? String(dataRow[epaCol] || '').trim() : '',
        phone: phoneCol !== -1 ? String(dataRow[phoneCol] || '').trim() : '',
        siteAddress: addr, city: city, state: state, zip: zip,
        createdAt: new Date().toISOString(),
        _importBatchId: batchId
      });
      imported++;
    }

    if (!data._importBatches) data._importBatches = [];
    if (imported > 0) {
      data._importBatches.push({ id: batchId, type: 'facilities', count: imported, skipped: skipped, importedAt: new Date().toISOString(), description: 'Bulk facilities/TSDFs' });
    }
    saveData(data);
    broadcast('update', { collection: 'facilities', action: 'import' });
    try { fs.unlinkSync(req.file.path); } catch (e) {}
    res.json({ success: true, imported: imported, skipped: skipped, batchId: batchId });
  } catch (err) { console.error('Import facilities error:', err); res.status(500).json({ error: err.message }); }
});

// Bulk import waste streams (profiles from CSV/Excel)
app.post('/api/import/waste-streams-bulk', upload.single('file'), function(req, res) {
  try {
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });
    var workbook = XLSX.readFile(req.file.path);
    var sheet = workbook.Sheets[workbook.SheetNames[0]];
    var rows = XLSX.utils.sheet_to_json(sheet, { header: 1 });

    var headerRowIdx = 0;
    var headers = (rows[0] || []).map(function(h) { return String(h || '').trim(); });
    for (var r = 0; r < Math.min(rows.length, 10); r++) {
      var row = rows[r] || [];
      for (var c = 0; c < row.length; c++) {
        var cell = String(row[c] || '').toLowerCase();
        if (cell.indexOf('profile') !== -1 || cell.indexOf('waste') !== -1 || cell.indexOf('name') !== -1 || cell.indexOf('generator') !== -1 || cell.indexOf('dot') !== -1 || cell.indexOf('description') !== -1) {
          headerRowIdx = r;
          headers = row.map(function(h) { return String(h || '').trim(); });
          break;
        }
      }
    }

    // Try to find columns flexibly
    var nameCol = findImportCol(headers, ['name']);
    if (nameCol === -1) nameCol = findImportCol(headers, ['waste']);
    var profileIdCol = findImportCol(headers, ['profile']);
    if (profileIdCol === -1) profileIdCol = findImportCol(headers, ['id']);
    var genNameCol = findImportCol(headers, ['generator']);
    var epaCol = findImportCol(headers, ['epa']);
    var descCol = findImportCol(headers, ['description']);
    if (descCol === -1) descCol = findImportCol(headers, ['dot']);
    if (descCol === -1) descCol = findImportCol(headers, ['shipping']);
    var codesCol = findImportCol(headers, ['code']);
    if (codesCol === -1) codesCol = findImportCol(headers, ['hazardous']);
    var stateCodesCol = findImportCol(headers, ['state']);

    var imported = 0; var skipped = 0;
    var batchId = 'import_' + Date.now();
    for (var r2 = headerRowIdx + 1; r2 < rows.length; r2++) {
      var dataRow = rows[r2];
      if (!dataRow) continue;

      // Build a name from available data
      var wsName = nameCol !== -1 ? String(dataRow[nameCol] || '').trim() : '';
      var profileId = profileIdCol !== -1 ? String(dataRow[profileIdCol] || '').trim() : '';
      var desc = descCol !== -1 ? String(dataRow[descCol] || '').trim() : '';
      var genName = genNameCol !== -1 ? String(dataRow[genNameCol] || '').trim() : '';

      // Need at least a name or profileId
      if (!wsName && !profileId && !desc) continue;
      if (!wsName) wsName = profileId ? (profileId + (genName ? ' - ' + genName : '')) : desc.substring(0, 60);

      // Check for duplicate by name or profileId
      var exists = false;
      for (var d = 0; d < (data.wasteStreams || []).length; d++) {
        if ((data.wasteStreams[d].name || '').toLowerCase() === wsName.toLowerCase()) { exists = true; break; }
        if (profileId && (data.wasteStreams[d].profileId || '') === profileId) { exists = true; break; }
      }
      if (exists) { skipped++; continue; }

      var wasteStream = {
        id: Date.now().toString() + '_ws' + r2,
        name: wsName,
        profileId: profileId,
        generatorName: genName,
        generatorEpaId: epaCol !== -1 ? String(dataRow[epaCol] || '').trim() : '',
        dotDescription: desc,
        wasteCodes: codesCol !== -1 ? String(dataRow[codesCol] || '').trim() : '',
        stateCodes: stateCodesCol !== -1 ? String(dataRow[stateCodesCol] || '').trim() : '',
        createdAt: new Date().toISOString(),
        _importBatchId: batchId
      };

      if (!data.wasteStreams) data.wasteStreams = [];
      data.wasteStreams.push(wasteStream);

      // Auto-link to matching generator
      if (typeof autoLinkWasteStreamToGenerator === 'function') {
        autoLinkWasteStreamToGenerator(wasteStream);
      }
      imported++;
    }

    if (!data._importBatches) data._importBatches = [];
    if (imported > 0) {
      data._importBatches.push({ id: batchId, type: 'wasteStreams', count: imported, skipped: skipped, importedAt: new Date().toISOString(), description: 'Bulk waste streams' });
    }
    saveData(data);
    broadcast('update', { collection: 'wasteStreams', action: 'import' });
    try { fs.unlinkSync(req.file.path); } catch (e) {}
    res.json({ success: true, imported: imported, skipped: skipped, batchId: batchId });
  } catch (err) { console.error('Import waste streams error:', err); res.status(500).json({ error: err.message }); }
});

// Get import batches
app.get('/api/import-batches', function(req, res) {
  res.json(data._importBatches || []);
});

// Undo (delete) an import batch
app.delete('/api/import-batches/:batchId', function(req, res) {
  var batchId = req.params.batchId;
  var batch = null;
  var batches = data._importBatches || [];
  for (var i = 0; i < batches.length; i++) {
    if (batches[i].id === batchId) { batch = batches[i]; break; }
  }
  if (!batch) return res.status(404).json({ error: 'Import batch not found' });

  var collection = batch.type;
  var before = (data[collection] || []).length;
  data[collection] = (data[collection] || []).filter(function(item) {
    return item._importBatchId !== batchId;
  });
  var removed = before - (data[collection] || []).length;

  // Remove the batch record
  data._importBatches = batches.filter(function(b) { return b.id !== batchId; });

  saveData(data);
  broadcast('update', { collection: collection, action: 'import-undo' });
  res.json({ success: true, removed: removed, collection: collection });
});

// One-time backfill: link existing imported profiles to generators
// Uses the profiles table (which has generatorName) to find matching waste streams and generators
(function backfillProfileLinks() {
  var profiles = data.profiles || [];
  var generators = data.generators || [];
  var wasteStreams = data.wasteStreams || [];
  var changed = false;
  for (var pi = 0; pi < profiles.length; pi++) {
    var prof = profiles[pi];
    if (!prof.generatorName) continue;
    var profGenLower = prof.generatorName.toLowerCase().trim();
    // Find the matching generator by name (case-insensitive)
    var matchedGen = null;
    for (var gi = 0; gi < generators.length; gi++) {
      if (generators[gi].name && generators[gi].name.toLowerCase().trim() === profGenLower) {
        matchedGen = generators[gi]; break;
      }
    }
    if (!matchedGen) continue;
    // Find the waste stream by name matching the profile's wasteStreamName
    var matchedWs = null;
    for (var wi = 0; wi < wasteStreams.length; wi++) {
      if (wasteStreams[wi].name && wasteStreams[wi].name === prof.wasteStreamName) {
        matchedWs = wasteStreams[wi]; break;
      }
    }
    if (!matchedWs) continue;
    // Also backfill generatorName on the waste stream if missing
    if (!matchedWs.generatorName && prof.generatorName) {
      matchedWs.generatorName = prof.generatorName;
      changed = true;
    }
    // Link waste stream to generator's profileIds
    if (!matchedGen.profileIds) matchedGen.profileIds = [];
    if (matchedGen.profileIds.indexOf(matchedWs.id) < 0) {
      matchedGen.profileIds.push(matchedWs.id);
      changed = true;
      console.log('Backfill: linked "' + matchedWs.name + '" to generator "' + matchedGen.name + '"');
    }
  }
  if (changed) saveData(data);
})();

// Manual re-link endpoint - triggers the backfill on demand
app.post('/api/relink-profiles', function(req, res) {
  var profiles = data.profiles || [];
  var generators = data.generators || [];
  var wasteStreams = data.wasteStreams || [];
  var linked = 0;
  for (var pi = 0; pi < profiles.length; pi++) {
    var prof = profiles[pi];
    if (!prof.generatorName) continue;
    var profGenLower = prof.generatorName.toLowerCase().trim();
    var matchedGen = null;
    for (var gi = 0; gi < generators.length; gi++) {
      if (generators[gi].name && generators[gi].name.toLowerCase().trim() === profGenLower) {
        matchedGen = generators[gi]; break;
      }
    }
    if (!matchedGen) continue;
    var matchedWs = null;
    for (var wi = 0; wi < wasteStreams.length; wi++) {
      if (wasteStreams[wi].name && wasteStreams[wi].name === prof.wasteStreamName) {
        matchedWs = wasteStreams[wi]; break;
      }
    }
    if (!matchedWs) continue;
    if (!matchedWs.generatorName && prof.generatorName) {
      matchedWs.generatorName = prof.generatorName;
    }
    if (!matchedGen.profileIds) matchedGen.profileIds = [];
    if (matchedGen.profileIds.indexOf(matchedWs.id) < 0) {
      matchedGen.profileIds.push(matchedWs.id);
      linked++;
    }
  }
  if (linked > 0) saveData(data);
  res.json({ success: true, linked: linked });
});

// Auto-link a waste stream to its matching generator by EPA ID or name (case-insensitive)
function autoLinkWasteStreamToGenerator(ws) {
  if (!ws || !data.generators) return;
  var matchedGen = null;
  // First try EPA ID match (most reliable)
  if (ws.generatorEpaId) {
    for (var i = 0; i < data.generators.length; i++) {
      if (data.generators[i].epaId && data.generators[i].epaId.toUpperCase() === ws.generatorEpaId.toUpperCase()) {
        matchedGen = data.generators[i]; break;
      }
    }
  }
  // Fallback: match by generator name (case-insensitive)
  if (!matchedGen && ws.generatorName) {
    var wsGenLower = ws.generatorName.toLowerCase().trim();
    for (var j = 0; j < data.generators.length; j++) {
      if (data.generators[j].name && data.generators[j].name.toLowerCase().trim() === wsGenLower) {
        matchedGen = data.generators[j]; break;
      }
    }
  }
  if (matchedGen) {
    if (!matchedGen.profileIds) matchedGen.profileIds = [];
    if (matchedGen.profileIds.indexOf(ws.id) < 0) {
      matchedGen.profileIds.push(ws.id);
      console.log('Auto-linked waste stream "' + ws.name + '" to generator "' + matchedGen.name + '"');
    }
  }
}

// Waste Profile PDF Import
app.post('/api/import/waste-profile', upload.single('file'), function(req, res) {
  try {
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });
    var buffer = fs.readFileSync(req.file.path);
    pdfParse(buffer).then(function(pdfData) {
      var text = pdfData.text;
      var lines = text.split('\n').map(function(l) { return l.trim(); });
      var fullText = text;

      // Helper: find text after a label
      function findAfter(label) {
        var idx = fullText.indexOf(label);
        if (idx === -1) return '';
        var after = fullText.substring(idx + label.length);
        // Get text until next newline or next label-like pattern
        var match = after.match(/^\s*:?\s*([^\n]*)/);
        return match ? match[1].trim() : '';
      }

      // Helper: find text between two labels
      function findBetween(startLabel, endLabel) {
        var startIdx = fullText.indexOf(startLabel);
        if (startIdx === -1) return '';
        var after = fullText.substring(startIdx + startLabel.length);
        var endIdx = endLabel ? after.indexOf(endLabel) : after.indexOf('\n');
        if (endIdx === -1) endIdx = Math.min(after.length, 200);
        return after.substring(0, endIdx).trim().replace(/^\s*:?\s*/, '');
      }

      // ===== DETECT EWS PROFILE FORMAT =====
      var isEWS = fullText.indexOf('Environmental Waste Solution') !== -1 || fullText.indexOf('EWS') !== -1 && fullText.indexOf('GENERATOR WASTE PROFILE SHEET') !== -1;

      if (isEWS) {
        console.log('Detected EWS profile format');

        // Profile Number - just need "EWS" + the numbers after it (e.g. EWS41291)
        var ewsProfileId = '';
        // First try: collapse all spaces/underscores from the full text and look for EWS followed by digits
        var collapsed = fullText.replace(/[\s_]+/g, '');
        var ewsNumMatch = collapsed.match(/EWS(\d{3,})/i);
        if (ewsNumMatch) {
          ewsProfileId = 'EWS' + ewsNumMatch[1];
        }
        // Fallback: check near Profile Number label
        if (!ewsProfileId) {
          var pidLine = fullText.match(/Profile Number[:\s]+([^\n]+)/i);
          if (pidLine) {
            var pidCollapsed = pidLine[1].replace(/[\s_]+/g, '');
            var pidNumMatch = pidCollapsed.match(/EWS(\d{3,})/i);
            if (pidNumMatch) ewsProfileId = 'EWS' + pidNumMatch[1];
          }
        }

        // Generator info
        var ewsGenName = '';
        var gnMatch = fullText.match(/Generator Name[:\s]+([^\n]+)/i);
        if (gnMatch) ewsGenName = gnMatch[1].trim();

        var ewsEpaId = '';
        // EPA ID may be on same line or a few lines below the label
        var epaMatch = fullText.match(/EPA Identification Number[:\s]+([A-Z]{2}[A-Z0-9]{8,})/i);
        if (epaMatch) {
          ewsEpaId = epaMatch[1].trim();
        } else {
          // Look for standalone EPA ID pattern (2 letters + 9+ alphanumeric) near the label
          var epaBlock = fullText.match(/EPA Identification Number[\s\S]{0,200}/i);
          if (epaBlock) {
            var epaLineMatch = epaBlock[0].match(/\b([A-Z]{2}[A-Z0-9]{8,12})\b/);
            if (epaLineMatch) ewsEpaId = epaLineMatch[1].trim();
          }
        }

        // Is EPA Hazardous Waste?
        var ewsIsHaz = false;
        var hazMatch = fullText.match(/US EPA HAZARDOUS WASTE[^)]*\)?\s*\??\s*(YES|NO)/i);
        if (hazMatch) ewsIsHaz = hazMatch[1].toUpperCase() === 'YES';

        // State Codes
        var ewsStateCodes = '';
        var scMatch = fullText.match(/State Codes[:\s]+([^\n]+)/i);
        if (scMatch) {
          ewsStateCodes = scMatch[1].trim().replace(/[A-Za-z]+-?/g, '').replace(/\s+/g, ' ').trim();
          if (ewsStateCodes.toLowerCase() === 'none' || ewsStateCodes === '') ewsStateCodes = '';
        }

        // Waste Name (field 11a or "Common Waste Name" or "Waste Name")
        var ewsWasteName = '';
        var wnMatch = fullText.match(/(?:Common )?Waste Name[:\s]+([^\n]+)/i);
        if (wnMatch) ewsWasteName = wnMatch[1].trim();
        // Clean trailing field numbers
        ewsWasteName = ewsWasteName.replace(/\s*\d+\.\s*US DOT.*$/i, '').trim();

        // DOT Proper Shipping Name (field 11b or 13)
        var ewsDotDesc = '';
        var dotMatch = fullText.match(/(?:US )?DOT Proper Shipping Name[:\s]+([^\n]+)/i);
        if (dotMatch) ewsDotDesc = dotMatch[1].trim();
        // Clean up trailing field labels
        ewsDotDesc = ewsDotDesc.replace(/\s*\d+\.\s*Physical.*$/i, '').trim();

        // Try to extract UN/NA from the DOT description itself
        var ewsUnNum = '';
        var ewsUnMatch = ewsDotDesc.match(/\b(UN\d{4,5}|NA\d{4,5})\b/i);
        if (ewsUnMatch) ewsUnNum = ewsUnMatch[1];

        // Hazard class and packing group from description if present
        var ewsHazClass = '';
        var ewsPG = '';
        var ewsHcMatch = ewsDotDesc.match(/\b(\d\.\d)\b/);
        if (ewsHcMatch && ewsIsHaz) ewsHazClass = ewsHcMatch[1];
        var ewsPgMatch = ewsDotDesc.match(/\bPG\s*(I{1,3})\b/i) || ewsDotDesc.match(/\b(I{1,3})\s*$/);
        if (ewsPgMatch && ewsIsHaz) ewsPG = ewsPgMatch[1];

        // Uppercase DOT description
        if (ewsDotDesc) ewsDotDesc = ewsDotDesc.toUpperCase();
        // If N.O.S., append common name
        if (ewsDotDesc && ewsDotDesc.match(/N\.O\.S\.?\s*$/) && ewsWasteName) {
          ewsDotDesc = ewsDotDesc + ' (' + ewsWasteName.toUpperCase() + ')';
        }

        // RCRA waste codes from description or text
        var ewsRcraCodes = '';
        var ewsRcraMatch = fullText.match(/RCRA Waste Codes?[:\s]+([A-Z0-9\s,]+)/i);
        if (ewsRcraMatch) {
          ewsRcraCodes = ewsRcraMatch[1].trim().replace(/\s+/g, ' ');
          if (ewsRcraCodes.toLowerCase() === 'none') ewsRcraCodes = '';
        }

        // Physical state
        var ewsPhysical = '';
        var physMatch = fullText.match(/Physical State[^X\n]*X\s*(\w+)/i);
        if (physMatch) ewsPhysical = physMatch[1].trim();

        // Composition
        var ewsComposition = '';
        var compMatch = fullText.match(/Waste Composition[:\s]+([^\n]+([\n][A-Z][\w\s%.-]+)*)/i);
        if (compMatch) ewsComposition = compMatch[1].replace(/\n/g, '; ').trim();

        // pH and Flash Point from characteristic section
        var ewsPH = '';
        var phMatch = fullText.match(/pH[:\s]+([\d.-]+)/i);
        if (phMatch) ewsPH = phMatch[1].trim();

        var ewsFlash = '';
        var fpMatch = fullText.match(/Flash Point[:\s]+([^\n]+)/i);
        if (fpMatch) ewsFlash = fpMatch[1].trim().split(/\s{2,}/)[0].trim();

        var ewsWasteStream = {
          id: Date.now().toString(),
          name: ewsWasteName || 'EWS Profile ' + ewsProfileId,
          dotDescription: ewsDotDesc,
          hm: ewsIsHaz ? 'X' : '',
          containerType: '',
          unit: '',
          wasteCodes: ewsRcraCodes,
          unNum: ewsUnNum,
          hazardClass: ewsHazClass,
          packingGroup: ewsPG,
          stateWasteCodes: ewsStateCodes,
          ergNum: '',
          profileId: ewsProfileId,
          source: 'EWS',
          generatorName: ewsGenName,
          generatorEpaId: ewsEpaId,
          composition: ewsComposition,
          physicalState: ewsPhysical,
          pH: ewsPH,
          flashPoint: ewsFlash,
          createdAt: new Date().toISOString()
        };

        // Check for duplicate
        var ewsExists = false;
        for (var ed = 0; ed < (data.wasteStreams || []).length; ed++) {
          if (data.wasteStreams[ed].name === ewsWasteStream.name) { ewsExists = true; break; }
        }
        if (ewsExists) {
          try { fs.unlinkSync(req.file.path); } catch (e) {}
          return res.json({ success: false, error: 'A waste stream named "' + ewsWasteStream.name + '" already exists.', extracted: ewsWasteStream });
        }

        if (!data.wasteStreams) data.wasteStreams = [];
        data.wasteStreams.push(ewsWasteStream);

        // Auto-link waste stream to matching generator by EPA ID or name
        autoLinkWasteStreamToGenerator(ewsWasteStream);

        saveData(data);
        broadcast('update', { collection: 'wasteStreams', action: 'create', item: ewsWasteStream });
        saveProfilePDF(req.file, ewsProfileId, 'EWS', ewsWasteStream.name, ewsGenName, req.file.originalname);
        try { fs.unlinkSync(req.file.path); } catch (e) {}

        return res.json({ success: true, wasteStream: ewsWasteStream, source: 'EWS' });
      }

      // ===== DETECT SAMEX PROFILE FORMAT =====
      var isSamex = fullText.indexOf('WASTE PROFILE') !== -1 && fullText.indexOf('A.- Generator Information') !== -1 && fullText.indexOf('I.- Trans Information') !== -1;

      if (isSamex) {
        console.log('Detected Samex profile format');

        // Profile Number - "Profile# 36183" -> "SMX36183"
        var smxProfileId = '';
        var smxPidMatch = fullText.match(/Profile#\s*(\d+)/i);
        if (smxPidMatch) smxProfileId = 'SMX' + smxPidMatch[1];

        // Generator Name - appears between "Generator Module" and "Name:" in raw text
        var smxGenName = '';
        var genBlock = fullText.match(/Generator (?:Module|Information)[\s\S]{0,500}/i);
        if (genBlock) {
          // Try the line right after "Generator Module" text and before "Name:"
          var genLines = genBlock[0].split('\n');
          for (var gl = 0; gl < genLines.length; gl++) {
            var gline = genLines[gl].trim();
            if (gline.length > 10 && gline === gline.toUpperCase() && gline.indexOf('*') === -1 && gline.indexOf('Generator') === -1 && gline.indexOf('WASTE') === -1 && gline.indexOf('ALL ') === -1 && gline.indexOf('Module') === -1) {
              smxGenName = gline;
              break;
            }
          }
        }
        // Fallback: try "Name:" label directly
        if (!smxGenName) {
          var nameMatch = fullText.match(/(?:^|\n)\s*Name:\s*([^\n]+)/);
          if (nameMatch && nameMatch[1].trim().length > 3) smxGenName = nameMatch[1].trim();
        }

        // EPA ID
        var smxEpaId = '';
        var smxEpaMatch = fullText.match(/EPA ID#?[:\s]+([A-Z]{2}[A-Z0-9]{8,})/i);
        if (!smxEpaMatch) {
          // EPA ID may be on a separate line
          var epaBlock = fullText.match(/EPA ID#?[\s\S]{0,100}/i);
          if (epaBlock) {
            var epaLineMatch = epaBlock[0].match(/\b([A-Z]{2}[A-Z0-9]{8,12})\b/);
            if (epaLineMatch) smxEpaId = epaLineMatch[1];
          }
        } else {
          smxEpaId = smxEpaMatch[1];
        }

        // Generator address
        var smxAddress = '';
        var smxCity = '';
        var smxState = '';
        var smxZip = '';
        var siteAddrMatch = fullText.match(/Site\s*Address[:\s]+([^\n]+)/i);
        if (siteAddrMatch) smxAddress = siteAddrMatch[1].trim();
        // City/State/Zip after Site Address section
        var addrBlock = fullText.match(/Site\s*Address[\s\S]{0,300}/i);
        if (addrBlock) {
          var cityMatch = addrBlock[0].match(/City[:\s]+([A-Z][A-Z\s]+)/i);
          if (cityMatch) smxCity = cityMatch[1].trim();
          var stateMatch = addrBlock[0].match(/State[:\s]+([A-Z]{2})/i);
          if (stateMatch) smxState = stateMatch[1].trim();
          var zipMatch = addrBlock[0].match(/Zip[:\s]+(\d{5})/);
          if (zipMatch) smxZip = zipMatch[1].trim();
        }

        // State Waste Codes - in Samex PDFs, the value may be on a different line
        var smxStateCodes = '';
        var smxScBlock = fullText.match(/State Waste\s*Code\(s\)[\s\S]{0,300}?(?=Waste Common|Generating)/i);
        if (smxScBlock) {
          // Find standalone numbers (like 331) that aren't part of other fields
          var scNums = smxScBlock[0].match(/\b(\d{3,4})\b/g);
          if (scNums) {
            // Filter out numbers that are likely D-code numbers
            var stateOnly = [];
            for (var sn = 0; sn < scNums.length; sn++) {
              if (!smxScBlock[0].match(new RegExp('[DFKPU]' + scNums[sn]))) stateOnly.push(scNums[sn]);
            }
            smxStateCodes = stateOnly.join(' ');
          }
        }

        // EPA Waste Codes
        var smxWasteCodes = '';
        var smxEpaWcBlock = fullText.match(/EPA Waste\s*Code\(s\)[\s\S]{0,200}/i);
        if (smxEpaWcBlock) {
          // Look for D/F/K/P/U codes in the block
          var wcMatches = smxEpaWcBlock[0].match(/\b[DFKPU]\d{3}\b/g);
          if (wcMatches) smxWasteCodes = wcMatches.join(' ');
        }

        // Is hazardous? Based on whether we have EPA waste codes or DOT Hazardous: Yes
        var smxIsHaz = smxWasteCodes.length > 0;
        var dotHazMatch = fullText.match(/DOT Hazardous[:\s]+(Yes|No)/i);
        if (dotHazMatch && dotHazMatch[1].toUpperCase() === 'YES') smxIsHaz = true;

        // Waste Common Name
        var smxWasteName = '';
        var smxWnMatch = fullText.match(/Waste Common\s*Name[:\s]+([^\n]+)/i);
        if (smxWnMatch) smxWasteName = smxWnMatch[1].trim();
        // Sometimes name is on the next line
        if (!smxWasteName) {
          var wnBlock = fullText.match(/Waste Common\s*\n([^\n]+)/i);
          if (wnBlock) smxWasteName = wnBlock[1].replace(/Name[:\s]*/i, '').trim();
        }

        // DOT Shipping Name
        var smxDotDesc = '';
        var smxDotMatch = fullText.match(/DOT Shipping Name[:\s]+([^\n]+)/i);
        if (smxDotMatch) smxDotDesc = smxDotMatch[1].trim();

        // UN/NA# - explicit field
        var smxUnNum = '';
        var smxUnMatch = fullText.match(/UN\/NA#[:\s]+((?:UN|NA)\d{4,5})/i);
        if (smxUnMatch) smxUnNum = smxUnMatch[1];
        // Fallback: extract from DOT shipping name
        if (!smxUnNum) {
          var dotUnMatch = (smxDotDesc || '').match(/\b(UN\d{4,5}|NA\d{4,5})\b/i);
          if (dotUnMatch) smxUnNum = dotUnMatch[1];
        }

        // Hazard Class - explicit field
        var smxHazClass = '';
        var smxHcMatch = fullText.match(/Hazard Class[:\s]+(\d(?:\.\d)?)\b/i);
        if (smxHcMatch && smxIsHaz) smxHazClass = smxHcMatch[1];

        // ERG Number
        var smxErg = '';
        var smxErgMatch = fullText.match(/ERG#[:\s]+(\d{2,4})/i);
        if (smxErgMatch) smxErg = smxErgMatch[1];

        // Packing Group - "Group: II" or "Packaging Group: II"
        var smxPG = '';
        var smxPgMatch = fullText.match(/(?:Packaging\s*)?Group[:\s]+(I{1,3})\b/i);
        if (smxPgMatch && smxIsHaz) smxPG = smxPgMatch[1];

        // Physical State
        var smxPhysical = '';
        var physBlock = fullText.match(/Physical State[\s\S]{0,200}/i);
        if (physBlock) {
          // Look for the selected radio option (comes after the bullet markers in PDF text)
          if (physBlock[0].match(/Liquid/i)) smxPhysical = 'Liquid';
          else if (physBlock[0].match(/Solid/i)) smxPhysical = 'Solid';
          else if (physBlock[0].match(/Sludge/i)) smxPhysical = 'Sludge';
          else if (physBlock[0].match(/Gas/i)) smxPhysical = 'Gas';
        }

        // Container Size/Type
        var smxContainer = '';
        var smxContMatch = fullText.match(/Container \(Size\/Type\)[:\s]+([^\n]+)/i);
        if (smxContMatch) smxContainer = smxContMatch[1].trim();

        // Flash Point range
        var smxFlash = '';
        var flashBlock = fullText.match(/Flash Point[\s\S]{0,200}/i);
        if (flashBlock) {
          if (flashBlock[0].indexOf('<73') !== -1 && flashBlock[0].match(/\<73/)) smxFlash = '<73F';
          else if (flashBlock[0].match(/73-100/)) smxFlash = '73-100F';
          else if (flashBlock[0].match(/101-141/)) smxFlash = '101-141F';
          else if (flashBlock[0].match(/141-200/)) smxFlash = '141-200F';
          else if (flashBlock[0].match(/>200/)) smxFlash = '>200F';
        }

        // Chemical Composition - two-column table, values separated by blank lines
        // Pattern: Name, (blank), Min%, (blank), Max%, (blank), [2nd col name]
        var smxComposition = '';
        var compBlock = fullText.match(/H\.\-?\s*Chemical Composition[\s\S]{0,1500}?(?=I\.\-?\s*Trans)/i);
        if (compBlock) {
          var chemLines = [];
          // Strip blank lines to get clean sequence
          var compNonBlank = compBlock[0].split('\n').map(function(l){return l.trim()}).filter(function(l){return l.length > 0});
          // Find where actual data starts (after "Names)" header)
          var dataStart = -1;
          for (var cn = 0; cn < compNonBlank.length; cn++) {
            if (compNonBlank[cn] === 'Names)' && cn > compNonBlank.length / 2) { dataStart = cn + 1; break; }
          }
          if (dataStart > 0) {
            var ci = dataStart;
            while (ci < compNonBlank.length) {
              var chemName = compNonBlank[ci];
              // Check if this is a chemical name followed by min and max numbers
              if (chemName.match(/^[A-Za-z]/) && ci + 2 < compNonBlank.length) {
                var minVal = compNonBlank[ci + 1];
                var maxVal = compNonBlank[ci + 2];
                if (minVal.match(/^\d{1,3}$/) && maxVal.match(/^\d{1,3}$/)) {
                  chemLines.push(chemName + ' ' + minVal + '-' + maxVal + '%');
                  ci += 3;
                  // Skip 2nd column name if present (no numbers after it)
                  if (ci < compNonBlank.length && compNonBlank[ci].match(/^[A-Za-z]/) && (ci + 1 >= compNonBlank.length || !compNonBlank[ci + 1].match(/^\d{1,3}$/))) {
                    ci++;
                  }
                  continue;
                }
              }
              ci++;
            }
          }
          smxComposition = chemLines.join('; ');
        }

        // Build the DOT description for the manifest
        // Strip UN/NA number, hazard class, and PG from the shipping name since they're stored separately
        var smxDotForManifest = smxDotDesc.toUpperCase();
        // Remove UN/NA number from front (loadWasteStream will re-add from unNum field)
        smxDotForManifest = smxDotForManifest.replace(/\b(UN|NA)\d{4,5}\s*,?\s*/gi, '').trim();
        // Remove trailing ", 3, II" or ", 3, III" etc (hazard class + PG at end)
        if (smxHazClass) smxDotForManifest = smxDotForManifest.replace(new RegExp(',\\s*' + smxHazClass.replace('.', '\\.') + '\\s*$'), '').replace(new RegExp(',\\s*' + smxHazClass.replace('.', '\\.') + '\\s*,'), ',');
        if (smxPG) smxDotForManifest = smxDotForManifest.replace(new RegExp(',\\s*' + smxPG + '\\s*$', 'i'), '');
        // Clean up trailing/leading commas and spaces
        smxDotForManifest = smxDotForManifest.replace(/^[\s,]+|[\s,]+$/g, '').replace(/,\s*,/g, ',').trim();

        var smxWasteStream = {
          id: Date.now().toString(),
          name: smxWasteName || 'Samex Profile ' + smxProfileId,
          dotDescription: smxDotForManifest,
          hm: smxIsHaz ? 'X' : '',
          containerType: smxContainer,
          unit: '',
          wasteCodes: smxWasteCodes,
          unNum: smxUnNum,
          hazardClass: smxHazClass,
          packingGroup: smxPG,
          stateWasteCodes: smxStateCodes,
          ergNum: smxErg,
          profileId: smxProfileId,
          source: 'Samex',
          generatorName: smxGenName,
          generatorEpaId: smxEpaId,
          generatorAddress: smxAddress,
          generatorCity: smxCity,
          generatorState: smxState,
          generatorZip: smxZip,
          composition: smxComposition,
          physicalState: smxPhysical,
          flashPoint: smxFlash,
          createdAt: new Date().toISOString()
        };

        console.log('Samex parsed:', JSON.stringify(smxWasteStream, null, 2));

        // Check for duplicate
        var smxExists = false;
        for (var sd = 0; sd < (data.wasteStreams || []).length; sd++) {
          if (data.wasteStreams[sd].profileId === smxProfileId) { smxExists = true; break; }
        }
        if (smxExists) {
          try { fs.unlinkSync(req.file.path); } catch (e) {}
          return res.json({ success: false, error: 'A waste stream with profile "' + smxProfileId + '" already exists.', extracted: smxWasteStream });
        }

        if (!data.wasteStreams) data.wasteStreams = [];
        data.wasteStreams.push(smxWasteStream);

        // Auto-link waste stream to matching generator by EPA ID or name
        autoLinkWasteStreamToGenerator(smxWasteStream);

        saveData(data);
        broadcast('update', { collection: 'wasteStreams', action: 'create', item: smxWasteStream });
        saveProfilePDF(req.file, smxProfileId, 'Samex', smxWasteStream.name, smxGenName, req.file.originalname);
        try { fs.unlinkSync(req.file.path); } catch (e) {}

        return res.json({ success: true, wasteStream: smxWasteStream, source: 'Samex' });
      }

      // ===== DETECT PRR (Pacific Resource Recovery) PROFILE FORMAT =====
      var isPRR = fullText.indexOf('Pacific Resource Recovery') !== -1 || fullText.indexOf('pacificresourcerecovery') !== -1 || (fullText.indexOf('PRR') !== -1 && fullText.indexOf('WASTE MATERIAL PROFILE SHEET') !== -1);

      if (isPRR) {
        console.log('Detected PRR profile format');

        // Template Name = original PDF filename (without .pdf extension)
        var prrFileName = (req.file.originalname || '').replace(/\.pdf$/i, '').trim();

        // Approval No. → Profile ID
        var prrProfileId = '';
        var prrApprMatch = fullText.match(/APPROVAL\s*NO\.?\s*:?\s*([\w\d-]+)/i);
        if (prrApprMatch) prrProfileId = prrApprMatch[1].trim();
        if (!prrProfileId) {
          var prrCodeMatch = fullText.match(/CODE\s*NO\.?\s*:?\s*([\w\d-]+)/i);
          if (prrCodeMatch) prrProfileId = prrCodeMatch[1].trim();
        }

        // Generator Name
        var prrGenName = '';
        var prrGnMatch = fullText.match(/GENERATOR\s*NAME\s*\n?\s*([^\n]+)/i);
        if (prrGnMatch) {
          prrGenName = prrGnMatch[1].trim();
          prrGenName = prrGenName.replace(/\s*(GENERATOR EPA|FACILITY ADDRESS|TRANSPORTER|PHONE).*$/i, '').trim();
        }

        // Generator EPA ID#
        var prrEpaId = '';
        var prrEpaMatch = fullText.match(/GENERATOR\s*EPA\s*ID#?\s*:?\s*\n?\s*([A-Z]{2}[A-Z0-9]{8,12})/i);
        if (prrEpaMatch) prrEpaId = prrEpaMatch[1].trim();
        if (!prrEpaId) {
          var prrGenBlock = fullText.match(/GENERATOR[\s\S]{0,500}/i);
          if (prrGenBlock) {
            var prrEpaInGen = prrGenBlock[0].match(/\b([A-Z]{2}[A-Z0-9]{8,12})\b/);
            if (prrEpaInGen) prrEpaId = prrEpaInGen[1].trim();
          }
        }

        // F. Shipping Name → US DOT Description (full line including all components)
        var prrShipName = '';
        var prrSnMatch = fullText.match(/(?:F\.\s*)?SHIPPING\s*NAME[:\s]*\n?\s*([^\n]+)/i);
        if (prrSnMatch) {
          prrShipName = prrSnMatch[1].trim();
          prrShipName = prrShipName.replace(/\s*HAZARDOUS\s*CLASS.*$/i, '').trim();
        }

        // Parse UN/NA, Hazard Class, and Packing Group from the shipping name line
        // PRR puts it all on one line, e.g.: "RQ, Waste Flammable Liquids, N.O.S., 3, UN1993, PG II"
        // or from separate fields on the form
        var prrHazClass = '';
        var prrUnNum = '';
        var prrPG = '';

        // Extract UN/NA from shipping name line first
        var prrUnInShip = prrShipName.match(/\b(UN\s*\d{4,5}|NA\s*\d{4,5})\b/i);
        if (prrUnInShip) prrUnNum = prrUnInShip[1].replace(/\s+/g, '').toUpperCase();

        // Extract Packing Group from shipping name (PG I, PG II, PG III, or just I, II, III at end)
        var prrPgInShip = prrShipName.match(/\bPG\s*(I{1,3})\b/i) || prrShipName.match(/,\s*(I{1,3})\s*$/);
        if (prrPgInShip) prrPG = prrPgInShip[1].toUpperCase();

        // Extract Hazard Class from shipping name (a number like 3, 4.1, 6.1, 8, 9 etc.)
        // Look for standalone hazard class number - typically after a comma, before UN number
        var prrHcInShip = prrShipName.match(/,\s*(\d(?:\.\d)?)\s*,/);
        if (prrHcInShip) prrHazClass = prrHcInShip[1];

        // Also try the separate HAZARDOUS CLASS field on the form as fallback
        if (!prrHazClass) {
          var prrHcMatch = fullText.match(/HAZARDOUS\s*CLASS[:\s]*([0-9]+(?:\.[0-9])?)/i);
          if (prrHcMatch) prrHazClass = prrHcMatch[1].trim();
        }
        // Fallback: ID# field on form
        if (!prrUnNum) {
          var prrIdMatch = fullText.match(/ID#[:\s]*((?:UN|NA)\s*\d{4,5})/i);
          if (prrIdMatch) prrUnNum = prrIdMatch[1].replace(/\s+/g, '').toUpperCase();
        }
        // Fallback: PG field on form
        if (!prrPG) {
          var prrPgMatch = fullText.match(/\bPG[:\s]*(I{1,3})\b/i);
          if (prrPgMatch) prrPG = prrPgMatch[1].toUpperCase();
        }

        // Build clean DOT description - strip out the parsed components so the description is clean
        var prrDotDesc = prrShipName ? prrShipName.toUpperCase() : '';
        // Remove UN/NA number, PG, and standalone hazard class number from the DOT description
        // so the description field is just the proper shipping name
        prrDotDesc = prrDotDesc.replace(/,?\s*UN\s*\d{4,5}/i, '');
        prrDotDesc = prrDotDesc.replace(/,?\s*NA\s*\d{4,5}/i, '');
        prrDotDesc = prrDotDesc.replace(/,?\s*PG\s*I{1,3}/i, '');
        prrDotDesc = prrDotDesc.replace(/,?\s*\b(I{1,3})\s*$/i, '');
        // Remove trailing hazard class number (e.g. ", 3," or ", 8,")
        prrDotDesc = prrDotDesc.replace(/,\s*\d(?:\.\d)?\s*,/g, ',');
        prrDotDesc = prrDotDesc.replace(/,\s*\d(?:\.\d)?\s*$/g, '');
        prrDotDesc = prrDotDesc.replace(/,\s*$/, '').replace(/\s+/g, ' ').trim();

        var prrIsHaz = !!(prrHazClass || prrUnNum);

        // USEPA WASTE CODE → RCRA waste codes
        var prrRcraCodes = '';
        var prrRcraMatch = fullText.match(/USEPA\s*WASTE\s*CODE[:\s]*\n?\s*([A-Z0-9][\w\s,.-]*)/i);
        if (prrRcraMatch) {
          prrRcraCodes = prrRcraMatch[1].trim().split('\n')[0].trim().replace(/\s+/g, ' ');
          if (prrRcraCodes.toLowerCase() === 'none' || prrRcraCodes.match(/^STATE/i)) prrRcraCodes = '';
        }

        // STATE CODE → State waste codes
        var prrStateCodes = '';
        var prrScMatch = fullText.match(/STATE\s*CODE[:\s]*\n?\s*([A-Z0-9][\w\s,.-]*)/i);
        if (prrScMatch) {
          prrStateCodes = prrScMatch[1].trim().split('\n')[0].trim();
          prrStateCodes = prrStateCodes.replace(/[A-Za-z]+-?/g, '').replace(/\s+/g, ' ').trim();
          if (prrStateCodes.toLowerCase() === 'none') prrStateCodes = '';
        }

        var prrWasteStream = {
          id: Date.now().toString(),
          name: prrFileName || 'PRR Profile ' + prrProfileId,
          dotDescription: prrDotDesc,
          hm: prrIsHaz ? 'X' : '',
          containerType: '',
          unit: '',
          wasteCodes: prrRcraCodes,
          unNum: prrUnNum,
          hazardClass: prrHazClass,
          packingGroup: prrPG,
          stateWasteCodes: prrStateCodes,
          ergNum: '',
          profileId: prrProfileId,
          source: 'PRR',
          generatorName: prrGenName,
          generatorEpaId: prrEpaId,
          createdAt: new Date().toISOString()
        };

        // Check for duplicate
        var prrExists = false;
        for (var pd = 0; pd < (data.wasteStreams || []).length; pd++) {
          if (data.wasteStreams[pd].name === prrWasteStream.name) { prrExists = true; break; }
        }
        if (prrExists) {
          try { fs.unlinkSync(req.file.path); } catch (e) {}
          return res.json({ success: false, error: 'A waste stream named "' + prrWasteStream.name + '" already exists.', extracted: prrWasteStream });
        }

        if (!data.wasteStreams) data.wasteStreams = [];
        data.wasteStreams.push(prrWasteStream);

        autoLinkWasteStreamToGenerator(prrWasteStream);

        saveData(data);
        broadcast('update', { collection: 'wasteStreams', action: 'create', item: prrWasteStream });
        saveProfilePDF(req.file, prrProfileId || prrWasteStream.id, 'PRR', prrWasteStream.name, prrGenName, req.file.originalname);
        try { fs.unlinkSync(req.file.path); } catch (e) {}

        return res.json({ success: true, wasteStream: prrWasteStream, source: 'PRR' });
      }

      // ===== REPUBLIC PROFILE FORMAT (original parser) =====
      // Extract fields
      var commonName = '';
      var dotDescription = '';
      var isHazMat = false;
      //var containerType = ''; // excluded - varies per shipment
      //var unitOfMeasure = ''; // excluded - varies per shipment
      var wasteCodes = '';
      var unNum = '';
      var hazardClass = '';
      var packingGroup = '';
      var stateWasteCodes = '';
      var ergNum = '';

      // B.1 Common Name
      for (var i = 0; i < lines.length; i++) {
        if (lines[i].indexOf('Common Name') !== -1 && lines[i].indexOf(':') !== -1) {
          commonName = lines[i].split(':').slice(1).join(':').trim();
          if (!commonName && i + 1 < lines.length) commonName = lines[i + 1].trim();
          break;
        }
      }
      // Also try after the label in full text
      if (!commonName) {
        var cnMatch = fullText.match(/Common Name[:\s]+([A-Z][A-Z\s,.-]+)/i);
        if (cnMatch) commonName = cnMatch[1].trim();
      }

      // C.1 Proper Shipping Name (DOT description)
      var psnMatch = fullText.match(/Proper Shipping Name[:\s]+([^\n]+)/i);
      if (psnMatch) dotDescription = psnMatch[1].trim();
      // Clean up - remove trailing field labels
      dotDescription = dotDescription.replace(/\s*(2\.\s*Additional|RQ Threshold|UN\/NA).*$/i, '').trim();

      // DOT Hazardous Materials
      var dotHazMatch = fullText.match(/DOT Hazardous Materials\?\s*(.*?)Proper/i);
      if (dotHazMatch) {
        isHazMat = dotHazMatch[1].indexOf('Yes') !== -1;
      }

      // UN/NA# - try multiple patterns since pdf-parse layouts vary
      var unMatch = fullText.match(/UN\/NA\s*#\s*:?\s*(UN\d{3,5}|NA\d{3,5})/i);
      if (!unMatch) unMatch = fullText.match(/UN\/NA\s*(?:Number|#|No\.?)\s*:?\s*(UN\d{3,5}|NA\d{3,5})/i);
      if (!unMatch) unMatch = fullText.match(/(UN\d{4,5})/);
      if (!unMatch) unMatch = fullText.match(/(NA\d{4,5})/);
      if (unMatch && isHazMat) unNum = unMatch[1].trim();

      // Hazard Class - only match valid DOT hazard classes (1-9, with optional subdivision like 3, 4.1, 6.1, 8)
      var hcMatch = fullText.match(/Hazard Class[:\s]+(\d(?:\.\d)?)\b/i);
      if (hcMatch && isHazMat) hazardClass = hcMatch[1].trim();

      // Packing Group - only match valid values (I, II, III or PG I, PG II, PG III)
      var pgMatch = fullText.match(/Packing Group[:\s]+(I{1,3}|PG\s*I{1,3})\b/i);
      if (pgMatch && isHazMat) packingGroup = pgMatch[1].trim();

      // ERG#
      var ergMatch = fullText.match(/ERG#[:\s]+(\S+)/i);
      if (ergMatch) ergNum = ergMatch[1].trim();

      // Container Type and Unit of Measure excluded - vary per shipment

      // RCRA Waste Codes (E.3) - strip "None" so it comes through empty
      var rcraMatch = fullText.match(/RCRA Waste Codes[:\s]+([A-Z0-9\s,]+)/i);
      if (rcraMatch) {
        wasteCodes = rcraMatch[1].trim().replace(/\s+/g, ' ').replace(/If None.*$/i, '').trim();
        if (wasteCodes.toLowerCase() === 'none') wasteCodes = '';
      }

      // State Waste Codes (E.2) - grab just the code, strip letter prefixes (CA-122 -> 122)
      var stMatch = fullText.match(/State Waste Codes[:\s]+([A-Z0-9][A-Z0-9\s,.-]*)/i);
      if (stMatch) {
        var rawStateCodes = stMatch[1].trim().split('\n')[0].trim();
        // Strip letter prefixes like CA-, AZ- etc. Keep only numbers
        stateWasteCodes = rawStateCodes.replace(/[A-Za-z]+-?/g, '').replace(/\s+/g, ' ').trim();
      }

      // Uppercase entire DOT description to match proper DOT style
      if (dotDescription) {
        dotDescription = dotDescription.toUpperCase();
      }
      // If DOT description contains N.O.S., append common name in parentheses
      if (dotDescription && dotDescription.match(/N\.O\.S\.?\s*$/i) && commonName) {
        dotDescription = dotDescription + ' (' + commonName.toUpperCase() + ')';
      }

      // Build the waste stream template
      var profileId = '';
      // Try "PROFILE #: 070128303- 13048" format (Republic) - capture full compound ID
      var pidMatchFull = fullText.match(/PROFILE\s*#[:\s]+([\d]+[\s\-]*[\d]*)/i);
      if (pidMatchFull) {
        profileId = pidMatchFull[1].replace(/[\s\-]+/g, '-').replace(/-$/, '');
      }
      // Fallback: try "Profile ID: 1234567"
      if (!profileId) {
        var pidMatch = fullText.match(/Profile\s*ID[:\s]+(\d[\d\s\-]*\d)/i);
        if (pidMatch) profileId = pidMatch[1].replace(/[\s]+/g, '').trim();
      }
      // Fallback: try "Profile #" or "Profile No" or "Profile Number" patterns
      if (!profileId) {
        var pidMatch2 = fullText.match(/Profile\s*(?:#|No\.?|Number)[:\s]*([\d][\d\s\-]*[\d])/i);
        if (pidMatch2) profileId = pidMatch2[1].replace(/[\s]+/g, '').trim();
      }
      // Fallback: try "Approval #" or "Approval Number" (some Republic profiles use this)
      if (!profileId) {
        var pidMatch3 = fullText.match(/Approval\s*(?:#|No\.?|Number)[:\s]*([\d][\d\s\-]*[\d])/i);
        if (pidMatch3) profileId = pidMatch3[1].replace(/[\s]+/g, '').trim();
      }

      // Extract generator name from Section A / A.1
      var repGenName = '';
      var repGenMatch = fullText.match(/A\.?\s*1\.?\s*Generator[:\s]+([^\n]+)/i) ||
                        fullText.match(/Generator Name[:\s]+([^\n]+)/i) ||
                        fullText.match(/Section A[\s\S]{0,300}Generator[:\s]+([^\n]+)/i);
      if (repGenMatch) repGenName = repGenMatch[1].trim();
      // If not found, try looking for a line after "A.1" or "Generator" label
      if (!repGenName) {
        var genBlock = fullText.match(/Generator[\s\S]{0,200}/i);
        if (genBlock) {
          var gbLines = genBlock[0].split('\n');
          for (var gb = 1; gb < gbLines.length; gb++) {
            var gbl = gbLines[gb].trim();
            if (gbl.length > 5 && !gbl.match(/^(address|city|state|zip|phone|contact|fax|email|site|mailing)/i)) {
              repGenName = gbl;
              break;
            }
          }
        }
      }

      // Detect generic "Add Gen" profiles - Various Sites means no specific generator
      var isAddGen = repGenName.match(/various\s*sites/i) || repGenName.match(/multiple\s*generators/i) || repGenName.match(/add\s*gen/i);
      var profileGenName = isAddGen ? 'Republic / USE Add Gens' : repGenName;

      // Extract generator EPA ID from Section A
      var repGenEpaId = '';
      var repEpaMatch = fullText.match(/EPA\s*(?:ID|Identification)\s*(?:#|No\.?|Number)?[:\s]+([A-Z]{2}[A-Z0-9]{8,12})/i);
      if (repEpaMatch) repGenEpaId = repEpaMatch[1].trim();
      if (!repGenEpaId) {
        // Look for standalone EPA ID pattern near generator section
        var genSection = fullText.match(/(?:Generator|Section\s*A)[\s\S]{0,500}/i);
        if (genSection) {
          var epaInGen = genSection[0].match(/\b([A-Z]{2}[A-Z0-9]{8,12})\b/);
          if (epaInGen) repGenEpaId = epaInGen[1].trim();
        }
      }

      var wasteStream = {
        id: Date.now().toString(),
        name: commonName || 'Imported Profile ' + profileId,
        dotDescription: dotDescription,
        hm: isHazMat ? 'X' : '',
        containerType: '',
        unit: '',
        wasteCodes: wasteCodes,
        unNum: unNum,
        hazardClass: hazardClass,
        packingGroup: packingGroup,
        stateWasteCodes: stateWasteCodes,
        ergNum: ergNum,
        profileId: profileId,
        generatorName: isAddGen ? '' : repGenName,
        generatorEpaId: repGenEpaId,
        createdAt: new Date().toISOString()
      };

      // Check for duplicate by name
      var exists = false;
      for (var d = 0; d < (data.wasteStreams || []).length; d++) {
        if (data.wasteStreams[d].name === wasteStream.name) { exists = true; break; }
      }

      if (exists) {
        try { fs.unlinkSync(req.file.path); } catch (e) {}
        return res.json({
          success: false,
          error: 'A waste stream named "' + wasteStream.name + '" already exists.',
          extracted: wasteStream
        });
      }

      if (!data.wasteStreams) data.wasteStreams = [];
      data.wasteStreams.push(wasteStream);

      // Auto-link waste stream to matching generator by EPA ID or name
      autoLinkWasteStreamToGenerator(wasteStream);

      saveData(data);
      broadcast('update', { collection: 'wasteStreams', action: 'create', item: wasteStream });
      saveProfilePDF(req.file, profileId || wasteStream.id, 'Republic', wasteStream.name, profileGenName, req.file.originalname);
      try { fs.unlinkSync(req.file.path); } catch (e) {}

      res.json({
        success: true,
        wasteStream: wasteStream
      });
    }).catch(function(err) {
      console.error('PDF parse error:', err);
      try { fs.unlinkSync(req.file.path); } catch (e) {}
      res.status(500).json({ error: 'Failed to parse PDF: ' + err.message });
    });
  } catch (err) {
    console.error('Waste profile import error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// EPA Form 8700-22 Print Map
// 10 CPI (chars per inch), 6 LPI (lines per inch), 66 lines/page
// Box 5: Mailing address LEFT side, Site address RIGHT side
// ============================================================
var FORM_8700_MAP = {
  // Epson LQ-590II, 12 CPI, tractor feed locked left, pinfeed manifests
  // Plain text output (browser adds ~5 char left margin when printing)
  // Box 1 - Generator's US EPA ID Number
  generatorEpaId:     { row: 4, col: 13 },
  // Box 2 - Page __ of __
  page:               { row: 4, col: 35 },
  totalPages:         { row: 4, col: 38 },
  // Box 3 - Emergency Response Phone
  emergencyPhone:     { row: 4, col: 42 },
  // Box 4 - Manifest Tracking Number
  manifestTrackingNum: { row: 2, col: 55 },
  // Box 5 - Generator
  generatorName:      { row: 6, col: 11 },
  // Mailing Address (LEFT side of Box 5)
  generatorMailAddr:  { row: 7, col: 11 },
  generatorMailCity:  { row: 8, col: 11 },
  generatorPhone:     { row: 8, col: 29 },
  // Site Address (RIGHT side of Box 5)
  generatorSiteAddr:  { row: 7, col: 43 },
  generatorSiteCity:  { row: 8, col: 43 },
  // Box 6 - Transporter 1
  transporter1Name:   { row: 10, col: 3 },
  transporter1EpaId:  { row: 10, col: 57 },
  // Box 7 - Transporter 2
  transporter2Name:   { row: 12, col: 3 },
  transporter2EpaId:  { row: 12, col: 57 },
  // Box 8 - Designated Facility
  facilityName:       { row: 14, col: 3 },
  facilityEpaId:      { row: 14, col: 57 },
  facilityAddress:    { row: 15, col: 3 },
  facilityPhone:      { row: 16, col: 3 },
  facilityCity:       { row: 16, col: 19 },
  facilityState:      { row: 16, col: 33 },
  facilityZip:        { row: 16, col: 37 },
  // Box 9a - HM (col 1 = leftmost printable position, browser margin pushes it right ~5 chars)
  waste1hm:           { row: 21, col: 1 },
  waste2hm:           { row: 24, col: 1 },
  waste3hm:           { row: 27, col: 1 },
  waste4hm:           { row: 30, col: 1 },
  // Box 9b - Description
  waste1desc:         { row: 21, col: 5 },
  waste2desc:         { row: 24, col: 5 },
  waste3desc:         { row: 27, col: 5 },
  waste4desc:         { row: 30, col: 5 },
  // Box 10 - Containers (number + type)
  waste1containerNum: { row: 21, col: 51 },
  waste1container:    { row: 21, col: 56 },
  waste2containerNum: { row: 24, col: 51 },
  waste2container:    { row: 24, col: 56 },
  waste3containerNum: { row: 27, col: 51 },
  waste3container:    { row: 27, col: 56 },
  waste4containerNum: { row: 30, col: 51 },
  waste4container:    { row: 30, col: 56 },
  // Box 11 - Quantity
  waste1qty:          { row: 21, col: 61 },
  waste2qty:          { row: 24, col: 61 },
  waste3qty:          { row: 27, col: 61 },
  waste4qty:          { row: 30, col: 61 },
  // Box 12 - Unit
  waste1uom:          { row: 21, col: 68 },
  waste2uom:          { row: 24, col: 68 },
  waste3uom:          { row: 27, col: 68 },
  waste4uom:          { row: 30, col: 68 },
  // Box 13 - Waste Codes (6 per line: 3 on row 1, 3 on row 2)
  waste1wc1:          { row: 21, col: 71 },
  waste1wc2:          { row: 21, col: 76 },
  waste1wc3:          { row: 21, col: 81 },
  waste1wc4:          { row: 22, col: 71 },
  waste1wc5:          { row: 22, col: 76 },
  waste1wc6:          { row: 22, col: 81 },
  waste2wc1:          { row: 24, col: 71 },
  waste2wc2:          { row: 24, col: 76 },
  waste2wc3:          { row: 24, col: 81 },
  waste2wc4:          { row: 25, col: 71 },
  waste2wc5:          { row: 25, col: 76 },
  waste2wc6:          { row: 25, col: 81 },
  waste3wc1:          { row: 27, col: 71 },
  waste3wc2:          { row: 27, col: 76 },
  waste3wc3:          { row: 27, col: 81 },
  waste3wc4:          { row: 28, col: 71 },
  waste3wc5:          { row: 28, col: 76 },
  waste3wc6:          { row: 28, col: 81 },
  waste4wc1:          { row: 30, col: 71 },
  waste4wc2:          { row: 30, col: 76 },
  waste4wc3:          { row: 30, col: 81 },
  waste4wc4:          { row: 31, col: 71 },
  waste4wc5:          { row: 31, col: 76 },
  waste4wc6:          { row: 31, col: 81 },
  // Box 14 - Special Handling (3 lines, MIS permanent on line 3)
  specialHandling:    { row: 33, col: 3 },
  specialHandling2:   { row: 34, col: 3 },
  specialHandling3:   { row: 35, col: 3 },
  // Box 15 - Generator Certification
  generatorCertName:  { row: 38, col: 3 }
};

// EPA Form 8700-22A Continuation Sheet MAP
// Same column positions as main form, different row layout
// Estimated positions - to be calibrated with actual form
var FORM_8700_22A_MAP = {
  // Box 21 - Generator's US EPA ID Number
  generatorEpaId:           { row: 2, col: 18 },
  // Box 22 - Page __ of __
  page:                     { row: 2, col: 40 },
  totalPages:               { row: 2, col: 43 },
  // Box 23 - Manifest Tracking Number
  manifestTrackingNum:      { row: 2, col: 55 },
  // Box 24 - Generator's Name
  generatorName:            { row: 4, col: 8 },
  // Box 25 - Transporter Company Name & EPA ID
  contTransporterName:      { row: 6, col: 8 },
  contTransporterEpaId:     { row: 6, col: 62 },
  // Box 26 - Transporter 2 Company Name & EPA ID
  contTransporter2Name:     { row: 8, col: 8 },
  contTransporter2EpaId:    { row: 8, col: 62 },
  // Box 27-31 - Waste line columns (same col positions as RAW_22A_MAP for consistency)
  wasteHm:                  { col: 3, rowOffset: 0 },
  wasteDesc:                { col: 7, rowOffset: 0 },
  wasteContainerNum:        { col: 54, rowOffset: 0 },
  wasteContainerType:       { col: 59, rowOffset: 0 },
  wasteQty:                 { col: 64, rowOffset: 0 },
  wasteUom:                 { col: 70, rowOffset: 0 },
  wasteWc1:                 { col: 76, rowOffset: 0 },
  wasteWc2:                 { col: 81, rowOffset: 0 },
  wasteWc3:                 { col: 86, rowOffset: 0 },
  // Box 32 - Special Handling Instructions
  specialHandling:          { row: 50, col: 8 },
  specialHandling2:         { row: 51, col: 8 },
  specialHandling3:         { row: 52, col: 8 },
  // Box 33 - Transporter Acknowledgment of Receipt
  contTransporterPrintName: { row: 54, col: 8 },
  contTransporterDate:      { row: 54, col: 62 },
  // Box 34 - Transporter 2 Acknowledgment
  contTransporter2PrintName:{ row: 56, col: 8 },
  contTransporter2Date:     { row: 56, col: 62 },
  // Box 35 - Discrepancy
  contDiscrepancyInfo:      { row: 58, col: 8 }
};
// Continuation sheet waste lines: 10 lines, starting row 11, 3 rows apart
var CONT_WASTE_START_ROW = 17;  // Box 27 waste data rows on 8700-22A (after header)
var CONT_WASTE_ROW_SPACING = 3;
var CONT_MAX_WASTE_LINES = 8;

// RAW 22A MAP for Epson direct print (calibrated separately from browser print)
var RAW_22A_MAP = {
  // Box 21 - Generator's US EPA ID Number
  generatorEpaId:           { row: 6, col: 26 },
  // Box 22 - Page __ of __
  page:                     { row: 6, col: 47 },
  totalPages:               { row: 6, col: 50 },
  // Box 23 - Manifest Tracking Number
  manifestTrackingNum:      { row: 6, col: 62 },
  // Box 24 - Generator's Name & EPA ID
  generatorName:            { row: 9, col: 8 },
  generatorEpaId2:          { row: 9, col: 62 },
  // Box 25 - Transporter Company Name & EPA ID
  contTransporterName:      { row: 11, col: 8 },
  contTransporterEpaId:     { row: 11, col: 62 },
  // Box 26 - Transporter 2 Company Name & EPA ID
  contTransporter2Name:     { row: 13, col: 8 },
  contTransporter2EpaId:    { row: 13, col: 62 },
  // Box 27 - Waste line columns (8700-22A layout - each field positioned independently)
  wasteHm:                  { col: 3, rowOffset: 0 },
  wasteDesc:                { col: 7, rowOffset: 0 },
  wasteContainerNum:        { col: 54, rowOffset: 0 },
  wasteContainerType:       { col: 59, rowOffset: 0 },
  wasteQty:                 { col: 64, rowOffset: 0 },
  wasteUom:                 { col: 70, rowOffset: 0 },
  wasteWc1:                 { col: 76, rowOffset: 0 },
  wasteWc2:                 { col: 81, rowOffset: 0 },
  wasteWc3:                 { col: 86, rowOffset: 0 },
  // Box 32 - Special Handling Instructions
  specialHandling:          { row: 47, col: 8 },
  specialHandling2:         { row: 48, col: 8 },
  specialHandling3:         { row: 49, col: 8 },
  // Box 33 - Transporter Acknowledgment of Receipt
  contTransporterPrintName: { row: 51, col: 8 },
  contTransporterDate:      { row: 51, col: 62 },
  // Box 34 - Transporter 2 Acknowledgment
  contTransporter2PrintName:{ row: 53, col: 8 },
  contTransporter2Date:     { row: 53, col: 62 },
  // Box 35 - Discrepancy
  contDiscrepancyInfo:      { row: 55, col: 8 }
};

// Print manifest - plain text for dot matrix
// Epson LQ-590II at 12 CPI, tractor feed locked all the way left
// Pinfeed manifests with strips on left and right sides (~0.5" each = ~6 chars at 12 CPI)
// MAP column values already account for the left pinfeed strip offset
var BUILD_VERSION = 'v76-2026-03-10';
app.get('/api/version', function(req, res) { res.json({ version: BUILD_VERSION }); });

// Debug: show profile linking for a generator by name
app.get('/api/debug/generator-profiles/:name', function(req, res) {
  var searchName = decodeURIComponent(req.params.name).toLowerCase().trim();
  // Find generator
  var gen = null;
  for (var i = 0; i < (data.generators || []).length; i++) {
    if ((data.generators[i].name || '').toLowerCase().trim() === searchName) { gen = data.generators[i]; break; }
  }
  // Find profiles in profiles table for this generator name
  var matchingProfiles = (data.profiles || []).filter(function(p) {
    return p.generatorName && p.generatorName.toLowerCase().trim() === searchName;
  });
  // Find waste streams
  var allWs = data.wasteStreams || [];
  var profLinkedNames = {};
  matchingProfiles.forEach(function(p) { if (p.wasteStreamName) profLinkedNames[p.wasteStreamName] = true; });
  var wsMatches = allWs.map(function(w) {
    var reasons = [];
    if (gen && (gen.profileIds || []).indexOf(w.id) >= 0) reasons.push('profileIds');
    if (gen && gen.epaId && w.generatorEpaId && w.generatorEpaId.toUpperCase() === gen.epaId.toUpperCase()) reasons.push('epaId');
    if (w.generatorName && w.generatorName.toLowerCase().trim() === searchName) reasons.push('generatorName');
    if (profLinkedNames[w.name]) reasons.push('profilesTable');
    return reasons.length > 0 ? { wsId: w.id, wsName: w.name, wsProfileId: w.profileId, wsGeneratorName: w.generatorName || '', wsGeneratorEpaId: w.generatorEpaId || '', matchedBy: reasons } : null;
  }).filter(Boolean);
  res.json({
    searchName: searchName,
    generator: gen ? { id: gen.id, name: gen.name, epaId: gen.epaId, profileIds: gen.profileIds || [] } : null,
    profileRecords: matchingProfiles.map(function(p) { return { profileId: p.profileId, wasteStreamName: p.wasteStreamName, generatorName: p.generatorName }; }),
    matchedWasteStreams: wsMatches,
    totalWasteStreams: allWs.length,
    totalProfiles: (data.profiles || []).length
  });
});

// Debug endpoint - inspect manifest waste line data
app.get('/api/debug/manifest/:id', function(req, res) {
  var manifest = null;
  for (var i = 0; i < (data.manifests || []).length; i++) {
    if (data.manifests[i].id === req.params.id) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).json({ error: 'Not found' });
  var debug = { id: manifest.id, wasteLineCount: manifest.wasteLineCount };
  for (var w = 1; w <= 10; w++) {
    var desc = manifest['waste' + w + 'Description'] || '';
    var pid = manifest['waste' + w + 'ProfileId'] || '';
    var csize = manifest['waste' + w + 'ContainerSize'] || '';
    var ctype = manifest['waste' + w + 'ContainerType'] || '';
    if (desc || pid) {
      debug['waste' + w] = { desc: desc, profileId: pid, containerSize: csize, containerType: ctype };
    }
  }
  debug.specialHandling = manifest.specialHandling || '';
  debug.specialHandling2 = manifest.specialHandling2 || '';
  debug.specialHandling3 = manifest.specialHandling3 || '';
  debug.alignment = { colShift: colShift, rowShift: rowShift, customAlignment: customAlignment ? 'yes' : 'no' };
  res.json(debug);
});

// Alignment system - clean slate for v26
// colShift: positive moves text RIGHT, negative moves text LEFT (global fine-tune)
var customAlignment = data.customAlignment || null;
var previousAlignment = data.previousAlignment || null;
var colShift = (typeof data.colShift === 'number') ? data.colShift : 0;
var rowShift = (typeof data.rowShift === 'number') ? data.rowShift : 0;

// V26 migration: complete alignment reset for Epson LQ-590II pinfeed setup
if (!data.migratedToV26) {
  customAlignment = null;
  delete data.customAlignment;
  previousAlignment = null;
  delete data.previousAlignment;
  colShift = 0;
  data.colShift = 0;
  rowShift = 0;
  data.rowShift = 0;
  // Clean up old alignment variables
  delete data.colOffset;
  delete data.leftMargin;
  data.migratedToV26 = true;
  saveData(data);
  console.log('V26 migration: complete alignment reset for Epson LQ-590II pinfeed');
}

// V38 migration: MAP columns shifted -10, reset colShift to 0
if (!data.migratedToV38) {
  customAlignment = null;
  delete data.customAlignment;
  previousAlignment = null;
  delete data.previousAlignment;
  colShift = 0;
  data.colShift = 0;
  rowShift = 0;
  data.rowShift = 0;
  data.migratedToV38 = true;
  saveData(data);
  console.log('V38 migration: MAP columns shifted -10, reset shifts to 0');
}

// Saved defaults: when user clicks "Set Current as Default", current positions are stored here
// These override the hardcoded MAPs as the baseline
var savedDefaults = data.savedDefaults || null;
var savedDefaults22a = data.savedDefaults22a || null;

function getBaseMap() {
  return savedDefaults || FORM_8700_MAP;
}

function getBaseRawMap() {
  // For RAW_MAP, we compute from saved defaults using delta approach (same as getActiveRawMap)
  if (!savedDefaults) return RAW_MAP;
  var merged = {};
  var keys = Object.keys(RAW_MAP);
  for (var i = 0; i < keys.length; i++) {
    var key = keys[i];
    if (savedDefaults[key] && FORM_8700_MAP[key]) {
      var deltaRow = savedDefaults[key].row - FORM_8700_MAP[key].row;
      var deltaCol = savedDefaults[key].col - FORM_8700_MAP[key].col;
      merged[key] = { row: RAW_MAP[key].row + deltaRow, col: RAW_MAP[key].col + deltaCol };
    } else {
      merged[key] = RAW_MAP[key];
    }
  }
  return merged;
}

function getBaseRaw22aMap() {
  return savedDefaults22a || RAW_22A_MAP;
}

function getBaseForm22aMap() {
  return savedDefaults22a || FORM_8700_22A_MAP;
}

function getActiveMap() {
  var base = getBaseMap();
  if (!customAlignment) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (customAlignment[keys[i]]) {
      merged[keys[i]] = customAlignment[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

app.get('/api/alignment', function(req, res) {
  // Re-sync in-memory vars from data object to ensure they're current after saves
  colShift = (typeof data.colShift === 'number') ? data.colShift : 0;
  rowShift = (typeof data.rowShift === 'number') ? data.rowShift : 0;
  customAlignment = data.customAlignment || null;
  previousAlignment = data.previousAlignment || null;
  savedDefaults = data.savedDefaults || null;
  console.log('Alignment GET: colShift=' + colShift + ', rowShift=' + rowShift + ', customAlignment=' + (customAlignment ? 'yes(' + Object.keys(customAlignment).length + ' keys)' : 'null') + ', savedDefaults=' + (savedDefaults ? 'yes' : 'no'));
  res.json({
    fields: getActiveMap(),
    map: getActiveMap(),
    defaults: getBaseMap(),
    hasPrevious: previousAlignment !== null,
    hasSavedDefaults: savedDefaults !== null,
    colShift: colShift,
    rowShift: rowShift
  });
});

app.put('/api/alignment', function(req, res) {
  console.log('Alignment SAVE: colShift=' + req.body.colShift + ', rowShift=' + req.body.rowShift + ', fieldsKeys=' + (req.body.fields ? Object.keys(req.body.fields).length : 'null'));
  previousAlignment = customAlignment ? JSON.parse(JSON.stringify(customAlignment)) : null;
  data.previousAlignment = previousAlignment;
  customAlignment = req.body.fields || req.body.map || null;
  data.customAlignment = customAlignment;
  if (typeof req.body.colShift === 'number') {
    colShift = req.body.colShift;
    data.colShift = colShift;
  }
  if (typeof req.body.rowShift === 'number') {
    rowShift = req.body.rowShift;
    data.rowShift = rowShift;
  }
  saveData(data);
  console.log('Alignment SAVED: colShift=' + data.colShift + ', rowShift=' + data.rowShift + ', customAlignment=' + (data.customAlignment ? 'yes' : 'no'));
  // Verify by reading back from disk and re-sync in-memory vars
  try {
    var verify = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    console.log('Alignment VERIFY from disk: colShift=' + verify.colShift + ', rowShift=' + verify.rowShift);
    // Re-sync in-memory from what's actually on disk
    colShift = (typeof verify.colShift === 'number') ? verify.colShift : 0;
    rowShift = (typeof verify.rowShift === 'number') ? verify.rowShift : 0;
    customAlignment = verify.customAlignment || null;
    previousAlignment = verify.previousAlignment || null;
  } catch (e) {
    console.error('Alignment VERIFY FAILED:', e.message);
  }
  res.json({ ok: true, colShift: colShift, rowShift: rowShift });
});

app.post('/api/alignment/reset', function(req, res) {
  previousAlignment = customAlignment ? JSON.parse(JSON.stringify(customAlignment)) : null;
  data.previousAlignment = previousAlignment;
  customAlignment = null;
  delete data.customAlignment;
  colShift = 0;
  data.colShift = 0;
  rowShift = 0;
  data.rowShift = 0;
  saveData(data);
  res.json({ ok: true });
});

app.post('/api/alignment/undo', function(req, res) {
  if (previousAlignment === null) {
    return res.json({ ok: false, message: 'No previous settings to restore' });
  }
  var temp = customAlignment ? JSON.parse(JSON.stringify(customAlignment)) : null;
  customAlignment = JSON.parse(JSON.stringify(previousAlignment));
  previousAlignment = temp;
  data.customAlignment = customAlignment;
  data.previousAlignment = previousAlignment;
  saveData(data);
  res.json({ ok: true, fields: getActiveMap(), map: getActiveMap(), colShift: colShift, rowShift: rowShift });
});

// Bake current alignment as new defaults (main form)
app.post('/api/alignment/bake-defaults', function(req, res) {
  var current = getActiveMap();
  savedDefaults = JSON.parse(JSON.stringify(current));
  data.savedDefaults = savedDefaults;
  // Clear custom overrides since they're now baked into defaults
  previousAlignment = customAlignment ? JSON.parse(JSON.stringify(customAlignment)) : null;
  data.previousAlignment = previousAlignment;
  customAlignment = null;
  delete data.customAlignment;
  colShift = 0;
  data.colShift = 0;
  rowShift = 0;
  data.rowShift = 0;
  saveData(data);
  console.log('Alignment BAKED: savedDefaults now has ' + Object.keys(savedDefaults).length + ' fields');
  res.json({ ok: true, message: 'Current settings saved as new defaults' });
});

// 22A (Continuation Page) Alignment System
var customAlignment22a = data.customAlignment22a || null;
var previousAlignment22a = data.previousAlignment22a || null;

function getActiveRaw22aMap() {
  var base = getBaseRaw22aMap();
  if (!customAlignment22a) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (customAlignment22a[keys[i]]) {
      merged[keys[i]] = customAlignment22a[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

function getActiveForm22aMap() {
  var base = getBaseForm22aMap();
  if (!customAlignment22a) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (customAlignment22a[keys[i]]) {
      merged[keys[i]] = customAlignment22a[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

app.get('/api/alignment22a', function(req, res) {
  // Re-sync in-memory vars from data object
  customAlignment22a = data.customAlignment22a || null;
  previousAlignment22a = data.previousAlignment22a || null;
  savedDefaults22a = data.savedDefaults22a || null;
  console.log('Alignment22a GET: customAlignment22a=' + (customAlignment22a ? 'yes(' + Object.keys(customAlignment22a).length + ' keys)' : 'null') + ', savedDefaults22a=' + (savedDefaults22a ? 'yes' : 'no'));
  res.json({
    fields: getActiveRaw22aMap(),
    map: getActiveRaw22aMap(),
    defaults: getBaseRaw22aMap(),
    colShift: (typeof data.colShift22a === 'number') ? data.colShift22a : 0,
    rowShift: (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0,
    hasPrevious: previousAlignment22a !== null,
    hasSavedDefaults: savedDefaults22a !== null
  });
});

app.put('/api/alignment22a', function(req, res) {
  console.log('Alignment22a SAVE: fieldsKeys=' + (req.body.fields ? Object.keys(req.body.fields).length : 'null'));
  previousAlignment22a = customAlignment22a ? JSON.parse(JSON.stringify(customAlignment22a)) : null;
  data.previousAlignment22a = previousAlignment22a;
  data.previousColShift22a = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
  data.previousRowShift22a = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
  customAlignment22a = req.body.fields || req.body.map || null;
  data.customAlignment22a = customAlignment22a;
  if (typeof req.body.colShift === 'number') data.colShift22a = req.body.colShift;
  if (typeof req.body.rowShift === 'number') data.rowShift22a = req.body.rowShift;
  saveData(data);
  console.log('Alignment22a SAVED: customAlignment22a=' + (data.customAlignment22a ? 'yes' : 'no') + ', colShift=' + data.colShift22a + ', rowShift=' + data.rowShift22a);
  res.json({ ok: true });
});

app.post('/api/alignment22a/reset', function(req, res) {
  previousAlignment22a = customAlignment22a ? JSON.parse(JSON.stringify(customAlignment22a)) : null;
  data.previousAlignment22a = previousAlignment22a;
  data.previousColShift22a = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
  data.previousRowShift22a = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
  customAlignment22a = null;
  delete data.customAlignment22a;
  data.colShift22a = 0;
  data.rowShift22a = 0;
  saveData(data);
  res.json({ ok: true });
});

app.post('/api/alignment22a/undo', function(req, res) {
  if (previousAlignment22a === null) {
    return res.json({ ok: false, message: 'No previous settings to restore' });
  }
  var temp = customAlignment22a ? JSON.parse(JSON.stringify(customAlignment22a)) : null;
  var tempCs = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
  var tempRs = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
  customAlignment22a = JSON.parse(JSON.stringify(previousAlignment22a));
  previousAlignment22a = temp;
  data.customAlignment22a = customAlignment22a;
  data.previousAlignment22a = previousAlignment22a;
  data.colShift22a = (typeof data.previousColShift22a === 'number') ? data.previousColShift22a : 0;
  data.rowShift22a = (typeof data.previousRowShift22a === 'number') ? data.previousRowShift22a : 0;
  data.previousColShift22a = tempCs;
  data.previousRowShift22a = tempRs;
  saveData(data);
  res.json({ ok: true, fields: getActiveRaw22aMap(), map: getActiveRaw22aMap(), colShift: data.colShift22a, rowShift: data.rowShift22a });
});

// Bake current alignment as new defaults (22A continuation page)
app.post('/api/alignment22a/bake-defaults', function(req, res) {
  var current = getActiveRaw22aMap();
  savedDefaults22a = JSON.parse(JSON.stringify(current));
  data.savedDefaults22a = savedDefaults22a;
  // Clear custom overrides since they're now baked into defaults
  previousAlignment22a = customAlignment22a ? JSON.parse(JSON.stringify(customAlignment22a)) : null;
  data.previousAlignment22a = previousAlignment22a;
  customAlignment22a = null;
  delete data.customAlignment22a;
  saveData(data);
  console.log('Alignment22a BAKED: savedDefaults22a now has ' + Object.keys(savedDefaults22a).length + ' fields');
  res.json({ ok: true, message: 'Current 22A settings saved as new defaults' });
});

// ==========================================
// HAZARDOUS WASTE LABEL SYSTEM
// ==========================================
// Label positions for 6"x6" pre-printed Labelmaster/Landsberg label (part #1174351)
// 72 cols at 12 CPI, 36 rows at 6 LPI
var LABEL_MAP = {
  dotShippingName1:  { row: 14, col: 3 },   // Fill area below "SHIPPING NAME" header
  dotShippingName2:  { row: 15, col: 3 },
  profileNumber:     { row: 16, col: 25 },  // Waste profile # centered below DOT name
  genPhone:          { row: 18, col: 42 },  // Right of "TELEPHONE"
  genName:           { row: 19, col: 10 },  // Right of "NAME"
  genAddress:        { row: 20, col: 14 },  // Right of "ADDRESS"
  genCityStateZip:   { row: 21, col: 10 },  // Right of "CITY"
  epaId:             { row: 24, col: 8 },   // Below "EPA ID#:"
  epaWasteNum:       { row: 24, col: 35 },  // Below "E.P.A. WASTE#:"
  epaWasteNum2:      { row: 25, col: 35 },  // Overflow waste codes (4th+)
  stateWasteCode:    { row: 25, col: 55 },  // Below "STATE WASTE CODE:"
  accumStartDate:    { row: 27, col: 20 },  // Right of "START DATE"
  manifestTrackNo:   { row: 27, col: 48 },  // Right of "TRACKING NO."
  contentsUN:        { row: 29, col: 20 },  // Large UN/NA number centered in contents area
  contents1:         { row: 30, col: 3 },   // Below "COMPOSITION"
  contents2:         { row: 31, col: 3 },
  physStateSolid:    { row: 32, col: 8 },   // Under "SOLID"
  physStateLiquid:   { row: 32, col: 16 },  // Under "LIQUID"
  physStateGas:      { row: 32, col: 24 },  // Under "GAS"
  hazPropFlammable:  { row: 31, col: 44 },  // Under "FLAMMABLE"
  hazPropCorrosive:  { row: 32, col: 32 },  // Under "CORROSIVE"
  hazPropReactivity: { row: 32, col: 44 },  // Under "REACTIVITY"
  hazPropToxic:      { row: 31, col: 58 },  // Under "TOXIC"
  hazPropOther:      { row: 32, col: 55 }   // Under "OTHER"
};

// Label alignment system (same pattern as 22A)
var savedDefaultsLabel = data.savedDefaultsLabel || null;
var customAlignmentLabel = data.customAlignmentLabel || null;
var previousAlignmentLabel = data.previousAlignmentLabel || null;

function getBaseLabelMap() {
  return savedDefaultsLabel || LABEL_MAP;
}

function getActiveLabelMap() {
  var base = getBaseLabelMap();
  if (!customAlignmentLabel) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (customAlignmentLabel[keys[i]]) {
      merged[keys[i]] = customAlignmentLabel[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

// Label alignment endpoints
app.get('/api/alignment-label', function(req, res) {
  customAlignmentLabel = data.customAlignmentLabel || null;
  previousAlignmentLabel = data.previousAlignmentLabel || null;
  savedDefaultsLabel = data.savedDefaultsLabel || null;
  res.json({
    fields: getActiveLabelMap(),
    map: getActiveLabelMap(),
    defaults: getBaseLabelMap(),
    colShift: (typeof data.colShiftLabel === 'number') ? data.colShiftLabel : 0,
    rowShift: (typeof data.rowShiftLabel === 'number') ? data.rowShiftLabel : 0,
    hasPrevious: !!previousAlignmentLabel,
    hasSavedDefaults: !!savedDefaultsLabel
  });
});

app.put('/api/alignment-label', function(req, res) {
  previousAlignmentLabel = customAlignmentLabel ? JSON.parse(JSON.stringify(customAlignmentLabel)) : null;
  data.previousAlignmentLabel = previousAlignmentLabel;
  data.previousColShiftLabel = (typeof data.colShiftLabel === 'number') ? data.colShiftLabel : 0;
  data.previousRowShiftLabel = (typeof data.rowShiftLabel === 'number') ? data.rowShiftLabel : 0;
  customAlignmentLabel = req.body.fields || null;
  data.customAlignmentLabel = customAlignmentLabel;
  if (typeof req.body.colShift === 'number') data.colShiftLabel = req.body.colShift;
  if (typeof req.body.rowShift === 'number') data.rowShiftLabel = req.body.rowShift;
  saveData(data);
  res.json({ ok: true, fields: getActiveLabelMap() });
});

app.post('/api/alignment-label/reset', function(req, res) {
  previousAlignmentLabel = customAlignmentLabel ? JSON.parse(JSON.stringify(customAlignmentLabel)) : null;
  data.previousAlignmentLabel = previousAlignmentLabel;
  data.previousColShiftLabel = (typeof data.colShiftLabel === 'number') ? data.colShiftLabel : 0;
  data.previousRowShiftLabel = (typeof data.rowShiftLabel === 'number') ? data.rowShiftLabel : 0;
  customAlignmentLabel = null;
  delete data.customAlignmentLabel;
  data.colShiftLabel = 0;
  data.rowShiftLabel = 0;
  saveData(data);
  res.json({ ok: true, fields: getActiveLabelMap() });
});

app.post('/api/alignment-label/undo', function(req, res) {
  if (!previousAlignmentLabel) return res.json({ ok: false, message: 'No previous settings' });
  var tempCs = (typeof data.colShiftLabel === 'number') ? data.colShiftLabel : 0;
  var tempRs = (typeof data.rowShiftLabel === 'number') ? data.rowShiftLabel : 0;
  customAlignmentLabel = JSON.parse(JSON.stringify(previousAlignmentLabel));
  data.customAlignmentLabel = customAlignmentLabel;
  previousAlignmentLabel = null;
  data.previousAlignmentLabel = null;
  data.colShiftLabel = (typeof data.previousColShiftLabel === 'number') ? data.previousColShiftLabel : 0;
  data.rowShiftLabel = (typeof data.previousRowShiftLabel === 'number') ? data.previousRowShiftLabel : 0;
  data.previousColShiftLabel = tempCs;
  data.previousRowShiftLabel = tempRs;
  saveData(data);
  res.json({ ok: true, fields: getActiveLabelMap(), map: getActiveLabelMap(), colShift: data.colShiftLabel, rowShift: data.rowShiftLabel });
});

app.post('/api/alignment-label/bake-defaults', function(req, res) {
  var current = getActiveLabelMap();
  savedDefaultsLabel = JSON.parse(JSON.stringify(current));
  data.savedDefaultsLabel = savedDefaultsLabel;
  previousAlignmentLabel = customAlignmentLabel ? JSON.parse(JSON.stringify(customAlignmentLabel)) : null;
  data.previousAlignmentLabel = previousAlignmentLabel;
  customAlignmentLabel = null;
  delete data.customAlignmentLabel;
  saveData(data);
  res.json({ ok: true, message: 'Current label settings saved as new defaults' });
});

// Non-Haz alignment system (same form as hazardous, separate alignment)
var savedDefaultsNonhaz = data.savedDefaultsNonhaz || null;
var customAlignmentNonhaz = data.customAlignmentNonhaz || null;
var previousAlignmentNonhaz = data.previousAlignmentNonhaz || null;

function getBaseNonhazMap() {
  return savedDefaultsNonhaz || FORM_8700_MAP;
}

function getActiveNonhazMap() {
  var base = getBaseNonhazMap();
  if (!customAlignmentNonhaz) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (customAlignmentNonhaz[keys[i]]) {
      merged[keys[i]] = customAlignmentNonhaz[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

// Non-Haz RAW map - compute deltas from FORM_8700_MAP to apply to RAW_MAP
// Same approach as getActiveRawMap() but using non-haz alignment data
function getActiveNonhazRawMap() {
  var base = RAW_MAP;
  if (!customAlignmentNonhaz) return base;
  var baseForm = getBaseNonhazMap();
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    var key = keys[i];
    if (customAlignmentNonhaz[key] && baseForm[key]) {
      var deltaRow = customAlignmentNonhaz[key].row - baseForm[key].row;
      var deltaCol = customAlignmentNonhaz[key].col - baseForm[key].col;
      merged[key] = { row: base[key].row + deltaRow, col: base[key].col + deltaCol };
    } else {
      merged[key] = base[key];
    }
  }
  return merged;
}

// Non-Haz 22A alignment (same base as hazardous 22A)
var savedDefaultsNonhaz22a = data.savedDefaultsNonhaz22a || null;
var customAlignmentNonhaz22a = data.customAlignmentNonhaz22a || null;

function getBaseNonhaz22aMap() {
  return savedDefaultsNonhaz22a || FORM_22A_MAP;
}

function getActiveNonhaz22aMap() {
  var base = getBaseNonhaz22aMap();
  if (!customAlignmentNonhaz22a) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (customAlignmentNonhaz22a[keys[i]]) {
      merged[keys[i]] = customAlignmentNonhaz22a[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

function getBaseNonhazRaw22aMap() {
  return data.savedDefaultsNonhazRaw22a || RAW_22A_MAP;
}

function getActiveNonhazRaw22aMap() {
  var base = getBaseNonhazRaw22aMap();
  if (!data.customAlignmentNonhazRaw22a) return base;
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    if (data.customAlignmentNonhazRaw22a[keys[i]]) {
      merged[keys[i]] = data.customAlignmentNonhazRaw22a[keys[i]];
    } else {
      merged[keys[i]] = base[keys[i]];
    }
  }
  return merged;
}

// Non-Haz alignment endpoints
app.get('/api/alignment-nonhaz', function(req, res) {
  customAlignmentNonhaz = data.customAlignmentNonhaz || null;
  previousAlignmentNonhaz = data.previousAlignmentNonhaz || null;
  savedDefaultsNonhaz = data.savedDefaultsNonhaz || null;
  res.json({
    fields: getActiveNonhazMap(),
    map: getActiveNonhazMap(),
    defaults: getBaseNonhazMap(),
    colShift: (typeof data.colShiftNonhaz === 'number') ? data.colShiftNonhaz : 0,
    rowShift: (typeof data.rowShiftNonhaz === 'number') ? data.rowShiftNonhaz : 0,
    hasPrevious: !!previousAlignmentNonhaz,
    hasSavedDefaults: !!savedDefaultsNonhaz
  });
});

app.put('/api/alignment-nonhaz', function(req, res) {
  previousAlignmentNonhaz = customAlignmentNonhaz ? JSON.parse(JSON.stringify(customAlignmentNonhaz)) : null;
  data.previousAlignmentNonhaz = previousAlignmentNonhaz;
  data.previousColShiftNonhaz = (typeof data.colShiftNonhaz === 'number') ? data.colShiftNonhaz : 0;
  data.previousRowShiftNonhaz = (typeof data.rowShiftNonhaz === 'number') ? data.rowShiftNonhaz : 0;
  customAlignmentNonhaz = req.body.fields || null;
  data.customAlignmentNonhaz = customAlignmentNonhaz;
  if (typeof req.body.colShift === 'number') data.colShiftNonhaz = req.body.colShift;
  if (typeof req.body.rowShift === 'number') data.rowShiftNonhaz = req.body.rowShift;
  saveData(data);
  res.json({ ok: true, fields: getActiveNonhazMap() });
});

app.post('/api/alignment-nonhaz/reset', function(req, res) {
  previousAlignmentNonhaz = customAlignmentNonhaz ? JSON.parse(JSON.stringify(customAlignmentNonhaz)) : null;
  data.previousAlignmentNonhaz = previousAlignmentNonhaz;
  data.previousColShiftNonhaz = (typeof data.colShiftNonhaz === 'number') ? data.colShiftNonhaz : 0;
  data.previousRowShiftNonhaz = (typeof data.rowShiftNonhaz === 'number') ? data.rowShiftNonhaz : 0;
  customAlignmentNonhaz = null;
  delete data.customAlignmentNonhaz;
  data.colShiftNonhaz = 0;
  data.rowShiftNonhaz = 0;
  saveData(data);
  res.json({ ok: true, fields: getActiveNonhazMap() });
});

app.post('/api/alignment-nonhaz/undo', function(req, res) {
  if (!previousAlignmentNonhaz) return res.json({ ok: false, message: 'No previous settings' });
  var tempCs = (typeof data.colShiftNonhaz === 'number') ? data.colShiftNonhaz : 0;
  var tempRs = (typeof data.rowShiftNonhaz === 'number') ? data.rowShiftNonhaz : 0;
  customAlignmentNonhaz = JSON.parse(JSON.stringify(previousAlignmentNonhaz));
  data.customAlignmentNonhaz = customAlignmentNonhaz;
  previousAlignmentNonhaz = null;
  data.previousAlignmentNonhaz = null;
  data.colShiftNonhaz = (typeof data.previousColShiftNonhaz === 'number') ? data.previousColShiftNonhaz : 0;
  data.rowShiftNonhaz = (typeof data.previousRowShiftNonhaz === 'number') ? data.previousRowShiftNonhaz : 0;
  data.previousColShiftNonhaz = tempCs;
  data.previousRowShiftNonhaz = tempRs;
  saveData(data);
  res.json({ ok: true, fields: getActiveNonhazMap(), map: getActiveNonhazMap(), colShift: data.colShiftNonhaz, rowShift: data.rowShiftNonhaz });
});

app.post('/api/alignment-nonhaz/bake-defaults', function(req, res) {
  var current = getActiveNonhazMap();
  savedDefaultsNonhaz = JSON.parse(JSON.stringify(current));
  data.savedDefaultsNonhaz = savedDefaultsNonhaz;
  previousAlignmentNonhaz = customAlignmentNonhaz ? JSON.parse(JSON.stringify(customAlignmentNonhaz)) : null;
  data.previousAlignmentNonhaz = previousAlignmentNonhaz;
  customAlignmentNonhaz = null;
  delete data.customAlignmentNonhaz;
  saveData(data);
  res.json({ ok: true, message: 'Current non-haz settings saved as new defaults' });
});

// Non-Haz continuation (22A) alignment endpoints - drive the raw map used by Print with Epson (nonhaz-direct)
app.get('/api/alignment-nonhaz22a', function(req, res) {
  res.json({
    fields: getActiveNonhazRaw22aMap(),
    map: getActiveNonhazRaw22aMap(),
    defaults: getBaseNonhazRaw22aMap(),
    colShift: (typeof data.colShiftNonhaz22a === 'number') ? data.colShiftNonhaz22a : ((typeof data.colShift22a === 'number') ? data.colShift22a : 0),
    rowShift: (typeof data.rowShiftNonhaz22a === 'number') ? data.rowShiftNonhaz22a : ((typeof data.rowShift22a === 'number') ? data.rowShift22a : 0),
    hasPrevious: !!data.previousAlignmentNonhazRaw22a,
    hasSavedDefaults: !!data.savedDefaultsNonhazRaw22a
  });
});

app.put('/api/alignment-nonhaz22a', function(req, res) {
  data.previousAlignmentNonhazRaw22a = data.customAlignmentNonhazRaw22a ? JSON.parse(JSON.stringify(data.customAlignmentNonhazRaw22a)) : null;
  data.previousColShiftNonhaz22a = (typeof data.colShiftNonhaz22a === 'number') ? data.colShiftNonhaz22a : 0;
  data.previousRowShiftNonhaz22a = (typeof data.rowShiftNonhaz22a === 'number') ? data.rowShiftNonhaz22a : 0;
  data.customAlignmentNonhazRaw22a = req.body.fields || req.body.map || null;
  if (typeof req.body.colShift === 'number') data.colShiftNonhaz22a = req.body.colShift;
  if (typeof req.body.rowShift === 'number') data.rowShiftNonhaz22a = req.body.rowShift;
  saveData(data);
  res.json({ ok: true, fields: getActiveNonhazRaw22aMap() });
});

app.post('/api/alignment-nonhaz22a/reset', function(req, res) {
  data.previousAlignmentNonhazRaw22a = data.customAlignmentNonhazRaw22a ? JSON.parse(JSON.stringify(data.customAlignmentNonhazRaw22a)) : null;
  data.previousColShiftNonhaz22a = (typeof data.colShiftNonhaz22a === 'number') ? data.colShiftNonhaz22a : 0;
  data.previousRowShiftNonhaz22a = (typeof data.rowShiftNonhaz22a === 'number') ? data.rowShiftNonhaz22a : 0;
  delete data.customAlignmentNonhazRaw22a;
  data.colShiftNonhaz22a = 0;
  data.rowShiftNonhaz22a = 0;
  saveData(data);
  res.json({ ok: true, fields: getActiveNonhazRaw22aMap() });
});

app.post('/api/alignment-nonhaz22a/undo', function(req, res) {
  if (!data.previousAlignmentNonhazRaw22a) return res.json({ ok: false, message: 'No previous settings' });
  var tempCsNh22 = (typeof data.colShiftNonhaz22a === 'number') ? data.colShiftNonhaz22a : 0;
  var tempRsNh22 = (typeof data.rowShiftNonhaz22a === 'number') ? data.rowShiftNonhaz22a : 0;
  data.customAlignmentNonhazRaw22a = JSON.parse(JSON.stringify(data.previousAlignmentNonhazRaw22a));
  data.previousAlignmentNonhazRaw22a = null;
  data.colShiftNonhaz22a = (typeof data.previousColShiftNonhaz22a === 'number') ? data.previousColShiftNonhaz22a : 0;
  data.rowShiftNonhaz22a = (typeof data.previousRowShiftNonhaz22a === 'number') ? data.previousRowShiftNonhaz22a : 0;
  data.previousColShiftNonhaz22a = tempCsNh22;
  data.previousRowShiftNonhaz22a = tempRsNh22;
  saveData(data);
  res.json({ ok: true, fields: getActiveNonhazRaw22aMap(), map: getActiveNonhazRaw22aMap(), colShift: data.colShiftNonhaz22a, rowShift: data.rowShiftNonhaz22a });
});

app.post('/api/alignment-nonhaz22a/bake-defaults', function(req, res) {
  data.savedDefaultsNonhazRaw22a = JSON.parse(JSON.stringify(getActiveNonhazRaw22aMap()));
  data.previousAlignmentNonhazRaw22a = data.customAlignmentNonhazRaw22a ? JSON.parse(JSON.stringify(data.customAlignmentNonhazRaw22a)) : null;
  delete data.customAlignmentNonhazRaw22a;
  saveData(data);
  res.json({ ok: true, message: 'Current non-haz continuation settings saved as new defaults' });
});

// Label CRUD endpoints
app.get('/api/labels', function(req, res) {
  res.json(data.labels || []);
});

app.post('/api/labels', function(req, res) {
  var label = req.body;
  label.id = Date.now().toString();
  label.createdAt = new Date().toISOString();
  if (!data.labels) data.labels = [];
  data.labels.push(label);
  saveData(data);
  res.json(label);
});

app.put('/api/labels/:id', function(req, res) {
  var idx = -1;
  for (var i = 0; i < (data.labels || []).length; i++) {
    if (data.labels[i].id === req.params.id) { idx = i; break; }
  }
  if (idx === -1) return res.status(404).json({ error: 'Label not found' });
  data.labels[idx] = Object.assign(data.labels[idx], req.body);
  saveData(data);
  res.json(data.labels[idx]);
});

app.delete('/api/labels/:id', function(req, res) {
  data.labels = (data.labels || []).filter(function(l) { return l.id !== req.params.id; });
  saveData(data);
  res.json({ ok: true });
});

// Generate labels from a manifest (one per waste line)
app.post('/api/labels/from-manifest/:manifestId', function(req, res) {
  var manifest = null;
  for (var i = 0; i < data.manifests.length; i++) {
    if (data.manifests[i].id === req.params.manifestId) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).json({ error: 'Manifest not found' });

  // Accept optional counts per waste line: { "counts": { "1": 3, "2": 1 } }
  var counts = (req.body && req.body.counts) ? req.body.counts : {};
  // If batchPrint flag is set, labels are temporary and will be cleaned up after printing
  var isBatchPrint = !!(req.body && req.body.batchPrint);

  var wasteLineCount = parseInt(manifest.wasteLineCount) || 4;
  var labels = [];
  for (var w = 1; w <= wasteLineCount; w++) {
    var desc = manifest['waste' + w + 'Description'] || '';
    if (!desc.trim()) continue;

    // How many labels for this line? Default to 1 if not specified
    var labelCount = parseInt(counts[String(w)]) || 1;
    if (labelCount < 1) labelCount = 1;

    // Build city/state/zip — use site location first, fall back to mailing
    var cityStateZip = manifest.genSiteCityStZip || manifest.generatorCityStZip || '';
    if (!cityStateZip) {
      if (manifest.generatorMailCity) cityStateZip += manifest.generatorMailCity;
      if (manifest.generatorMailState) cityStateZip += (cityStateZip ? ', ' : '') + manifest.generatorMailState;
      if (manifest.generatorMailZip) cityStateZip += ' ' + manifest.generatorMailZip;
    }

    // Parse waste codes
    var wasteCodes = (manifest['waste' + w + 'WasteCodes'] || '').trim();

    // Look up profile number from waste stream if profileId is set
    var profileNum = manifest['waste' + w + 'ProfileId'] || '';
    if (profileNum) {
      // Check if it matches a waste stream's profileId for the full number
      for (var ws = 0; ws < (data.wasteStreams || []).length; ws++) {
        if (data.wasteStreams[ws].id === profileNum || data.wasteStreams[ws].profileId === profileNum) {
          profileNum = data.wasteStreams[ws].profileId || profileNum;
          break;
        }
      }
    }

    for (var lc = 0; lc < labelCount; lc++) {
      var label = {
        id: Date.now().toString() + '-' + w + '-' + lc,
        createdAt: new Date().toISOString(),
        manifestId: manifest.id,
        wasteLineNum: w,
        dotShippingName: desc,
        profileNumber: profileNum,
        genName: manifest.generatorName || '',
        genAddress: manifest.genSiteAddress || manifest.generatorAddress || '',
        genCityStateZip: cityStateZip,
        genPhone: manifest.generatorPhone || '',
        epaId: manifest.generatorEpaId || '',
        epaWasteNum: wasteCodes,
        stateWasteCode: '',
        accumStartDate: '',
        manifestTrackNo: manifest.manifestTrackingNum || manifest.manifestTrackingNumber || '',
        contents: '',
        physicalState: '',
        hazProps: { flammable: false, corrosive: false, reactivity: false, toxic: false, other: false },
        _batchPrint: isBatchPrint || false
      };
      labels.push(label);
      if (!data.labels) data.labels = [];
      data.labels.push(label);
    }
  }
  saveData(data);
  res.json(labels);
});

// Print a single label (HTML positioned output for dot matrix)
app.get('/api/print/label/:id', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('Label print: failed to re-read data:', e.message); }
  var label = null;
  for (var i = 0; i < (data.labels || []).length; i++) {
    if (data.labels[i].id === req.params.id) { label = data.labels[i]; break; }
  }
  if (!label) return res.status(404).send('Label not found');

  // Re-sync alignment
  customAlignmentLabel = data.customAlignmentLabel || null;
  var M = getActiveLabelMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(M, _fo);

  var CPI = 12;
  var LPI = 6;
  var BASE_LEFT_OFFSET = 0;
  var BASE_TOP_OFFSET = 0;
  var labelColShift = (typeof data.colShiftLabel === 'number') ? data.colShiftLabel : 0;
  var labelRowShift = (typeof data.rowShiftLabel === 'number') ? data.rowShiftLabel : 0;
  // My Printer per-browser offsets are in character/row positions - convert to inches
  var colOffsetIn = BASE_LEFT_OFFSET + (labelColShift / CPI) + ((parseFloat(req.query.colOffset) || 0) / CPI);
  var rowOffsetIn = BASE_TOP_OFFSET + (labelRowShift / LPI) + ((parseFloat(req.query.rowOffset) || 0) / LPI);

  var placements = [];

  function place(fieldKey, text) {
    if (!text || !M[fieldKey]) return;
    placements.push({ row: M[fieldKey].row, col: M[fieldKey].col, text: String(text) });
  }

  // DOT Shipping Name (wrap to 2 lines at ~60 chars)
  var dotName = (label.dotShippingName || '').trim();
  if (dotName.length > 60) {
    // Word wrap
    var words = dotName.split(' ');
    var line1 = '';
    var lineIdx = 0;
    for (var wi = 0; wi < words.length; wi++) {
      if (line1.length + words[wi].length + 1 > 60 && line1.length > 0) {
        lineIdx = wi;
        break;
      }
      line1 += (line1 ? ' ' : '') + words[wi];
      lineIdx = wi + 1;
    }
    var line2 = words.slice(lineIdx).join(' ');
    place('dotShippingName1', line1);
    place('dotShippingName2', line2);
  } else {
    place('dotShippingName1', dotName);
  }

  // Generator info
  place('genName', label.genName);
  place('genAddress', label.genAddress);
  place('genCityStateZip', label.genCityStateZip);
  place('genPhone', label.genPhone);

  // Profile number (below DOT shipping name, centered)
  place('profileNumber', label.profileNumber ? 'Profile # ' + label.profileNumber : '');

  // EPA / Waste - split codes: first 3 on main line, rest on overflow line
  place('epaId', label.epaId);
  var allWasteCodes = (label.epaWasteNum || '').trim();
  if (allWasteCodes) {
    var codeList = allWasteCodes.replace(/([A-Za-z]\d{3})/g, ' $1').replace(/\s+/g, ' ').trim().split(' ').filter(Boolean);
    if (codeList.length > 3) {
      place('epaWasteNum', codeList.slice(0, 3).join(' '));
      place('epaWasteNum2', codeList.slice(3).join(' '));
    } else {
      place('epaWasteNum', allWasteCodes);
    }
  }
  place('stateWasteCode', label.stateWasteCode);

  // Dates / Manifest
  place('accumStartDate', label.accumStartDate);
  // Manifest tracking number - fall back to manifest record if label doesn't have it
  var labelTrackNo = label.manifestTrackNo || '';
  if (!labelTrackNo && label.manifestId) {
    for (var mti = 0; mti < (data.manifests || []).length; mti++) {
      if (data.manifests[mti].id === label.manifestId) {
        labelTrackNo = data.manifests[mti].manifestTrackingNum || data.manifests[mti].manifestTrackingNumber || '';
        break;
      }
    }
  }
  if (labelTrackNo && M.manifestTrackNo) {
    placements.push({ row: M.manifestTrackNo.row, col: M.manifestTrackNo.col, text: String(labelTrackNo), medium: true });
  }

  // Extract UN/NA number from DOT shipping name for large display in contents area
  var unNumber = '';
  var dotText = label.dotShippingName || '';
  var unMatch = dotText.match(/\b(UN|NA)\s*(\d{4})\b/i);
  if (unMatch) {
    unNumber = unMatch[1].toUpperCase() + unMatch[2];
  }
  // Place large UN/NA number centered in contents area (rendered with larger font)
  if (unNumber && M.contentsUN) {
    placements.push({ row: M.contentsUN.row, col: M.contentsUN.col, text: unNumber, large: true });
  }

  // Contents (wrap to 2 lines at ~60 chars)
  var contents = (label.contents || '').trim();
  if (contents) {
    var cWords = contents.split(' ');
    var cLines = [''];
    var cLineNum = 0;
    for (var ci = 0; ci < cWords.length && cLineNum < 2; ci++) {
      if (cLines[cLineNum].length + cWords[ci].length + 1 > 60 && cLines[cLineNum].length > 0) {
        cLineNum++;
        if (cLineNum >= 2) break;
        cLines[cLineNum] = '';
      }
      cLines[cLineNum] += (cLines[cLineNum] ? ' ' : '') + cWords[ci];
    }
    if (cLines[0]) place('contents1', cLines[0]);
    if (cLines[1]) place('contents2', cLines[1]);
  }

  // Physical State checkboxes
  if (label.physicalState === 'solid') place('physStateSolid', 'X');
  if (label.physicalState === 'liquid') place('physStateLiquid', 'X');
  if (label.physicalState === 'gas') place('physStateGas', 'X');

  // Hazardous Properties checkboxes
  var hp = label.hazProps || {};
  if (hp.flammable) place('hazPropFlammable', 'X');
  if (hp.corrosive) place('hazPropCorrosive', 'X');
  if (hp.reactivity) place('hazPropReactivity', 'X');
  if (hp.toxic) place('hazPropToxic', 'X');
  if (hp.other) place('hazPropOther', 'X');

  // Build HTML output - continuous feed for pinfeed dot matrix (one sheet, no page breaks)
  var copies = parseInt(req.query.copies) || 1;
  if (copies < 1) copies = 1;
  if (copies > 100) copies = 100;
  var totalHeight = 6 * copies;

  var html = '<!DOCTYPE html><html><head><title>Print Label</title><style>';
  html += '@page { margin: 0; size: 6in ' + totalHeight + 'in; }';
  html += '@media print { body { margin: 0; padding: 0; } .no-print { display: none !important; } }';
  html += 'body { margin: 0; padding: 0; }';
  html += '.sheet { position: relative; width: 6in; height: ' + totalHeight + 'in; }';
  html += '.field { position: absolute; font-family: "Courier New", Courier, monospace; font-size: 10pt; font-weight: bold; line-height: 1; white-space: pre; margin: 0; padding: 0; }';
  html += '.toolbar { padding: 10px; background: #f0f0f0; text-align: center; font-family: sans-serif; }';
  html += '.toolbar button { padding: 8px 20px; font-size: 16px; margin: 0 5px; cursor: pointer; }';
  html += '.toolbar .print-btn { background: #f59e0b; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar .close-btn { background: #6b7280; color: white; border: none; border-radius: 4px; }';
  html += '</style></head><body>';

  html += '<div class="no-print toolbar">';
  html += '<button class="print-btn" onclick="window.print()">Print ' + copies + ' Label' + (copies > 1 ? 's' : '') + '</button>';
  html += '<button class="close-btn" onclick="window.close()">Close</button>';
  html += '<span style="margin-left:20px;font-size:12px;color:#666">6x6 Hazardous Waste Label (' + copies + ' copies). Set paper size to 6x' + totalHeight + ' and margins to None.</span>';
  html += '</div>';

  html += '<div class="sheet">';
  for (var ci = 0; ci < copies; ci++) {
    var pageOffsetIn = ci * 6;
    for (var pi = 0; pi < placements.length; pi++) {
      var p = placements[pi];
      var leftIn = ((p.col - 1) / CPI) + colOffsetIn;
      var topIn = ((p.row - 1) / LPI) + rowOffsetIn + pageOffsetIn;
      var safeText = p.text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
      if (p.large) {
        html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;font-size:36pt;font-weight:bold;letter-spacing:2px;">' + safeText + '</span>';
      } else if (p.medium) {
        html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;font-size:14pt;font-weight:bold;">' + safeText + '</span>';
      } else {
        html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;">' + safeText + '</span>';
      }
    }
  }
  html += '</div>';
  html += '</body></html>';
  res.type('html').send(html);
});

// Batch print all labels for a manifest
app.get('/api/print/labels/manifest/:manifestId', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('Batch label print: failed to re-read data:', e.message); }
  var manifestLabels = (data.labels || []).filter(function(l) { return l.manifestId === req.params.manifestId; });
  if (manifestLabels.length === 0) return res.status(404).send('No labels found for this manifest');

  customAlignmentLabel = data.customAlignmentLabel || null;
  var M = getActiveLabelMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(M, _fo);

  var CPI = 12;
  var LPI = 6;
  var labelColShiftB = (typeof data.colShiftLabel === 'number') ? data.colShiftLabel : 0;
  var labelRowShiftB = (typeof data.rowShiftLabel === 'number') ? data.rowShiftLabel : 0;
  // My Printer per-browser offsets are in character/row positions - convert to inches
  var colOffsetIn = (labelColShiftB / CPI) + ((parseFloat(req.query.colOffset) || 0) / CPI);
  var rowOffsetIn = (labelRowShiftB / LPI) + ((parseFloat(req.query.rowOffset) || 0) / LPI);

  var totalHeight = 6 * manifestLabels.length;
  var html = '<!DOCTYPE html><html><head><title>Print Labels</title><style>';
  html += '@page { margin: 0; size: 6in ' + totalHeight + 'in; }';
  html += '@media print { body { margin: 0; padding: 0; } .no-print { display: none !important; } }';
  html += 'body { margin: 0; padding: 0; }';
  html += '.sheet { position: relative; width: 6in; height: ' + totalHeight + 'in; overflow: visible; }';
  html += '.field { position: absolute; font-family: "Courier New", Courier, monospace; font-size: 10pt; font-weight: bold; line-height: 1; white-space: pre; margin: 0; padding: 0; }';
  html += '.toolbar { padding: 10px; background: #f0f0f0; text-align: center; font-family: sans-serif; }';
  html += '.toolbar button { padding: 8px 20px; font-size: 16px; margin: 0 5px; cursor: pointer; }';
  html += '.toolbar .print-btn { background: #f59e0b; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar .close-btn { background: #6b7280; color: white; border: none; border-radius: 4px; }';
  html += '</style></head><body>';

  html += '<div class="no-print toolbar">';
  html += '<button class="print-btn" onclick="window.print()">Print All Labels (' + manifestLabels.length + ')</button>';
  html += '<button class="close-btn" onclick="window.close()">Close</button>';
  html += '<span style="margin-left:20px;font-size:12px;color:#666">Batch labels - Epson LQ-590II (' + manifestLabels.length + ' labels). Set paper size to 6 x ' + totalHeight + ' continuous and margins to None.</span>';
  html += '</div>';

  // Single-sheet approach: one container, all fields positioned with pageOffsetIn
    html += '<div class="sheet">';
    for (var li = 0; li < manifestLabels.length; li++) {
    var label = manifestLabels[li];
    var pageOffsetIn = li * 6;
      var placements = [];

    // DOT Shipping Name
    var dotName = (label.dotShippingName || '').trim();
    if (dotName.length > 60) {
      var words = dotName.split(' ');
      var line1 = '';
      var lineIdx = 0;
      for (var wi = 0; wi < words.length; wi++) {
        if (line1.length + words[wi].length + 1 > 60 && line1.length > 0) { lineIdx = wi; break; }
        line1 += (line1 ? ' ' : '') + words[wi];
        lineIdx = wi + 1;
      }
      if (line1 && M.dotShippingName1) { placements.push({ row: M.dotShippingName1.row, col: M.dotShippingName1.col, text: String(line1) }); }
      var line2 = words.slice(lineIdx).join(' ');
      if (line2 && M.dotShippingName2) { placements.push({ row: M.dotShippingName2.row, col: M.dotShippingName2.col, text: String(line2) }); }
    } else {
      if (dotName && M.dotShippingName1) { placements.push({ row: M.dotShippingName1.row, col: M.dotShippingName1.col, text: String(dotName) }); }
    }

    if (label.genName && M.genName) { placements.push({ row: M.genName.row, col: M.genName.col, text: String(label.genName) }); }
    if (label.genAddress && M.genAddress) { placements.push({ row: M.genAddress.row, col: M.genAddress.col, text: String(label.genAddress) }); }
    if (label.genCityStateZip && M.genCityStateZip) { placements.push({ row: M.genCityStateZip.row, col: M.genCityStateZip.col, text: String(label.genCityStateZip) }); }
    if (label.genPhone && M.genPhone) { placements.push({ row: M.genPhone.row, col: M.genPhone.col, text: String(label.genPhone) }); }
    var profText = label.profileNumber ? 'Profile # ' + label.profileNumber : '';
    if (profText && M.profileNumber) { placements.push({ row: M.profileNumber.row, col: M.profileNumber.col, text: String(profText) }); }
    if (label.epaId && M.epaId) { placements.push({ row: M.epaId.row, col: M.epaId.col, text: String(label.epaId) }); }
    var bAllWC = (label.epaWasteNum || '').trim();
    if (bAllWC) {
      var bCodes = bAllWC.replace(/([A-Za-z]\d{3})/g, ' $1').replace(/\s+/g, ' ').trim().split(' ').filter(Boolean);
      if (bCodes.length > 3) {
        if (M.epaWasteNum) { placements.push({ row: M.epaWasteNum.row, col: M.epaWasteNum.col, text: String(bCodes.slice(0, 3).join(' ')) }); }
        if (M.epaWasteNum2) { placements.push({ row: M.epaWasteNum2.row, col: M.epaWasteNum2.col, text: String(bCodes.slice(3).join(' ')) }); }
      } else {
        if (M.epaWasteNum) { placements.push({ row: M.epaWasteNum.row, col: M.epaWasteNum.col, text: String(bAllWC) }); }
      }
    }
    if (label.stateWasteCode && M.stateWasteCode) { placements.push({ row: M.stateWasteCode.row, col: M.stateWasteCode.col, text: String(label.stateWasteCode) }); }
    if (label.accumStartDate && M.accumStartDate) { placements.push({ row: M.accumStartDate.row, col: M.accumStartDate.col, text: String(label.accumStartDate) }); }
    // Manifest tracking number - fall back to manifest record if label doesn't have it
    var bTrackNo = label.manifestTrackNo || '';
    if (!bTrackNo && label.manifestId) {
      for (var mti = 0; mti < (data.manifests || []).length; mti++) {
        if (data.manifests[mti].id === label.manifestId) {
          bTrackNo = data.manifests[mti].manifestTrackingNum || data.manifests[mti].manifestTrackingNumber || '';
          break;
        }
      }
    }
    if (bTrackNo && M.manifestTrackNo) {
      placements.push({ row: M.manifestTrackNo.row, col: M.manifestTrackNo.col, text: String(bTrackNo), medium: true });
    }

    // Extract UN/NA number for large display
    var bUnNumber = '';
    var bDotText = label.dotShippingName || '';
    var bUnMatch = bDotText.match(/\b(UN|NA)\s*(\d{4})\b/i);
    if (bUnMatch) {
      bUnNumber = bUnMatch[1].toUpperCase() + bUnMatch[2];
    }
    if (bUnNumber && M.contentsUN) {
      placements.push({ row: M.contentsUN.row, col: M.contentsUN.col, text: bUnNumber, large: true });
    }

    // Contents (wrap to 2 lines)
    var contents = (label.contents || '').trim();
    if (contents) {
      var cWords = contents.split(' ');
      var cLines = [''];
      var cLineNum = 0;
      for (var ci = 0; ci < cWords.length && cLineNum < 2; ci++) {
        if (cLines[cLineNum].length + cWords[ci].length + 1 > 60 && cLines[cLineNum].length > 0) {
          cLineNum++;
          if (cLineNum >= 2) break;
          cLines[cLineNum] = '';
        }
        cLines[cLineNum] += (cLines[cLineNum] ? ' ' : '') + cWords[ci];
      }
      if (cLines[0] && M.contents1) { placements.push({ row: M.contents1.row, col: M.contents1.col, text: String(cLines[0]) }); }
      if (cLines[1] && M.contents2) { placements.push({ row: M.contents2.row, col: M.contents2.col, text: String(cLines[1]) }); }
    }

    if (label.physicalState === 'solid' && M.physStateSolid) { placements.push({ row: M.physStateSolid.row, col: M.physStateSolid.col, text: 'X' }); }
    if (label.physicalState === 'liquid' && M.physStateLiquid) { placements.push({ row: M.physStateLiquid.row, col: M.physStateLiquid.col, text: 'X' }); }
    if (label.physicalState === 'gas' && M.physStateGas) { placements.push({ row: M.physStateGas.row, col: M.physStateGas.col, text: 'X' }); }

    var hp = label.hazProps || {};
    if (hp.flammable && M.hazPropFlammable) { placements.push({ row: M.hazPropFlammable.row, col: M.hazPropFlammable.col, text: 'X' }); }
    if (hp.corrosive && M.hazPropCorrosive) { placements.push({ row: M.hazPropCorrosive.row, col: M.hazPropCorrosive.col, text: 'X' }); }
    if (hp.reactivity && M.hazPropReactivity) { placements.push({ row: M.hazPropReactivity.row, col: M.hazPropReactivity.col, text: 'X' }); }
    if (hp.toxic && M.hazPropToxic) { placements.push({ row: M.hazPropToxic.row, col: M.hazPropToxic.col, text: 'X' }); }
    if (hp.other && M.hazPropOther) { placements.push({ row: M.hazPropOther.row, col: M.hazPropOther.col, text: 'X' }); }

    // Render all fields for this label with pageOffsetIn (same approach as single-label endpoint)
    for (var pi = 0; pi < placements.length; pi++) {
      var p = placements[pi];
      var leftIn = ((p.col - 1) / CPI) + colOffsetIn;
      var topIn = ((p.row - 1) / LPI) + rowOffsetIn + pageOffsetIn;
      var safeText = p.text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
      if (p.large) {
        html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;font-size:36pt;font-weight:bold;letter-spacing:2px;">' + safeText + '</span>';
      } else if (p.medium) {
        html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;font-size:14pt;font-weight:bold;">' + safeText + '</span>';
      } else {
        html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;">' + safeText + '</span>';
      }
    }
  }
  html += '</div>';
  html += '</body></html>';
  res.type('html').send(html);

  // Clean up: remove batch-print labels from the database so they don't clutter the Labels tab
  var manifestId = req.params.manifestId;
  data.labels = (data.labels || []).filter(function(l) { return !(l.manifestId === manifestId && l._batchPrint); });
  saveData(data);
});

// ============================================================
// BILL OF LADING (BOL) SYSTEM
// ============================================================

// BOL_MAP — Field positions for 8.5"x11" Labelmaster F375-3 Straight BOL
// CPI=10 (85 cols across 8.5"), LPI=6 (66 rows across 11")
// Positions are initial estimates — calibrate with alignment editor + test prints
var BOL_MAP = {
  // Header
  date:               { row: 9, col: 70 },

  // Page / Carrier
  pageNum:            { row: 11, col: 9 },
  pageOf:             { row: 11, col: 16 },
  carrierName:        { row: 11, col: 33 },
  scac:               { row: 11, col: 60 },

  // TO (Consignee) — left column
  toConsignee:        { row: 13, col: 3 },
  toStreet:           { row: 14, col: 3 },
  toCity:             { row: 15, col: 3 },
  toState:            { row: 15, col: 23 },
  toZip:              { row: 15, col: 33 },

  // FROM (Shipper) — right column
  fromShipper:        { row: 13, col: 46 },
  fromStreet:         { row: 14, col: 46 },
  fromCity:           { row: 15, col: 46 },
  fromState:          { row: 15, col: 63 },
  fromZip:            { row: 15, col: 70 },
  emergencyPhone:     { row: 16, col: 58 },

  // BOL Number — top-right Shipper No. box
  bolNumber:          { row: 4, col: 68 },

  // Line items (14 rows, 2 rows each on form; desc uses CSS wrapping)
  // Columns: units(col 1), hm(col 12), desc(col 15, CSS-wrapped), qty(col 53), weight(col 63)
  line1units: { row: 20, col: 3 },  line1hm: { row: 20, col: 12 }, line1desc: { row: 20, col: 15 }, line1qty: { row: 20, col: 53 }, line1weight: { row: 20, col: 63 },
  line2units: { row: 22, col: 3 },  line2hm: { row: 22, col: 12 }, line2desc: { row: 22, col: 15 }, line2qty: { row: 22, col: 53 }, line2weight: { row: 22, col: 63 },
  line3units: { row: 24, col: 3 },  line3hm: { row: 24, col: 12 }, line3desc: { row: 24, col: 15 }, line3qty: { row: 24, col: 53 }, line3weight: { row: 24, col: 63 },
  line4units: { row: 26, col: 3 },  line4hm: { row: 26, col: 12 }, line4desc: { row: 26, col: 15 }, line4qty: { row: 26, col: 53 }, line4weight: { row: 26, col: 63 },
  line5units: { row: 28, col: 3 },  line5hm: { row: 28, col: 12 }, line5desc: { row: 28, col: 15 }, line5qty: { row: 28, col: 53 }, line5weight: { row: 28, col: 63 },
  line6units: { row: 30, col: 3 },  line6hm: { row: 30, col: 12 }, line6desc: { row: 30, col: 15 }, line6qty: { row: 30, col: 53 }, line6weight: { row: 30, col: 63 },
  line7units: { row: 32, col: 3 },  line7hm: { row: 32, col: 12 }, line7desc: { row: 32, col: 15 }, line7qty: { row: 32, col: 53 }, line7weight: { row: 32, col: 63 },
  line8units: { row: 34, col: 3 },  line8hm: { row: 34, col: 12 }, line8desc: { row: 34, col: 15 }, line8qty: { row: 34, col: 53 }, line8weight: { row: 34, col: 63 },
  line9units: { row: 36, col: 3 },  line9hm: { row: 36, col: 12 }, line9desc: { row: 36, col: 15 }, line9qty: { row: 36, col: 53 }, line9weight: { row: 36, col: 63 },
  line10units: { row: 38, col: 1 }, line10hm: { row: 38, col: 12 }, line10desc: { row: 38, col: 15 }, line10qty: { row: 38, col: 53 }, line10weight: { row: 38, col: 63 },
  line11units: { row: 40, col: 1 }, line11hm: { row: 40, col: 12 }, line11desc: { row: 40, col: 15 }, line11qty: { row: 40, col: 53 }, line11weight: { row: 40, col: 63 },
  line12units: { row: 42, col: 1 }, line12hm: { row: 42, col: 12 }, line12desc: { row: 42, col: 15 }, line12qty: { row: 42, col: 53 }, line12weight: { row: 42, col: 63 },
  line13units: { row: 44, col: 1 }, line13hm: { row: 44, col: 12 }, line13desc: { row: 44, col: 15 }, line13qty: { row: 44, col: 53 }, line13weight: { row: 44, col: 63 },
  line14units: { row: 46, col: 1 }, line14hm: { row: 46, col: 12 }, line14desc: { row: 46, col: 15 }, line14qty: { row: 46, col: 53 }, line14weight: { row: 46, col: 63 },

  // Bottom signature area
  bottomShipper:      { row: 56, col: 3 },
  bottomCarrier:      { row: 56, col: 46 }
};

// BOL Alignment System — same pattern as labels
var savedDefaultsBol = data.savedDefaultsBol || null;
var customAlignmentBol = data.customAlignmentBol || null;
var previousAlignmentBol = data.previousAlignmentBol || null;

// Migration: move bolNumber to Shipper No. box (top-right) if still at old position
(function() {
  var newPos = { row: 4, col: 68 };
  var changed = false;
  if (savedDefaultsBol && savedDefaultsBol.bolNumber && savedDefaultsBol.bolNumber.row === 17 && savedDefaultsBol.bolNumber.col === 6) {
    savedDefaultsBol.bolNumber = newPos;
    data.savedDefaultsBol = savedDefaultsBol;
    changed = true;
  }
  if (customAlignmentBol && customAlignmentBol.bolNumber && customAlignmentBol.bolNumber.row === 17 && customAlignmentBol.bolNumber.col === 6) {
    customAlignmentBol.bolNumber = newPos;
    data.customAlignmentBol = customAlignmentBol;
    changed = true;
  }
  if (changed) {
    try { fs.writeFileSync(DATA_FILE, JSON.stringify(data, null, 2)); console.log('Migrated bolNumber position to Shipper No. box'); } catch(e) {}
  }
})();

function getBaseBolMap() {
  return savedDefaultsBol || BOL_MAP;
}

function getActiveBolMap() {
  var base = getBaseBolMap();
  if (!customAlignmentBol) return JSON.parse(JSON.stringify(base));
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    merged[keys[i]] = customAlignmentBol[keys[i]] || base[keys[i]];
  }
  return merged;
}

// Initialize BOL array
if (!data.bols) { data.bols = []; saveData(data); }

// ---- BOL CRUD Endpoints ----

app.get('/api/bols', function(req, res) {
  res.json(data.bols || []);
});

app.post('/api/bols', function(req, res) {
  var bol = req.body;
  bol.id = Date.now().toString();
  bol.createdAt = new Date().toISOString();
  if (!data.bols) data.bols = [];
  data.bols.push(bol);
  saveData(data);
  res.json(bol);
});

app.put('/api/bols/:id', function(req, res) {
  var idx = -1;
  for (var i = 0; i < (data.bols || []).length; i++) {
    if (data.bols[i].id === req.params.id) { idx = i; break; }
  }
  if (idx === -1) return res.status(404).json({ error: 'BOL not found' });
  data.bols[idx] = Object.assign(data.bols[idx], req.body);
  saveData(data);
  res.json(data.bols[idx]);
});

app.delete('/api/bols/:id', function(req, res) {
  data.bols = (data.bols || []).filter(function(b) { return b.id !== req.params.id; });
  saveData(data);
  res.json({ ok: true });
});

// ---- Generate BOL from Manifest ----

app.post('/api/bols/from-manifest/:manifestId', function(req, res) {
  var manifest = null;
  for (var i = 0; i < (data.manifests || []).length; i++) {
    if (data.manifests[i].id === req.params.manifestId) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).json({ error: 'Manifest not found' });

  var bol = {
    id: Date.now().toString(),
    createdAt: new Date().toISOString(),
    manifestId: manifest.id,
    date: new Date().toLocaleDateString('en-US'),
    pageNum: '1',
    pageOf: '1',
    carrierName: manifest.transporter1Company || 'Independence Environmental Services, LLC',
    scac: '',
    toConsignee: manifest.facilityName || '',
    toStreet: manifest.facilityAddress || '',
    toCity: manifest.facilityCity || '',
    toState: manifest.facilityState || '',
    toZip: manifest.facilityZip || '',
    fromShipper: manifest.generatorName || '',
    fromStreet: manifest.generatorMailAddr || manifest.generatorSiteAddr || '',
    fromCity: manifest.generatorMailCity || manifest.generatorCity || '',
    fromState: manifest.generatorMailState || manifest.generatorState || '',
    fromZip: manifest.generatorMailZip || manifest.generatorZip || '',
    emergencyPhone: manifest.emergencyPhone || '',
    bolNumber: '',
    lines: []
  };

  // Map waste lines to BOL line items
  for (var w = 1; w <= 4; w++) {
    var desc = manifest['waste' + w + 'Description'] || '';
    if (!desc) continue;
    var qty = manifest['waste' + w + 'Qty'] || '';
    var containerNum = manifest['waste' + w + 'ContainerNum'] || '';
    var containerType = manifest['waste' + w + 'ContainerType'] || '';
    var unit = manifest['waste' + w + 'Unit'] || '';
    var hm = manifest['waste' + w + 'HM'] || 'X';

    var containerSize = manifest['waste' + w + 'ContainerSize'] || '';
    bol.lines.push({
      containerNum: containerNum,
      containerType: containerType,
      containerSize: containerSize,
      hm: hm,
      desc: desc,
      qty: qty + (unit ? ' ' + unit : ''),
      weight: ''
    });
  }

  // Pad lines array to 14
  while (bol.lines.length < 14) {
    bol.lines.push({ containerNum: '', containerType: '', containerSize: '', hm: '', desc: '', qty: '', weight: '' });
  }

  if (!data.bols) data.bols = [];
  data.bols.push(bol);
  saveData(data);
  res.json(bol);
});

// ---- BOL Alignment Endpoints ----

app.get('/api/alignment-bol', function(req, res) {
  customAlignmentBol = data.customAlignmentBol || null;
  previousAlignmentBol = data.previousAlignmentBol || null;
  savedDefaultsBol = data.savedDefaultsBol || null;
  res.json({
    fields: getActiveBolMap(),
    defaults: getBaseBolMap(),
    hasPrevious: !!previousAlignmentBol,
    hasSavedDefaults: !!savedDefaultsBol
  });
});

app.put('/api/alignment-bol', function(req, res) {
  previousAlignmentBol = customAlignmentBol ? JSON.parse(JSON.stringify(customAlignmentBol)) : null;
  data.previousAlignmentBol = previousAlignmentBol;
  customAlignmentBol = req.body.fields || null;
  data.customAlignmentBol = customAlignmentBol;
  saveData(data);
  res.json({ ok: true, fields: getActiveBolMap() });
});

app.post('/api/alignment-bol/reset', function(req, res) {
  previousAlignmentBol = customAlignmentBol ? JSON.parse(JSON.stringify(customAlignmentBol)) : null;
  data.previousAlignmentBol = previousAlignmentBol;
  customAlignmentBol = null;
  data.customAlignmentBol = null;
  saveData(data);
  res.json({ ok: true, fields: getActiveBolMap() });
});

app.post('/api/alignment-bol/undo', function(req, res) {
  if (!previousAlignmentBol) return res.status(400).json({ error: 'No previous state' });
  customAlignmentBol = JSON.parse(JSON.stringify(previousAlignmentBol));
  data.customAlignmentBol = customAlignmentBol;
  previousAlignmentBol = null;
  data.previousAlignmentBol = null;
  saveData(data);
  res.json({ ok: true, fields: getActiveBolMap() });
});

app.post('/api/alignment-bol/copy-line1', function(req, res) {
  var active = getActiveBolMap();
  var base = getBaseBolMap();
  // Calculate line 1 offsets from base
  var suffixes = ['units', 'hm', 'desc', 'qty', 'weight'];
  var offsets = {};
  for (var si = 0; si < suffixes.length; si++) {
    var key1 = 'line1' + suffixes[si];
    if (active[key1] && base[key1]) {
      offsets[suffixes[si]] = {
        rowOff: active[key1].row - base[key1].row,
        colOff: active[key1].col - base[key1].col
      };
    }
  }
  // Apply those offsets to lines 2-14
  previousAlignmentBol = customAlignmentBol ? JSON.parse(JSON.stringify(customAlignmentBol)) : null;
  data.previousAlignmentBol = previousAlignmentBol;
  var newFields = {};
  var keys = Object.keys(active);
  for (var ki = 0; ki < keys.length; ki++) {
    newFields[keys[ki]] = { row: active[keys[ki]].row, col: active[keys[ki]].col };
  }
  for (var ln = 2; ln <= 14; ln++) {
    for (var sj = 0; sj < suffixes.length; sj++) {
      var fieldKey = 'line' + ln + suffixes[sj];
      var baseKey = fieldKey;
      if (newFields[fieldKey] && base[baseKey] && offsets[suffixes[sj]]) {
        newFields[fieldKey].row = base[baseKey].row + offsets[suffixes[sj]].rowOff;
        newFields[fieldKey].col = base[baseKey].col + offsets[suffixes[sj]].colOff;
      }
    }
  }
  customAlignmentBol = newFields;
  data.customAlignmentBol = customAlignmentBol;
  saveData(data);
  res.json({ ok: true, fields: getActiveBolMap() });
});

app.post('/api/alignment-bol/bake-defaults', function(req, res) {
  savedDefaultsBol = JSON.parse(JSON.stringify(getActiveBolMap()));
  data.savedDefaultsBol = savedDefaultsBol;
  customAlignmentBol = null;
  data.customAlignmentBol = null;
  previousAlignmentBol = null;
  data.previousAlignmentBol = null;
  saveData(data);
  res.json({ ok: true, fields: getActiveBolMap() });
});

// ---- BOL Print Endpoints ----

app.get('/api/print/bol/:id', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('BOL print: failed to re-read data:', e.message); }
  var bol = null;
  for (var i = 0; i < (data.bols || []).length; i++) {
    if (data.bols[i].id === req.params.id) { bol = data.bols[i]; break; }
  }
  if (!bol) return res.status(404).send('BOL not found');

  // Auto-file BOL as printed
  fileBolAsPrinted(bol.id);

  customAlignmentBol = data.customAlignmentBol || null;
  savedDefaultsBol = data.savedDefaultsBol || null;
  var M = getActiveBolMap();
  // Force bolNumber to Shipper No. box (top-right) regardless of saved alignment
  M.bolNumber = { row: 4, col: 68 };
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(M, _fo);
  var CPI = 10;
  var LPI = 6;
  // My Printer per-browser offsets are in character/row positions - convert to inches
  var colOffsetIn = (parseFloat(req.query.colOffset) || 0) / CPI;
  var rowOffsetIn = (parseFloat(req.query.rowOffset) || 0) / LPI;

  var placements = [];
  function place(fieldKey, text) {
    if (!text || !M[fieldKey]) return;
    placements.push({ row: M[fieldKey].row, col: M[fieldKey].col, text: String(text), fieldKey: fieldKey });
  }

  // Header
  place('date', bol.date);
  place('pageNum', bol.pageNum);
  place('pageOf', bol.pageOf);
  place('carrierName', bol.carrierName);
  place('scac', bol.scac);

  // TO (Consignee)
  place('toConsignee', bol.toConsignee);
  place('toStreet', bol.toStreet);
  place('toCity', bol.toCity);
  place('toState', bol.toState);
  place('toZip', bol.toZip);

  // FROM (Shipper)
  place('fromShipper', bol.fromShipper);
  place('fromStreet', bol.fromStreet);
  place('fromCity', bol.fromCity);
  place('fromState', bol.fromState);
  place('fromZip', bol.fromZip);
  place('emergencyPhone', bol.emergencyPhone);

  // Route
  // BOL Number - prints in Shipper No. box (top right)
  place('bolNumber', bol.bolNumber || '');

  // Line items
  var lines = bol.lines || [];
  for (var ln = 0; ln < 14; ln++) {
    var line = lines[ln] || {};
    var n = ln + 1;
    var unitsText = [line.containerNum || '', line.containerType || ''].filter(Boolean).join('/');
    place('line' + n + 'units', unitsText);
    place('line' + n + 'hm', line.hm);
    // Description - append (size/type) at end
    var descText = (line.desc || '').trim();
    var sizeNum = line.containerSize ? line.containerSize.replace(/[^0-9]/g, '') : '';
    if (sizeNum && line.containerType) {
      descText = descText ? descText + ' (' + sizeNum + '/' + line.containerType + ')' : '(' + sizeNum + '/' + line.containerType + ')';
    }
    place('line' + n + 'desc', descText);
    place('line' + n + 'qty', line.qty);
    place('line' + n + 'weight', line.weight);
  }

  // Bottom signature area — auto-populate
  place('bottomShipper', bol.fromShipper || '');
  place('bottomCarrier', bol.blankBottomCarrier ? '' : 'Independence Environmental Services');

  // Build HTML
  var html = '<!DOCTYPE html><html><head><title>Print BOL</title><style>';
  html += '@page { margin: 0; size: 8.5in 11in; }';
  html += '@media print { body { margin: 0; padding: 0; } .no-print { display: none !important; } }';
  html += 'body { margin: 0; padding: 0; }';
  html += '.page { position: relative; width: 8.5in; height: 11in; overflow: hidden; page-break-after: always; }';
  html += '.page:last-child { page-break-after: auto; }';
  html += '.field { position: absolute; font-family: "Courier New", Courier, monospace; font-size: 10pt; font-weight: bold; line-height: 1; white-space: pre; margin: 0; padding: 0; }';
  html += '.field-wrap { position: absolute; font-family: "Courier New", Courier, monospace; font-size: 10pt; font-weight: bold; line-height: 1.15; white-space: pre-wrap; word-break: break-word; margin: 0; padding: 0; }';
  html += '.toolbar { padding: 10px; background: #f0f0f0; text-align: center; font-family: sans-serif; }';
  html += '.toolbar button { padding: 8px 20px; font-size: 16px; margin: 0 5px; cursor: pointer; }';
  html += '.toolbar .print-btn { background: #2563eb; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar .close-btn { background: #6b7280; color: white; border: none; border-radius: 4px; }';
  html += '</style></head><body>';

  html += '<div class="no-print toolbar">';
  html += '<button class="print-btn" onclick="window.print()">Print BOL</button>';
  html += '<button class="close-btn" onclick="window.close()">Close</button>';
  html += '<span style="margin-left:20px;font-size:12px;color:#666">8.5x11 Straight Bill of Lading - Epson LQ-590II. Set paper size to 8.5x11 and margins to None.</span>';
  html += '</div>';

  // Calculate max width for description fields: from col 15 to col 53 = 38 chars at CPI 10
  var descWidthIn = 38 / CPI;

  html += '<div class="page">';
  for (var pi = 0; pi < placements.length; pi++) {
    var p = placements[pi];
    var leftIn = ((p.col - 1) / CPI) + colOffsetIn;
    var topIn = ((p.row - 1) / LPI) + rowOffsetIn;
    var safeText = p.text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    // Use wrapping class for description fields, smaller font for units
    if (p.fieldKey && p.fieldKey.match(/line\d+desc$/)) {
      html += '<span class="field-wrap" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;width:' + descWidthIn.toFixed(4) + 'in;font-size:9pt;">' + safeText + '</span>';
    } else if (p.fieldKey && p.fieldKey.match(/line\d+units$/)) {
      html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;font-size:9pt;">' + safeText + '</span>';
    } else {
      html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;">' + safeText + '</span>';
    }
  }
  html += '</div>';
  html += '</body></html>';
  res.type('html').send(html);
});

// Alignment test print - prints a grid pattern to calibrate field positions
app.get('/api/print/alignment-test', function(req, res) {
  try {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('Alignment test: failed to re-read data:', e.message); }
  colShift = (typeof data.colShift === 'number') ? data.colShift : 0;
  rowShift = (typeof data.rowShift === 'number') ? data.rowShift : 0;
  // Support per-browser local printer offsets (passed as query params from My Printer tab)
  var localColOff = parseFloat(req.query.colOffset) || 0;
  var localRowOff = parseFloat(req.query.rowOffset) || 0;
  var effectiveColShift = colShift + localColOff;
  var effectiveRowShift = rowShift + localRowOff;
  console.log('Alignment Test Print: server colShift=' + colShift + ', rowShift=' + rowShift + ', localColOff=' + localColOff + ', localRowOff=' + localRowOff);
  var pageLines = [];
  for (var l = 0; l < 66; l++) {
    var row = '';
    for (var c = 0; c < 132; c++) { row += ' '; }
    pageLines.push(row);
  }

  function testPlace(row, col, text) {
    if (!text) return;
    if (typeof row !== 'number' || typeof col !== 'number' || isNaN(row) || isNaN(col)) return;
    text = String(text);
    var r = row + effectiveRowShift;
    var c = col + effectiveColShift;
    if (r < 1 || r > 66) return;
    if (c < 1) c = 1;
    var line = pageLines[r - 1];
    if (!line) return;
    var before = line.substring(0, c - 1);
    var after = line.substring(c - 1 + text.length);
    pageLines[r - 1] = before + text + after;
  }

  // Safe field access helper - protects against missing/corrupt fields in MAP
  function mf(field) { return (field && typeof field.row === 'number' && typeof field.col === 'number') ? field : null; }
  function tp(field, text) { var f = mf(field); if (f) testPlace(f.row, f.col, text); }

  // Header
  testPlace(1, 1, 'ALIGNMENT TEST - Epson Dot Matrix 12CPI Pinfeed - ' + BUILD_VERSION);
  testPlace(2, 1, 'ServerShift: col=' + colShift + ' row=' + rowShift + '  LocalOffset: col=' + localColOff + ' row=' + localRowOff);

  // Column ruler every 10 rows
  var ruler = '';
  for (var ri = 1; ri <= 100; ri++) {
    if (ri % 10 === 0) { ruler += String(ri / 10); }
    else if (ri % 5 === 0) { ruler += '+'; }
    else { ruler += '.'; }
  }
  testPlace(3, 1, 'COL:' + ruler);

  // Show where each field would print using current MAP
  var MAP = getActiveMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(MAP, _fo);
  testPlace(5, 1, '--- FIELD POSITIONS (current MAP) ---');
  tp(MAP.generatorEpaId, '[BOX1:GenEPAID]');
  tp(MAP.page, '[B2:Pg]');
  tp(MAP.totalPages, '[of]');
  tp(MAP.emergencyPhone, '[BOX3:EmergPh]');
  tp(MAP.generatorName, '[BOX5:GenName________]');
  tp(MAP.generatorMailAddr, '[MailAddr__________]');
  tp(MAP.generatorMailCity, '[MailCity___]');
  tp(MAP.generatorPhone, '[GenPhone___]');
  tp(MAP.generatorSiteAddr, '[SiteAddr__________]');
  tp(MAP.generatorSiteCity, '[SiteCity___]');
  tp(MAP.transporter1Name, '[BOX6:Trans1Name_________]');
  tp(MAP.transporter1EpaId, '[Trans1EPAID___]');
  tp(MAP.transporter2Name, '[BOX7:Trans2Name_________]');
  tp(MAP.transporter2EpaId, '[Trans2EPAID___]');
  tp(MAP.facilityName, '[BOX8:FacName___________]');
  tp(MAP.facilityEpaId, '[FacEPAID______]');
  tp(MAP.facilityAddress, '[FacAddr___________]');
  tp(MAP.facilityPhone, '[FacPh_]');
  tp(MAP.facilityCity, '[FacCity____]');

  // Waste line 1 markers
  tp(MAP.waste1hm, '[HM]');
  tp(MAP.waste1desc, '[BOX9b:WasteDescription1_________________]');
  tp(MAP.waste1containerNum, '[#Cn]');
  tp(MAP.waste1container, '[Typ]');
  tp(MAP.waste1qty, '[Qty__]');
  tp(MAP.waste1uom, '[U]');
  tp(MAP.waste1wc1, '[WC1][WC2][WC3]');

  // Waste line 2 markers
  tp(MAP.waste2hm, '[HM]');
  tp(MAP.waste2desc, '[BOX9b:WasteDescription2_________________]');

  // Waste line 3 markers
  tp(MAP.waste3hm, '[HM]');
  tp(MAP.waste3desc, '[BOX9b:WasteDescription3_________________]');

  // Waste line 4 markers
  tp(MAP.waste4hm, '[HM]');
  tp(MAP.waste4desc, '[BOX9b:WasteDescription4_________________]');

  // Box 14
  tp(MAP.specialHandling, '[BOX14:SpecialHandling__________________]');
  tp(MAP.specialHandling2, '[SpecialHandling2____________________]');

  // Box 15
  tp(MAP.generatorCertName, '[BOX15:GenCertName______]');

  // Row numbers on left edge
  for (var rn = 1; rn <= 66; rn++) {
    var rnStr = rn < 10 ? ' ' + rn : String(rn);
    // Place at col 1 (may overlap pinfeed strip - that's fine for test)
    var line = pageLines[rn - 1];
    pageLines[rn - 1] = rnStr + line.substring(2);
  }

  res.set('Content-Type', 'text/plain; charset=utf-8');
  res.send(pageLines.join('\n'));
  } catch(err) {
    console.error('Alignment test error:', err.stack || err.message || err);
    res.status(500).send('Alignment test error: ' + (err.message || String(err)));
  }
});

app.get('/api/print/manifest/:id', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('ESC/P2 print: failed to re-read data:', e.message); }
  colShift = (typeof data.colShift === 'number') ? data.colShift : 0;
  rowShift = (typeof data.rowShift === 'number') ? data.rowShift : 0;
  // Add My Printer per-browser global shift from query params
  colShift += (parseFloat(req.query.colOffset) || 0);
  rowShift += (parseFloat(req.query.rowOffset) || 0);
  customAlignment = data.customAlignment || null;
  customAlignment22a = data.customAlignment22a || null;
  console.log('ESC/P2 Print: using colShift=' + colShift + ', rowShift=' + rowShift);

  var manifest = null;
  for (var i = 0; i < data.manifests.length; i++) {
    if (data.manifests[i].id === req.params.id) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).send('Manifest not found');

  // Auto-file manifest as printed
  fileManifestAsPrinted(manifest.id);

  var MAP = getActiveMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(MAP, _fo);

  // Helper: create page canvas (66 lines = 11" at 6 LPI)
  var CANVAS_ROWS = 66;
  function createCanvas() {
    var pageLines = [];
    for (var l = 0; l < CANVAS_ROWS; l++) {
      var row = '';
      for (var c = 0; c < 132; c++) { row += ' '; }
      pageLines.push(row);
    }
    return pageLines;
  }

  // Helper: place text on a canvas
  // colShift/rowShift provide small fine-tuning (positive = right/down, negative = left/up)
  // MAP positions already account for printer/paper setup, so colShift should stay near 0
  function placeText(pageLines, row, col, text) {
    if (!text) return;
    text = String(text);
    var actualRow = Math.round(row + rowShift);
    var actualCol = Math.round(col + colShift);
    if (actualRow < 1 || actualRow > CANVAS_ROWS) return;
    if (actualCol < 1) actualCol = 1; // safety: print at col 1 instead of skipping
    var line = pageLines[actualRow - 1];
    var before = line.substring(0, actualCol - 1);
    var after = line.substring(actualCol - 1 + text.length);
    pageLines[actualRow - 1] = before + text + after;
  }

  // Helper: wrap description text
  function wrapDescLines(text, firstMax, contMax) {
    if (!text) return [];
    var result = [];
    var remaining = String(text);
    if (remaining.length <= firstMax) { return [remaining]; }
    var cut = remaining.lastIndexOf(' ', firstMax);
    if (cut <= 0) cut = firstMax;
    result.push(remaining.substring(0, cut));
    remaining = remaining.substring(cut).replace(/^\s+/, '');
    while (remaining.length > 0) {
      if (remaining.length <= contMax) { result.push(remaining); break; }
      cut = remaining.lastIndexOf(' ', contMax);
      if (cut <= 0) cut = contMax;
      result.push(remaining.substring(0, cut));
      remaining = remaining.substring(cut).replace(/^\s+/, '');
    }
    return result;
  }

  // Helper: smart parse waste codes
  function parseWasteCodes(allCodes) {
    if (!allCodes) return [];
    var codeArr = allCodes.split(/[\s,]+/).filter(function(c) { return c.length > 0; });
    var needsSmart = false;
    for (var sc = 0; sc < codeArr.length; sc++) {
      if (codeArr[sc].length > 4) { needsSmart = true; break; }
    }
    if (needsSmart) {
      var smartCodes = [];
      var joined = allCodes.replace(/[\s,]+/g, '');
      var letterRe = /[A-Za-z]\d{3}/g;
      var lm;
      var positions = [];
      while ((lm = letterRe.exec(joined)) !== null) {
        positions.push({start: lm.index, end: lm.index + lm[0].length, code: lm[0]});
      }
      var lastEnd = 0;
      for (var pi = 0; pi < positions.length; pi++) {
        var gap = joined.substring(lastEnd, positions[pi].start);
        if (gap.length > 0) {
          var gapNums = gap.match(/\d{3}/g);
          if (gapNums) { for (var gi = 0; gi < gapNums.length; gi++) smartCodes.push(gapNums[gi]); }
        }
        smartCodes.push(positions[pi].code);
        lastEnd = positions[pi].end;
      }
      var trail = joined.substring(lastEnd);
      if (trail.length > 0) {
        var trailNums = trail.match(/\d{3}/g);
        if (trailNums) { for (var ti = 0; ti < trailNums.length; ti++) smartCodes.push(trailNums[ti]); }
      }
      if (smartCodes.length > 1) codeArr = smartCodes;
    }
    return codeArr;
  }

  // Helper: place a waste line on a canvas given row positions
  function placeWasteLine(pageLines, manifestLineNum, baseRow, descCol, hmCol, containerNumCol, containerCol, qtyCol, uomCol, wcCol, wcRowSpacing) {
    var w = manifestLineNum;
    var wasteDesc = manifest['waste' + w + 'Description'] || '';
    var descRow1Width = containerNumCol - descCol - 1;
    var descLines = wrapDescLines(wasteDesc, descRow1Width, descRow1Width);
    for (var dl = 0; dl < descLines.length && dl < 3; dl++) {
      placeText(pageLines, baseRow + dl, descCol, descLines[dl]);
    }
    placeText(pageLines, baseRow, hmCol, manifest['waste' + w + 'HM']);
    placeText(pageLines, baseRow, containerNumCol, manifest['waste' + w + 'ContainerNum']);
    placeText(pageLines, baseRow, containerCol, manifest['waste' + w + 'ContainerType']);
    placeText(pageLines, baseRow, qtyCol, manifest['waste' + w + 'Qty']);
    placeText(pageLines, baseRow, uomCol, manifest['waste' + w + 'Unit']);
    var codeArr = parseWasteCodes((manifest['waste' + w + 'WasteCodes'] || '').trim());
    for (var ci = 0; ci < 6 && ci < codeArr.length; ci++) {
      var wcRow = baseRow + (ci >= 3 ? wcRowSpacing : 0);
      var wcColOffset = (ci % 3) * 5;
      placeText(pageLines, wcRow, wcCol + wcColOffset, codeArr[ci]);
    }
  }

  // Calculate total waste lines and pages
  // Re-count active lines at print time (ignore empty padding from old saves)
  // A line is "active" only if it has a real description (not just "RQ, " prefix), waste codes, or quantity
  var rawWLC = parseInt(manifest.wasteLineCount) || 4;
  var wasteLineCount = 0;
  for (var wlCheck = 1; wlCheck <= Math.max(rawWLC, 4); wlCheck++) {
    var wDesc = (manifest['waste' + wlCheck + 'Description'] || '').replace(/^RQ,?\s*/i, '').trim();
    var wCodes = (manifest['waste' + wlCheck + 'WasteCodes'] || '').trim();
    var wQty = (manifest['waste' + wlCheck + 'Qty'] || '').trim();
    if (wDesc || wCodes || wQty) {
      wasteLineCount = wlCheck;
    }
  }
  if (wasteLineCount < 4) wasteLineCount = 4; // minimum 4 on main form
  console.log('Print manifest ' + manifest.id + ': rawWLC=' + rawWLC + ', activeLines=' + wasteLineCount);
  var totalPages = wasteLineCount <= 4 ? 1 : Math.ceil((wasteLineCount - 4) / CONT_MAX_WASTE_LINES) + 1;
  console.log('Print manifest ' + manifest.id + ': totalPages=' + totalPages);

  // Box 14 - Use user-entered text if present, otherwise auto-generate from waste lines
  var sh3 = manifest.specialHandling3 || '';
  var sh1 = '';
  var sh2 = '';
  if (manifest.specialHandling && manifest.specialHandling.trim()) {
    // User typed their own Box 14 content - use it
    sh1 = manifest.specialHandling;
    sh2 = manifest.specialHandling2 || '';
  } else {
    // Auto-generate from waste line profile IDs and container info (lines 1-4 only; 5+ go to Box 32 on continuation)
    var parts14 = [];
    var box14max = Math.min(wasteLineCount, 4);
    for (var b14 = 1; b14 <= box14max; b14++) {
      var pid14 = manifest['waste' + b14 + 'ProfileId'] || '';
      var ctype14 = manifest['waste' + b14 + 'ContainerType'] || '';
      var csize14 = manifest['waste' + b14 + 'ContainerSize'] || '';
      var desc14 = manifest['waste' + b14 + 'Description'] || '';
      if (!desc14 && !pid14) continue;
      var entry = '';
      var cleanPid14 = pid14 ? pid14.split(/\s+/)[0] : '';
      if (cleanPid14) entry += cleanPid14;
      if (csize14) entry += (entry ? ' ' : '') + csize14;
      if (ctype14) entry += (entry ? ' ' : '') + ctype14;
      if (entry) parts14.push('9b.' + b14 + '= ' + entry);
    }
    var autoText14 = parts14.join(', ');
    if (autoText14.length > 75) {
      var cut14b = autoText14.lastIndexOf(', ', 75);
      if (cut14b <= 0) cut14b = 75;
      sh1 = autoText14.substring(0, cut14b);
      var autoRest14 = autoText14.substring(cut14b).replace(/^,?\s*/, '');
      if (autoRest14.length > 75) {
        var cut14c = autoRest14.lastIndexOf(', ', 75);
        if (cut14c <= 0) cut14c = 75;
        sh2 = autoRest14.substring(0, cut14c);
        var overflow14 = autoRest14.substring(cut14c).replace(/^,?\s*/, '');
        if (overflow14 && !sh3) sh3 = overflow14;
      } else {
        sh2 = autoRest14;
      }
    } else {
      sh1 = autoText14;
    }
  }

  // ===== PAGE 1: Main Form (8700-22) =====
  var page1 = createCanvas();

  // Box 1 - Generator EPA ID
  placeText(page1, MAP.generatorEpaId.row, MAP.generatorEpaId.col, manifest.generatorEpaId);
  // Box 2 - Page ("Page 1 of" is preprinted on the form, only print total pages)
  if (manifest.pageTotal) placeText(page1, MAP.totalPages.row, MAP.totalPages.col, manifest.pageTotal);
  // Box 4 - Manifest Tracking Number (PRE-PRINTED on form - do NOT print)
  // if (manifest.manifestTrackingNum) placeText(page1, MAP.manifestTrackingNum.row, MAP.manifestTrackingNum.col, manifest.manifestTrackingNum);
  // Box 3 - Emergency Response Phone
  placeText(page1, MAP.emergencyPhone.row, MAP.emergencyPhone.col, manifest.emergencyPhone);
  // Box 5 - Generator
  placeText(page1, MAP.generatorName.row, MAP.generatorName.col, manifest.generatorName);
  placeText(page1, MAP.generatorPhone.row, MAP.generatorPhone.col, manifest.generatorPhone);
  placeText(page1, MAP.generatorMailAddr.row, MAP.generatorMailAddr.col, manifest.generatorAddress);
  placeText(page1, MAP.generatorMailCity.row, MAP.generatorMailCity.col, manifest.generatorCityStZip);
  placeText(page1, MAP.generatorSiteAddr.row, MAP.generatorSiteAddr.col, manifest.genSiteAddress);
  placeText(page1, MAP.generatorSiteCity.row, MAP.generatorSiteCity.col, manifest.genSiteCityStZip);
  // Box 6 - Transporter 1
  placeText(page1, MAP.transporter1Name.row, MAP.transporter1Name.col, manifest.transporter1Name);
  placeText(page1, MAP.transporter1EpaId.row, MAP.transporter1EpaId.col, manifest.transporter1EpaId);
  // Box 7 - Transporter 2
  placeText(page1, MAP.transporter2Name.row, MAP.transporter2Name.col, manifest.transporter2Name);
  placeText(page1, MAP.transporter2EpaId.row, MAP.transporter2EpaId.col, manifest.transporter2EpaId);
  // Box 8 - Facility
  placeText(page1, MAP.facilityName.row, MAP.facilityName.col, manifest.facilityName);
  placeText(page1, MAP.facilityPhone.row, MAP.facilityPhone.col, manifest.facilityPhone);
  placeText(page1, MAP.facilityAddress.row, MAP.facilityAddress.col, manifest.facilityAddress);
  placeText(page1, MAP.facilityCity.row, MAP.facilityCity.col, manifest.facilityCityStZip);
  placeText(page1, MAP.facilityEpaId.row, MAP.facilityEpaId.col, manifest.facilityEpaId);

  // Box 9-13 - Waste lines 1-4 on main form
  for (var w = 1; w <= 4; w++) {
    var wasteDesc = manifest['waste' + w + 'Description'] || '';
    var descRow1Width = MAP.waste1containerNum.col - MAP.waste1desc.col - 1;
    var descLines = wrapDescLines(wasteDesc, descRow1Width, descRow1Width);
    var descRow = MAP['waste' + w + 'desc'].row;
    for (var dl = 0; dl < descLines.length && dl < 3; dl++) {
      placeText(page1, descRow + dl, MAP['waste' + w + 'desc'].col, descLines[dl]);
    }
    placeText(page1, MAP['waste' + w + 'hm'].row, MAP['waste' + w + 'hm'].col, manifest['waste' + w + 'HM']);
    placeText(page1, MAP['waste' + w + 'containerNum'].row, MAP['waste' + w + 'containerNum'].col, manifest['waste' + w + 'ContainerNum']);
    placeText(page1, MAP['waste' + w + 'container'].row, MAP['waste' + w + 'container'].col, manifest['waste' + w + 'ContainerType']);
    placeText(page1, MAP['waste' + w + 'qty'].row, MAP['waste' + w + 'qty'].col, manifest['waste' + w + 'Qty']);
    placeText(page1, MAP['waste' + w + 'uom'].row, MAP['waste' + w + 'uom'].col, manifest['waste' + w + 'Unit']);
    var allCodes = (manifest['waste' + w + 'WasteCodes'] || '').trim();
    if (allCodes) {
      var codeArr = parseWasteCodes(allCodes);
      for (var ci = 0; ci < 6; ci++) {
        if (codeArr[ci]) {
          var wcKey = 'waste' + w + 'wc' + (ci + 1);
          if (MAP[wcKey]) {
            placeText(page1, MAP[wcKey].row, MAP[wcKey].col, codeArr[ci]);
          }
        }
      }
    }
  }

  // Box 14 - Special Handling
  placeText(page1, MAP.specialHandling.row, MAP.specialHandling.col, sh1);
  placeText(page1, MAP.specialHandling2.row, MAP.specialHandling2.col, sh2);
  placeText(page1, MAP.specialHandling3.row, MAP.specialHandling3.col, sh3);
  // Box 15 - Generator Certification
  placeText(page1, MAP.generatorCertName.row, MAP.generatorCertName.col, manifest.generatorPrintName);

  // Trim trailing blank lines from page to prevent browser from pushing to 2nd page
  function trimPage(pageLines) {
    var lastNonBlank = pageLines.length - 1;
    while (lastNonBlank > 0 && pageLines[lastNonBlank].trim() === '') {
      lastNonBlank--;
    }
    return pageLines.slice(0, lastNonBlank + 1).join('\n');
  }

  var allPages = [trimPage(page1)];

  // ===== CONTINUATION PAGES (8700-22A) =====
  // Only generate continuation pages when there are more than 4 waste lines
  if (wasteLineCount > 4) {
    var contMap = getActiveForm22aMap();
    var _fo22a = parseFieldOffsets22a(req);
    applyFieldOffsets22a(contMap, _fo22a);
    var remainingLines = wasteLineCount - 4;
    var contPageNum = 2;
    var manifestLineStart = 5;
    var contPageCount = Math.ceil(remainingLines / CONT_MAX_WASTE_LINES);
    // Swap to 22A shifts for continuation pages
    var savedMainColShift = colShift;
    var savedMainRowShift = rowShift;
    colShift = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
    rowShift = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
    // Add My Printer per-browser global shift for 22A
    colShift += (parseFloat(req.query.colOffset22a) || 0);
    rowShift += (parseFloat(req.query.rowOffset22a) || 0);

    for (var cpIdx = 0; cpIdx < contPageCount; cpIdx++) {
      var linesOnThisPage = Math.min(remainingLines, CONT_MAX_WASTE_LINES);
      var contPage = createCanvas();

      // Box 21 - Generator EPA ID
      placeText(contPage, contMap.generatorEpaId.row, contMap.generatorEpaId.col, manifest.generatorEpaId);
      // Box 22 - Page
      // Page number not printed - "Page __" is preprinted; only print total pages ("of __")
      placeText(contPage, contMap.totalPages.row, contMap.totalPages.col, String(totalPages));
      // Box 23 - Manifest Tracking Number
      placeText(contPage, contMap.manifestTrackingNum.row, contMap.manifestTrackingNum.col, manifest.manifestTrackingNum);
      // Box 24 - Generator Name
      placeText(contPage, contMap.generatorName.row, contMap.generatorName.col, manifest.generatorName);
      // Box 25 - Transporter
      placeText(contPage, contMap.contTransporterName.row, contMap.contTransporterName.col, manifest.contTransporterName);
      placeText(contPage, contMap.contTransporterEpaId.row, contMap.contTransporterEpaId.col, manifest.contTransporterEpaId);
      // Box 26 - Transporter 2
      placeText(contPage, contMap.contTransporter2Name.row, contMap.contTransporter2Name.col, manifest.contTransporter2Name);
      placeText(contPage, contMap.contTransporter2EpaId.row, contMap.contTransporter2EpaId.col, manifest.contTransporter2EpaId);

      // Box 27-31 - Waste lines on this continuation page (with rowOffset support)
      for (var cw = 0; cw < linesOnThisPage; cw++) {
        var mLineNum = manifestLineStart + cw;
        var contRow = CONT_WASTE_START_ROW + (cw * CONT_WASTE_ROW_SPACING);
        var cwW = mLineNum;
        var cwWasteDesc = manifest['waste' + cwW + 'Description'] || '';
        var cwDescRow1Width = contMap.wasteContainerNum.col - contMap.wasteDesc.col - 1;
        var cwDescLns = wrapDescLines(cwWasteDesc, cwDescRow1Width, cwDescRow1Width);
        for (var cwDl = 0; cwDl < cwDescLns.length && cwDl < 3; cwDl++) {
          placeText(contPage, contRow + cwDl + (contMap.wasteDesc.rowOffset || 0), contMap.wasteDesc.col, cwDescLns[cwDl]);
        }
        placeText(contPage, contRow + (contMap.wasteHm.rowOffset || 0), contMap.wasteHm.col, manifest['waste' + cwW + 'HM']);
        placeText(contPage, contRow + (contMap.wasteContainerNum.rowOffset || 0), contMap.wasteContainerNum.col, manifest['waste' + cwW + 'ContainerNum']);
        placeText(contPage, contRow + (contMap.wasteContainerType.rowOffset || 0), contMap.wasteContainerType.col, manifest['waste' + cwW + 'ContainerType']);
        placeText(contPage, contRow + (contMap.wasteQty.rowOffset || 0), contMap.wasteQty.col, manifest['waste' + cwW + 'Qty']);
        placeText(contPage, contRow + (contMap.wasteUom.rowOffset || 0), contMap.wasteUom.col, manifest['waste' + cwW + 'Unit']);
        var cwCodeArr = parseWasteCodes((manifest['waste' + cwW + 'WasteCodes'] || '').trim());
        for (var cwCi = 0; cwCi < 6 && cwCi < cwCodeArr.length; cwCi++) {
          var cwWcRow = contRow + (cwCi >= 3 ? 1 : 0) + (contMap.wasteWc1.rowOffset || 0);
          var cwWcColOff = (cwCi % 3) * 5;
          placeText(contPage, cwWcRow, contMap.wasteWc1.col + cwWcColOff, cwCodeArr[cwCi]);
        }
      }

      // Box 32 - Special Handling (build from THIS page's waste lines only)
      var contParts14b = [];
      var contSh3b = manifest.specialHandling3 || '';
      for (var cp14b = 0; cp14b < linesOnThisPage; cp14b++) {
        var cpLN = manifestLineStart + cp14b;
        var cpPidB = manifest['waste' + cpLN + 'ProfileId'] || '';
        var cpCleanB = cpPidB ? cpPidB.split(/\s+/)[0] : '';
        var cpSzB = manifest['waste' + cpLN + 'ContainerSize'] || '';
        var cpTpB = manifest['waste' + cpLN + 'ContainerType'] || '';
        var cpDsB = manifest['waste' + cpLN + 'Description'] || '';
        if (!cpDsB && !cpPidB) continue;
        var cpEnt = '9b.' + cpLN + '= ';
        if (cpCleanB) cpEnt += cpCleanB;
        if (cpSzB) cpEnt += ' ' + cpSzB;
        if (cpTpB) cpEnt += ' ' + cpTpB;
        contParts14b.push(cpEnt.trim());
      }
      var contAutoB = contParts14b.join(', ');
      var contSh1 = '', contSh2 = '';
      if (contAutoB.length > 75) {
        var cCutB = contAutoB.lastIndexOf(', ', 75);
        if (cCutB <= 0) cCutB = 75;
        contSh1 = contAutoB.substring(0, cCutB);
        var cRestB = contAutoB.substring(cCutB).replace(/^,?\s*/, '');
        if (cRestB.length > 75) {
          var cCut2B = cRestB.lastIndexOf(', ', 75);
          if (cCut2B <= 0) cCut2B = 75;
          contSh2 = cRestB.substring(0, cCut2B);
          var cOverB = cRestB.substring(cCut2B).replace(/^,?\s*/, '');
          if (cOverB && !contSh3b) contSh3b = cOverB;
        } else {
          contSh2 = cRestB;
        }
      } else {
        contSh1 = contAutoB;
      }
      placeText(contPage, contMap.specialHandling.row, contMap.specialHandling.col, contSh1);
      placeText(contPage, contMap.specialHandling2.row, contMap.specialHandling2.col, contSh2);
      placeText(contPage, contMap.specialHandling3.row, contMap.specialHandling3.col, contSh3b);
      // Box 33 - Transporter Acknowledgment
      placeText(contPage, contMap.contTransporterPrintName.row, contMap.contTransporterPrintName.col, manifest.contTransporterPrintName);
      placeText(contPage, contMap.contTransporterDate.row, contMap.contTransporterDate.col, manifest.contTransporterDate);
      // Box 34 - Transporter 2 Acknowledgment
      placeText(contPage, contMap.contTransporter2PrintName.row, contMap.contTransporter2PrintName.col, manifest.contTransporter2PrintName);
      placeText(contPage, contMap.contTransporter2Date.row, contMap.contTransporter2Date.col, manifest.contTransporter2Date);
      // Box 35 - Discrepancy
      placeText(contPage, contMap.contDiscrepancyInfo.row, contMap.contDiscrepancyInfo.col, manifest.contDiscrepancyInfo);

      allPages.push(trimPage(contPage));
      remainingLines -= linesOnThisPage;
      manifestLineStart += linesOnThisPage;
      contPageNum++;
    }
    // Restore main form shifts
    colShift = savedMainColShift;
    rowShift = savedMainRowShift;
  }

  // Support ?page=N to print a specific page, or all pages if not specified
  var requestedPage = parseInt(req.query.page);
  var output;
  if (requestedPage && requestedPage >= 1 && requestedPage <= allPages.length) {
    output = allPages[requestedPage - 1];
  } else {
    output = allPages.join('\f');
  }
  // Trim trailing blank lines
  output = output.replace(/\n\s*$/, '');
  console.log('Print output: ' + allPages.length + ' page(s), ' + output.split('\n').length + ' lines');

  // Wrap in HTML with bold pre for darker printing
  var htmlOutput = '<!DOCTYPE html><html><head><title>Print Manifest</title><style>';
  htmlOutput += '@media print { @page { margin: 0; } body { margin: 0; } .print-btn { display: none; } }';
  htmlOutput += 'body { margin: 0; padding: 0; }';
  htmlOutput += 'pre { font-family: "Courier New", Courier, monospace; font-size: 10pt; font-weight: bold; margin: 0; padding: 0; line-height: 1; }';
  htmlOutput += '.print-btn { position: fixed; top: 10px; right: 10px; padding: 10px 24px; background: #2563eb; color: #fff; border: none; border-radius: 6px; font-size: 14px; font-weight: 600; cursor: pointer; z-index: 9999; box-shadow: 0 2px 8px rgba(0,0,0,0.2); }';
  htmlOutput += '.print-btn:hover { background: #1d4ed8; }';
  htmlOutput += '</style></head><body>';
  htmlOutput += '<button class="print-btn" onclick="window.print()">Print Manifest</button>';
  htmlOutput += '<pre>' + output.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;') + '</pre>';
  htmlOutput += '<script>setTimeout(function(){ window.print(); }, 500);</script></body></html>';
  res.set('Content-Type', 'text/html');
  res.send(htmlOutput);
});

// ESC/P2 raw print - generates .prn file for direct Epson LQ-590II printing
// Bypasses browser entirely - no margins, precise positioning
// Apply alignment overrides to RAW_MAP by computing deltas from FORM_8700_MAP defaults
function getActiveRawMap() {
  var base = getBaseRawMap();
  if (!customAlignment) return base;
  var baseForm = getBaseMap();
  var merged = {};
  var keys = Object.keys(base);
  for (var i = 0; i < keys.length; i++) {
    var key = keys[i];
    if (customAlignment[key] && baseForm[key]) {
      var deltaRow = customAlignment[key].row - baseForm[key].row;
      var deltaCol = customAlignment[key].col - baseForm[key].col;
      merged[key] = { row: base[key].row + deltaRow, col: base[key].col + deltaCol };
    } else {
      merged[key] = base[key];
    }
  }
  return merged;
}

var RAW_MAP = {
  // Original 12 CPI positions for direct printer output (no browser margin)
  generatorEpaId:     { row: 4, col: 18 },
  manifestTrackingNum: { row: 2, col: 55 },
  page:               { row: 4, col: 40 },
  totalPages:         { row: 4, col: 43 },
  emergencyPhone:     { row: 4, col: 47 },
  generatorName:      { row: 6, col: 8 },
  generatorMailAddr:  { row: 7, col: 8 },
  generatorMailCity:  { row: 8, col: 8 },
  generatorPhone:     { row: 8, col: 34 },
  generatorSiteAddr:  { row: 7, col: 48 },
  generatorSiteCity:  { row: 8, col: 48 },
  transporter1Name:   { row: 10, col: 8 },
  transporter1EpaId:  { row: 10, col: 66 },
  transporter2Name:   { row: 12, col: 8 },
  transporter2EpaId:  { row: 12, col: 66 },
  facilityName:       { row: 14, col: 8 },
  facilityEpaId:      { row: 14, col: 66 },
  facilityAddress:    { row: 15, col: 8 },
  facilityCity:       { row: 16, col: 8 },
  facilityState:      { row: 16, col: 24 },
  facilityZip:        { row: 16, col: 28 },
  facilityPhone:      { row: 16, col: 38 },
  waste1hm:           { row: 20, col: 3 },
  waste2hm:           { row: 23, col: 3 },
  waste3hm:           { row: 26, col: 3 },
  waste4hm:           { row: 29, col: 3 },
  waste1desc:         { row: 20, col: 7 },
  waste2desc:         { row: 23, col: 7 },
  waste3desc:         { row: 26, col: 7 },
  waste4desc:         { row: 29, col: 7 },
  waste1containerNum: { row: 20, col: 56 },
  waste1container:    { row: 20, col: 61 },
  waste2containerNum: { row: 23, col: 56 },
  waste2container:    { row: 23, col: 61 },
  waste3containerNum: { row: 26, col: 56 },
  waste3container:    { row: 26, col: 61 },
  waste4containerNum: { row: 29, col: 56 },
  waste4container:    { row: 29, col: 61 },
  waste1qty:          { row: 20, col: 66 },
  waste2qty:          { row: 23, col: 66 },
  waste3qty:          { row: 26, col: 66 },
  waste4qty:          { row: 29, col: 66 },
  waste1uom:          { row: 20, col: 73 },
  waste2uom:          { row: 23, col: 73 },
  waste3uom:          { row: 26, col: 73 },
  waste4uom:          { row: 29, col: 73 },
  waste1wc1:          { row: 20, col: 79 },
  waste1wc2:          { row: 20, col: 84 },
  waste1wc3:          { row: 20, col: 89 },
  waste1wc4:          { row: 21, col: 79 },
  waste1wc5:          { row: 21, col: 84 },
  waste1wc6:          { row: 21, col: 89 },
  waste2wc1:          { row: 23, col: 79 },
  waste2wc2:          { row: 23, col: 84 },
  waste2wc3:          { row: 23, col: 89 },
  waste2wc4:          { row: 24, col: 79 },
  waste2wc5:          { row: 24, col: 84 },
  waste2wc6:          { row: 24, col: 89 },
  waste3wc1:          { row: 26, col: 79 },
  waste3wc2:          { row: 26, col: 84 },
  waste3wc3:          { row: 26, col: 89 },
  waste3wc4:          { row: 27, col: 79 },
  waste3wc5:          { row: 27, col: 84 },
  waste3wc6:          { row: 27, col: 89 },
  waste4wc1:          { row: 29, col: 79 },
  waste4wc2:          { row: 29, col: 84 },
  waste4wc3:          { row: 29, col: 89 },
  waste4wc4:          { row: 30, col: 79 },
  waste4wc5:          { row: 30, col: 84 },
  waste4wc6:          { row: 30, col: 89 },
  specialHandling:    { row: 32, col: 8 },
  specialHandling2:   { row: 33, col: 8 },
  specialHandling3:   { row: 34, col: 8 },
  generatorCertName:  { row: 38, col: 8 }
};

app.get('/api/print/escp2/:id', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('ESC/P2 raw print: failed to re-read data:', e.message); }
  customAlignment = data.customAlignment || null;
  customAlignment22a = data.customAlignment22a || null;

  var manifest = null;
  for (var i = 0; i < data.manifests.length; i++) {
    if (data.manifests[i].id === req.params.id) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).send('Manifest not found');

  // Auto-file manifest as printed
  fileManifestAsPrinted(manifest.id);

  var M = getActiveRawMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(M, _fo);
  var commands = [];

  function addBytes(arr) { commands.push(Buffer.from(arr)); }
  function addText(text) { commands.push(Buffer.from(text, 'ascii')); }

  // Current shift values for ESC/P2 positioning (swapped for continuation pages)
  var prnColShift = colShift;
  var prnRowShift = rowShift;

  // Position print head and print text
  // Row/col are 1-based. Horizontal: (col-1)*5 in 1/60" units. Vertical: (row-1)*60 in 1/360" units.
  // Applies prnColShift/prnRowShift (can be fractional, e.g. 0.5)
  function printAt(row, col, text) {
    if (!text) return;
    text = String(text);
    // ESC ( V 2 0 mL mH - absolute vertical position in 1/360"
    var vPos = Math.round((row - 1 + prnRowShift) * 60);
    if (vPos < 0) vPos = 0;
    var mL = vPos & 0xFF;
    var mH = (vPos >> 8) & 0xFF;
    addBytes([0x1B, 0x28, 0x56, 0x02, 0x00, mL, mH]);
    // ESC $ nL nH - absolute horizontal position in 1/60"
    var hPos = Math.round((col - 1 + prnColShift) * 5);
    if (hPos < 0) hPos = 0;
    var nL = hPos & 0xFF;
    var nH = (hPos >> 8) & 0xFF;
    addBytes([0x1B, 0x24, nL, nH]);
    // Print the text
    addText(text);
  }

  // Smart parse waste codes (reuse existing logic)
  function parseWC(allCodes) {
    if (!allCodes) return [];
    var codeArr = allCodes.split(/[\s,]+/).filter(function(c) { return c.length > 0; });
    var needsSmart = false;
    for (var sc = 0; sc < codeArr.length; sc++) {
      if (codeArr[sc].length > 4) { needsSmart = true; break; }
    }
    if (needsSmart) {
      var smartCodes = [];
      var joined = allCodes.replace(/[\s,]+/g, '');
      var letterRe = /[A-Za-z]\d{3}/g;
      var lm;
      var positions = [];
      while ((lm = letterRe.exec(joined)) !== null) {
        positions.push({start: lm.index, end: lm.index + lm[0].length, code: lm[0]});
      }
      var lastEnd = 0;
      for (var pi = 0; pi < positions.length; pi++) {
        var gap = joined.substring(lastEnd, positions[pi].start);
        if (gap.length > 0) {
          var gapNums = gap.match(/\d{3}/g);
          if (gapNums) { for (var gi = 0; gi < gapNums.length; gi++) smartCodes.push(gapNums[gi]); }
        }
        smartCodes.push(positions[pi].code);
        lastEnd = positions[pi].end;
      }
      var trail = joined.substring(lastEnd);
      if (trail.length > 0) {
        var trailNums = trail.match(/\d{3}/g);
        if (trailNums) { for (var ti = 0; ti < trailNums.length; ti++) smartCodes.push(trailNums[ti]); }
      }
      if (smartCodes.length > 1) codeArr = smartCodes;
    }
    return codeArr;
  }

  // Wrap description text
  function wrapDesc(text, maxFirst, maxCont) {
    if (!text) return [];
    var remaining = String(text);
    if (remaining.length <= maxFirst) return [remaining];
    var result = [];
    var cut = remaining.lastIndexOf(' ', maxFirst);
    if (cut <= 0) cut = maxFirst;
    result.push(remaining.substring(0, cut));
    remaining = remaining.substring(cut).replace(/^\s+/, '');
    while (remaining.length > 0) {
      if (remaining.length <= maxCont) { result.push(remaining); break; }
      cut = remaining.lastIndexOf(' ', maxCont);
      if (cut <= 0) cut = maxCont;
      result.push(remaining.substring(0, cut));
      remaining = remaining.substring(cut).replace(/^\s+/, '');
    }
    return result;
  }

  // === Initialize printer ===
  addBytes([0x1B, 0x40]); // ESC @ - Initialize/reset
  addBytes([0x1B, 0x4D]); // ESC M - Select 12 CPI (Elite)
  addBytes([0x1B, 0x32]); // ESC 2 - Set 1/6" line spacing (6 LPI)
  addBytes([0x1B, 0x45]); // ESC E - Bold/emphasized on
  addBytes([0x1B, 0x47]); // ESC G - Double-strike on

  // === Page 1 - Main Form (8700-22) ===

  // Count active waste lines
  var rawWLC = parseInt(manifest.wasteLineCount) || 4;
  var wasteLineCount = 0;
  for (var wlc = 1; wlc <= Math.max(rawWLC, 4); wlc++) {
    var wd = (manifest['waste' + wlc + 'Description'] || '').replace(/^RQ,?\s*/i, '').trim();
    var wco = (manifest['waste' + wlc + 'WasteCodes'] || '').trim();
    var wq = (manifest['waste' + wlc + 'Qty'] || '').trim();
    if (wd || wco || wq) wasteLineCount = wlc;
  }
  if (wasteLineCount < 4) wasteLineCount = 4;
  var totalPages = wasteLineCount <= 4 ? 1 : Math.ceil((wasteLineCount - 4) / CONT_MAX_WASTE_LINES) + 1;

  // Box 1 - Generator EPA ID
  printAt(M.generatorEpaId.row, M.generatorEpaId.col, manifest.generatorEpaId);
  // Box 2 - Page ("Page 1 of" is preprinted, only print total pages)
  if (manifest.pageTotal) printAt(M.totalPages.row, M.totalPages.col, manifest.pageTotal);
  // Box 4 - Manifest Tracking Number (PRE-PRINTED on form - do NOT print)
  // if (manifest.manifestTrackingNum) printAt(M.manifestTrackingNum.row, M.manifestTrackingNum.col, manifest.manifestTrackingNum);
  // Box 3 - Emergency Response Phone
  printAt(M.emergencyPhone.row, M.emergencyPhone.col, manifest.emergencyPhone);
  // Box 5 - Generator
  printAt(M.generatorName.row, M.generatorName.col, manifest.generatorName);
  printAt(M.generatorPhone.row, M.generatorPhone.col, manifest.generatorPhone);
  printAt(M.generatorMailAddr.row, M.generatorMailAddr.col, manifest.generatorAddress);
  printAt(M.generatorMailCity.row, M.generatorMailCity.col, manifest.generatorCityStZip);
  printAt(M.generatorSiteAddr.row, M.generatorSiteAddr.col, manifest.genSiteAddress);
  printAt(M.generatorSiteCity.row, M.generatorSiteCity.col, manifest.genSiteCityStZip);
  // Box 6 - Transporter 1
  printAt(M.transporter1Name.row, M.transporter1Name.col, manifest.transporter1Name);
  printAt(M.transporter1EpaId.row, M.transporter1EpaId.col, manifest.transporter1EpaId);
  // Box 7 - Transporter 2
  printAt(M.transporter2Name.row, M.transporter2Name.col, manifest.transporter2Name);
  printAt(M.transporter2EpaId.row, M.transporter2EpaId.col, manifest.transporter2EpaId);
  // Box 8 - Designated Facility
  printAt(M.facilityName.row, M.facilityName.col, manifest.facilityName);
  printAt(M.facilityEpaId.row, M.facilityEpaId.col, manifest.facilityEpaId);
  printAt(M.facilityAddress.row, M.facilityAddress.col, manifest.facilityAddress);
  printAt(M.facilityPhone.row, M.facilityPhone.col, manifest.facilityPhone);
  printAt(M.facilityCity.row, M.facilityCity.col, manifest.facilityCityStZip);

  // Boxes 9-13 - Waste Lines (1-4 on main form)
  var maxOnPage1 = Math.min(wasteLineCount, 4);
  for (var w = 1; w <= maxOnPage1; w++) {
    var hmKey = 'waste' + w + 'hm';
    var descKey = 'waste' + w + 'desc';
    var baseRow = M[hmKey].row;

    // Box 9a - HM
    printAt(M[hmKey].row, M[hmKey].col, manifest['waste' + w + 'HM']);
    // Box 9b - Description (with word wrap)
    var descText = manifest['waste' + w + 'Description'] || '';
    var descMaxFirst = M['waste' + w + 'containerNum'].col - M[descKey].col - 1;
    var descLines = wrapDesc(descText, descMaxFirst, descMaxFirst);
    for (var dl = 0; dl < descLines.length && dl < 3; dl++) {
      printAt(M[descKey].row + dl, M[descKey].col, descLines[dl]);
    }
    // Box 10 - Containers
    printAt(M['waste' + w + 'containerNum'].row, M['waste' + w + 'containerNum'].col, manifest['waste' + w + 'ContainerNum']);
    printAt(M['waste' + w + 'containerNum'].row, M['waste' + w + 'container'].col, manifest['waste' + w + 'ContainerType']);
    // Box 11 - Qty
    printAt(M['waste' + w + 'qty'].row, M['waste' + w + 'qty'].col, manifest['waste' + w + 'Qty']);
    // Box 12 - Unit
    printAt(M['waste' + w + 'uom'].row, M['waste' + w + 'uom'].col, manifest['waste' + w + 'Unit']);
    // Box 13 - Waste Codes
    var wcKey = 'waste' + w + 'wc';
    var codes = parseWC((manifest['waste' + w + 'WasteCodes'] || '').trim());
    for (var ci = 0; ci < 6 && ci < codes.length; ci++) {
      var wcField = wcKey + (ci + 1);
      if (M[wcField]) {
        printAt(M[wcField].row, M[wcField].col, codes[ci]);
      }
    }
  }

  // Box 14 - Use user-entered text if present, otherwise auto-generate from waste lines
  var sh3 = manifest.specialHandling3 || '';
  var sh1 = '';
  var sh2 = '';
  if (manifest.specialHandling && manifest.specialHandling.trim()) {
    sh1 = manifest.specialHandling;
    sh2 = manifest.specialHandling2 || '';
  } else {
    var parts14 = [];
    var box14max = Math.min(wasteLineCount, 4);
    for (var b14 = 1; b14 <= box14max; b14++) {
      var pid14 = manifest['waste' + b14 + 'ProfileId'] || '';
      var csize14 = manifest['waste' + b14 + 'ContainerSize'] || '';
      var ctype14 = manifest['waste' + b14 + 'ContainerType'] || '';
      var desc14 = manifest['waste' + b14 + 'Description'] || '';
      if (!desc14 && !pid14) continue;
      var label14 = '9b.' + b14 + '= ';
      var cleanPid = pid14 ? pid14.split(/\s+/)[0] : '';
      if (cleanPid) label14 += cleanPid;
      if (csize14) label14 += ' ' + csize14;
      if (ctype14) label14 += ' ' + ctype14;
      parts14.push(label14.trim());
    }
    var autoText = parts14.join(', ');
    if (autoText.length > 75) {
      var cut14 = autoText.lastIndexOf(', ', 75);
      if (cut14 <= 0) cut14 = 75;
      sh1 = autoText.substring(0, cut14);
      var rest14 = autoText.substring(cut14).replace(/^,?\s*/, '');
      if (rest14.length > 75) {
        var cut14b = rest14.lastIndexOf(', ', 75);
        if (cut14b <= 0) cut14b = 75;
        sh2 = rest14.substring(0, cut14b);
        var overflow14 = rest14.substring(cut14b).replace(/^,?\s*/, '');
        if (overflow14 && !sh3) sh3 = overflow14;
      } else {
        sh2 = rest14;
      }
    } else {
      sh1 = autoText;
    }
  }
  printAt(M.specialHandling.row, M.specialHandling.col, sh1);
  printAt(M.specialHandling2.row, M.specialHandling2.col, sh2);
  printAt(M.specialHandling3.row, M.specialHandling3.col, sh3);

  // Box 15 - Generator Certification
  printAt(M.generatorCertName.row, M.generatorCertName.col, manifest.generatorPrintName);

  // Form feed to eject page 1
  addBytes([0x0C]);

  // === Continuation Pages (8700-22A) - if needed ===
  if (wasteLineCount > 4) {
    var contMap = getActiveForm22aMap();
    var _fo22a = parseFieldOffsets22a(req);
    applyFieldOffsets22a(contMap, _fo22a);
    var remainingLines = wasteLineCount - 4;
    var contPageNum = 2;
    var manifestLineStart = 5;
    var contPageCount = Math.ceil(remainingLines / CONT_MAX_WASTE_LINES);
    // Swap to 22A shifts for continuation pages
    prnColShift = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
    prnRowShift = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
    // Add My Printer per-browser global shift for 22A
    prnColShift += (parseFloat(req.query.colOffset22a) || 0);
    prnRowShift += (parseFloat(req.query.rowOffset22a) || 0);

    for (var cpIdx = 0; cpIdx < contPageCount; cpIdx++) {
      var linesOnThisPage = Math.min(remainingLines, CONT_MAX_WASTE_LINES);

      // Re-initialize for new page
      addBytes([0x1B, 0x40]); // ESC @ reset
      addBytes([0x1B, 0x4D]); // 12 CPI
      addBytes([0x1B, 0x32]); // 6 LPI
      addBytes([0x1B, 0x45]); // ESC E - Bold/emphasized on
      addBytes([0x1B, 0x47]); // ESC G - Double-strike on

      printAt(contMap.generatorEpaId.row, contMap.generatorEpaId.col, manifest.generatorEpaId);
      // Page number not printed - "Page __" is preprinted; only print total pages ("of __")
      printAt(contMap.totalPages.row, contMap.totalPages.col, String(totalPages));
      printAt(contMap.manifestTrackingNum.row, contMap.manifestTrackingNum.col, manifest.manifestTrackingNum);
      printAt(contMap.generatorName.row, contMap.generatorName.col, manifest.generatorName);
      printAt(contMap.contTransporterName.row, contMap.contTransporterName.col, manifest.contTransporterName);
      printAt(contMap.contTransporterEpaId.row, contMap.contTransporterEpaId.col, manifest.contTransporterEpaId);
      printAt(contMap.contTransporter2Name.row, contMap.contTransporter2Name.col, manifest.contTransporter2Name);
      printAt(contMap.contTransporter2EpaId.row, contMap.contTransporter2EpaId.col, manifest.contTransporter2EpaId);

      // Waste lines on continuation page
      for (var cw = 0; cw < linesOnThisPage; cw++) {
        var mLineNum = manifestLineStart + cw;
        var contRow = CONT_WASTE_START_ROW + (cw * CONT_WASTE_ROW_SPACING);
        var cwDesc = manifest['waste' + mLineNum + 'Description'] || '';
        var cwDescLines = wrapDesc(cwDesc, 40, 40);
        for (var cdl = 0; cdl < cwDescLines.length && cdl < 3; cdl++) {
          printAt(contRow + cdl + (contMap.wasteDesc.rowOffset || 0), contMap.wasteDesc.col, cwDescLines[cdl]);
        }
        printAt(contRow + (contMap.wasteHm.rowOffset || 0), contMap.wasteHm.col, manifest['waste' + mLineNum + 'HM']);
        printAt(contRow + (contMap.wasteContainerNum.rowOffset || 0), contMap.wasteContainerNum.col, manifest['waste' + mLineNum + 'ContainerNum']);
        printAt(contRow + (contMap.wasteContainerType.rowOffset || 0), contMap.wasteContainerType.col, manifest['waste' + mLineNum + 'ContainerType']);
        printAt(contRow + (contMap.wasteQty.rowOffset || 0), contMap.wasteQty.col, manifest['waste' + mLineNum + 'Qty']);
        printAt(contRow + (contMap.wasteUom.rowOffset || 0), contMap.wasteUom.col, manifest['waste' + mLineNum + 'Unit']);
        var cwCodes = parseWC((manifest['waste' + mLineNum + 'WasteCodes'] || '').trim());
        for (var cci = 0; cci < 6 && cci < cwCodes.length; cci++) {
          var cwRow = contRow + (cci >= 3 ? 1 : 0) + (contMap.wasteWc1.rowOffset || 0);
          var cwColOff = (cci % 3) * 5;
          printAt(cwRow, contMap.wasteWc1.col + cwColOff, cwCodes[cci]);
        }
      }

      // Box 32 - Special Handling (build from THIS page's waste lines only)
      var contParts14c = [];
      var contSh3c = manifest.specialHandling3 || '';
      for (var cp14c = 0; cp14c < linesOnThisPage; cp14c++) {
        var cpLNc = manifestLineStart + cp14c;
        var cpPidC = manifest['waste' + cpLNc + 'ProfileId'] || '';
        var cpCleanC = cpPidC ? cpPidC.split(/\s+/)[0] : '';
        var cpSzC = manifest['waste' + cpLNc + 'ContainerSize'] || '';
        var cpTpC = manifest['waste' + cpLNc + 'ContainerType'] || '';
        var cpDsC = manifest['waste' + cpLNc + 'Description'] || '';
        if (!cpDsC && !cpPidC) continue;
        var cpEntC = '9b.' + cpLNc + '= ';
        if (cpCleanC) cpEntC += cpCleanC;
        if (cpSzC) cpEntC += ' ' + cpSzC;
        if (cpTpC) cpEntC += ' ' + cpTpC;
        contParts14c.push(cpEntC.trim());
      }
      var contAutoC = contParts14c.join(', ');
      var cSh1 = '', cSh2 = '';
      if (contAutoC.length > 75) {
        var cCutC = contAutoC.lastIndexOf(', ', 75);
        if (cCutC <= 0) cCutC = 75;
        cSh1 = contAutoC.substring(0, cCutC);
        var cRestC = contAutoC.substring(cCutC).replace(/^,?\s*/, '');
        if (cRestC.length > 75) {
          var cCut2C = cRestC.lastIndexOf(', ', 75);
          if (cCut2C <= 0) cCut2C = 75;
          cSh2 = cRestC.substring(0, cCut2C);
          var cOverC = cRestC.substring(cCut2C).replace(/^,?\s*/, '');
          if (cOverC && !contSh3c) contSh3c = cOverC;
        } else {
          cSh2 = cRestC;
        }
      } else {
        cSh1 = contAutoC;
      }
      printAt(contMap.specialHandling.row, contMap.specialHandling.col, cSh1);
      printAt(contMap.specialHandling2.row, contMap.specialHandling2.col, cSh2);
      printAt(contMap.specialHandling3.row, contMap.specialHandling3.col, contSh3c);
      printAt(contMap.contTransporterPrintName.row, contMap.contTransporterPrintName.col, manifest.contTransporterPrintName);
      printAt(contMap.contTransporterDate.row, contMap.contTransporterDate.col, manifest.contTransporterDate);
      printAt(contMap.contTransporter2PrintName.row, contMap.contTransporter2PrintName.col, manifest.contTransporter2PrintName);
      printAt(contMap.contTransporter2Date.row, contMap.contTransporter2Date.col, manifest.contTransporter2Date);
      printAt(contMap.contDiscrepancyInfo.row, contMap.contDiscrepancyInfo.col, manifest.contDiscrepancyInfo);

      addBytes([0x0C]); // Form feed
      remainingLines -= linesOnThisPage;
      manifestLineStart += linesOnThisPage;
      contPageNum++;
    }
  }

  // Combine all buffers and send as downloadable .prn file
  var output = Buffer.concat(commands);
  var filename = 'manifest-' + (manifest.manifestTrackingNum || manifest.id) + '.prn';
  res.set('Content-Type', 'application/octet-stream');
  res.set('Content-Disposition', 'attachment; filename="' + filename + '"');
  res.send(output);
});

// === Direct Print - HTML with CSS absolute positioning ===
// Opens in new tab, user selects Epson printer and clicks Print. No file download needed.
app.get('/api/print/direct/:id', function(req, res) {
  // Re-sync alignment from data object before printing
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('Direct print: failed to re-read data:', e.message); }
  colShift = (typeof data.colShift === 'number') ? data.colShift : 0;
  rowShift = (typeof data.rowShift === 'number') ? data.rowShift : 0;
  customAlignment = data.customAlignment || null;
  customAlignment22a = data.customAlignment22a || null;
  var myPrinterCol = parseFloat(req.query.colOffset) || 0;
  var myPrinterRow = parseFloat(req.query.rowOffset) || 0;
  console.log('Direct Print: using colShift=' + colShift + ', rowShift=' + rowShift + ', myPrinterCol=' + myPrinterCol + ', myPrinterRow=' + myPrinterRow + ', hasCustomAlignment=' + !!customAlignment);

  var manifest = null;
  for (var i = 0; i < data.manifests.length; i++) {
    if (data.manifests[i].id === req.params.id) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).send('Manifest not found');

  // Auto-file manifest as printed
  fileManifestAsPrinted(manifest.id);

  console.log('Direct Print manifest id=' + manifest.id + ', manifestTrackingNum="' + (manifest.manifestTrackingNum || '') + '"');

  var M = getActiveRawMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(M, _fo);
  console.log('Direct Print M.manifestTrackingNum=' + JSON.stringify(M.manifestTrackingNum));

  // Collect all text placements: [{row, col, text, page}]
  var placements = [];
  function placeAt(row, col, text, pg) {
    if (!text) return;
    placements.push({ row: row, col: col, text: String(text), page: pg || 1 });
  }

  // Reuse word wrap
  function wrapDesc(text, maxFirst, maxCont) {
    if (!text) return [];
    var remaining = String(text);
    if (remaining.length <= maxFirst) return [remaining];
    var result = [];
    var cut = remaining.lastIndexOf(' ', maxFirst);
    if (cut <= 0) cut = maxFirst;
    result.push(remaining.substring(0, cut));
    remaining = remaining.substring(cut).replace(/^\s+/, '');
    while (remaining.length > 0) {
      if (remaining.length <= maxCont) { result.push(remaining); break; }
      cut = remaining.lastIndexOf(' ', maxCont);
      if (cut <= 0) cut = maxCont;
      result.push(remaining.substring(0, cut));
      remaining = remaining.substring(cut).replace(/^\s+/, '');
    }
    return result;
  }

  // Smart parse waste codes
  function parseWC(allCodes) {
    if (!allCodes) return [];
    var codeArr = allCodes.split(/[\s,]+/).filter(function(c) { return c.length > 0; });
    var needsSmart = false;
    for (var sc = 0; sc < codeArr.length; sc++) {
      if (codeArr[sc].length > 4) { needsSmart = true; break; }
    }
    if (needsSmart) {
      var smartCodes = [];
      var joined = allCodes.replace(/[\s,]+/g, '');
      var letterRe = /[A-Za-z]\d{3}/g;
      var lm;
      var positions = [];
      while ((lm = letterRe.exec(joined)) !== null) {
        positions.push({start: lm.index, end: lm.index + lm[0].length, code: lm[0]});
      }
      var lastEnd = 0;
      for (var pi = 0; pi < positions.length; pi++) {
        var gap = joined.substring(lastEnd, positions[pi].start);
        if (gap.length > 0) {
          var gapNums = gap.match(/\d{3}/g);
          if (gapNums) { for (var gi = 0; gi < gapNums.length; gi++) smartCodes.push(gapNums[gi]); }
        }
        smartCodes.push(positions[pi].code);
        lastEnd = positions[pi].end;
      }
      var trail = joined.substring(lastEnd);
      if (trail.length > 0) {
        var trailNums = trail.match(/\d{3}/g);
        if (trailNums) { for (var ti = 0; ti < trailNums.length; ti++) smartCodes.push(trailNums[ti]); }
      }
      if (smartCodes.length > 1) codeArr = smartCodes;
    }
    return codeArr;
  }

  // Count active waste lines
  var rawWLC = parseInt(manifest.wasteLineCount) || 4;
  var wasteLineCount = 0;
  for (var wlc = 1; wlc <= Math.max(rawWLC, 4); wlc++) {
    var wd = (manifest['waste' + wlc + 'Description'] || '').replace(/^RQ,?\s*/i, '').trim();
    var wco = (manifest['waste' + wlc + 'WasteCodes'] || '').trim();
    var wq = (manifest['waste' + wlc + 'Qty'] || '').trim();
    console.log('  Direct print waste' + wlc + ': desc="' + (manifest['waste' + wlc + 'Description'] || '') + '" pid="' + (manifest['waste' + wlc + 'ProfileId'] || '') + '" csize="' + (manifest['waste' + wlc + 'ContainerSize'] || '') + '" ctype="' + (manifest['waste' + wlc + 'ContainerType'] || '') + '"');
    if (wd || wco || wq) wasteLineCount = wlc;
  }
  if (wasteLineCount < 4) wasteLineCount = 4;
  console.log('Direct print: rawWLC=' + rawWLC + ', activeWasteLines=' + wasteLineCount);
  var totalPages = wasteLineCount <= 4 ? 1 : Math.ceil((wasteLineCount - 4) / CONT_MAX_WASTE_LINES) + 1;

  // === Page 1 - Main Form (8700-22) ===
  placeAt(M.generatorEpaId.row, M.generatorEpaId.col, manifest.generatorEpaId);
  // Box 2 - "Page 1 of" is preprinted, only print total pages
  if (manifest.pageTotal) placeAt(M.totalPages.row, M.totalPages.col, manifest.pageTotal);
  // Box 4 - Manifest Tracking Number (PRE-PRINTED on form - do NOT print)
  // if (manifest.manifestTrackingNum) placeAt(M.manifestTrackingNum.row, M.manifestTrackingNum.col, manifest.manifestTrackingNum);
  placeAt(M.emergencyPhone.row, M.emergencyPhone.col, manifest.emergencyPhone);
  placeAt(M.generatorName.row, M.generatorName.col, manifest.generatorName);
  placeAt(M.generatorPhone.row, M.generatorPhone.col, manifest.generatorPhone);
  placeAt(M.generatorMailAddr.row, M.generatorMailAddr.col, manifest.generatorAddress);
  placeAt(M.generatorMailCity.row, M.generatorMailCity.col, manifest.generatorCityStZip);
  placeAt(M.generatorSiteAddr.row, M.generatorSiteAddr.col, manifest.genSiteAddress);
  placeAt(M.generatorSiteCity.row, M.generatorSiteCity.col, manifest.genSiteCityStZip);
  placeAt(M.transporter1Name.row, M.transporter1Name.col, manifest.transporter1Name);
  placeAt(M.transporter1EpaId.row, M.transporter1EpaId.col, manifest.transporter1EpaId);
  placeAt(M.transporter2Name.row, M.transporter2Name.col, manifest.transporter2Name);
  placeAt(M.transporter2EpaId.row, M.transporter2EpaId.col, manifest.transporter2EpaId);
  placeAt(M.facilityName.row, M.facilityName.col, manifest.facilityName);
  placeAt(M.facilityEpaId.row, M.facilityEpaId.col, manifest.facilityEpaId);
  placeAt(M.facilityAddress.row, M.facilityAddress.col, manifest.facilityAddress);
  placeAt(M.facilityPhone.row, M.facilityPhone.col, manifest.facilityPhone);
  placeAt(M.facilityCity.row, M.facilityCity.col, manifest.facilityCityStZip);

  // DOT ERG (Emergency Response Guidebook) lookup by UN/NA number
  var ERG_LOOKUP = {
    '1005': '125', '1017': '124', '1049': '115', '1072': '122', '1075': '115',
    '1090': '127', '1170': '127', '1202': '128', '1203': '128', '1219': '129',
    '1230': '131', '1263': '128', '1268': '128', '1270': '128', '1381': '136',
    '1402': '138', '1547': '153', '1593': '160', '1760': '154', '1789': '157',
    '1805': '154', '1824': '154', '1830': '137', '1831': '137', '1863': '128',
    '1950': '126', '1978': '115', '1992': '131', '1993': '128', '1999': '130',
    '2014': '140', '2031': '157', '2078': '156', '2312': '153', '2672': '154',
    '2794': '154', '2795': '154', '2809': '172', '2810': '153', '2920': '132',
    '2924': '132', '3077': '171', '3082': '171', '3175': '133', '3257': '171',
    '3258': '171', '3264': '154', '3266': '154', '3291': '158', '3334': '171',
    '3335': '171'
  };

  // Extract UN/NA number from description and look up ERG guide
  function getErgNumber(text) {
    if (!text) return '';
    // Non RCRA always gets ERG # 171
    if (/non[\s\-]*rcra/i.test(text)) return '171';
    // Look up UN/NA number (with or without UN/NA prefix)
    var match = text.match(/(?:UN|NA)\s*(\d{4})/i);
    if (match && ERG_LOOKUP[match[1]]) {
      return ERG_LOOKUP[match[1]];
    }
    // Fallback: try to find a bare 4-digit number that matches the lookup
    var bareMatch = text.match(/\b(\d{4})\b/g);
    if (bareMatch) {
      for (var bi = 0; bi < bareMatch.length; bi++) {
        if (ERG_LOOKUP[bareMatch[bi]]) return ERG_LOOKUP[bareMatch[bi]];
      }
    }
    return '';
  }

  // Format shipping description: Title Case with exceptions
  // n.o.s. = lowercase, PG/UN/NA/RQ = uppercase, everything else = Title Case
  function formatShipDesc(text) {
    if (!text) return '';
    // Collapse all extra whitespace first
    var result = text.replace(/\s+/g, ' ').trim();
    // Clean up spacing around commas: remove space before comma, ensure single space after
    result = result.replace(/\s*,\s*/g, ', ');
    // First lowercase everything, then title-case each word
    result = result.toLowerCase().replace(/\b\w/g, function(c) { return c.toUpperCase(); });
    // Fix exceptions: n.o.s. should be all lowercase
    result = result.replace(/N\.O\.S\./gi, 'n.o.s.');
    result = result.replace(/\bNos\b/gi, 'n.o.s.');
    // PG should be uppercase
    result = result.replace(/\bPg\b/g, 'PG');
    // Fix packing group Roman numerals: Iii -> III, Ii -> II (after PG or standalone)
    result = result.replace(/\bIii\b/g, 'III');
    result = result.replace(/\bIi\b/g, 'II');
    // UN and NA (hazmat ID prefixes) should be uppercase
    result = result.replace(/\bUn(\d)/g, 'UN$1');
    result = result.replace(/\bNa(\d)/g, 'NA$1');
    // RQ should be uppercase
    result = result.replace(/\bRq,/g, 'RQ,');
    result = result.replace(/\bRq\b/g, 'RQ');
    // RCRA should be uppercase
    result = result.replace(/\bRcra\b/g, 'RCRA');
    // ERG should be uppercase (in case it gets title-cased)
    result = result.replace(/\bErg\b/g, 'ERG');
    return result;
  }

  // Waste Lines 1-4
  var maxOnPage1 = Math.min(wasteLineCount, 4);
  for (var w = 1; w <= maxOnPage1; w++) {
    var hmKey = 'waste' + w + 'hm';
    var descKey = 'waste' + w + 'desc';
    var baseRow = M[hmKey].row;
    placeAt(M[hmKey].row, M[hmKey].col, manifest['waste' + w + 'HM']);
    var rawDesc = (manifest['waste' + w + 'Description'] || '').replace(/\s+/g, ' ').trim();
    var ergNum = getErgNumber(rawDesc);
    var descText = formatShipDesc(rawDesc);
    if (ergNum && descText.indexOf('ERG') === -1) descText += ', ERG # ' + ergNum;
    var descMaxWidth = M['waste' + w + 'containerNum'].col - M[descKey].col - 1;
    var descLines = wrapDesc(descText, descMaxWidth, descMaxWidth);
    for (var dl = 0; dl < descLines.length && dl < 3; dl++) {
      placeAt(M[descKey].row + dl, M[descKey].col, descLines[dl]);
    }
    placeAt(M['waste' + w + 'containerNum'].row, M['waste' + w + 'containerNum'].col, manifest['waste' + w + 'ContainerNum']);
    placeAt(M['waste' + w + 'containerNum'].row, M['waste' + w + 'container'].col, manifest['waste' + w + 'ContainerType']);
    placeAt(M['waste' + w + 'qty'].row, M['waste' + w + 'qty'].col, manifest['waste' + w + 'Qty']);
    placeAt(M['waste' + w + 'uom'].row, M['waste' + w + 'uom'].col, manifest['waste' + w + 'Unit']);
    var wcKey = 'waste' + w + 'wc';
    var codes = parseWC((manifest['waste' + w + 'WasteCodes'] || '').trim());
    for (var ci = 0; ci < 6 && ci < codes.length; ci++) {
      var wcField = wcKey + (ci + 1);
      if (M[wcField]) {
        placeAt(M[wcField].row, M[wcField].col, codes[ci]);
      }
    }
  }

  // Box 14 - Use user-entered text if present, otherwise auto-generate from waste lines
  var sh3 = manifest.specialHandling3 || '';
  var sh1 = '';
  var sh2 = '';
  if (manifest.specialHandling && manifest.specialHandling.trim()) {
    sh1 = manifest.specialHandling;
    sh2 = manifest.specialHandling2 || '';
  } else {
    var parts14 = [];
    var box14max = Math.min(wasteLineCount, 4);
    for (var b14 = 1; b14 <= box14max; b14++) {
      var pid14 = manifest['waste' + b14 + 'ProfileId'] || '';
      var csize14 = manifest['waste' + b14 + 'ContainerSize'] || '';
      var ctype14 = manifest['waste' + b14 + 'ContainerType'] || '';
      var desc14 = manifest['waste' + b14 + 'Description'] || '';
      if (!desc14 && !pid14) continue;
      var label14 = '9b.' + b14 + '= ';
      var cleanPid = pid14 ? pid14.split(/\s+/)[0] : '';
      if (cleanPid) label14 += cleanPid;
      if (csize14) label14 += ' ' + csize14;
      if (ctype14) label14 += ' ' + ctype14;
      parts14.push(label14.trim());
    }
    var autoText = parts14.join(', ');
    if (autoText.length > 75) {
      var cut14 = autoText.lastIndexOf(', ', 75);
      if (cut14 <= 0) cut14 = 75;
      sh1 = autoText.substring(0, cut14);
      var rest14 = autoText.substring(cut14).replace(/^,?\s*/, '');
      if (rest14.length > 75) {
        var cut14b = rest14.lastIndexOf(', ', 75);
        if (cut14b <= 0) cut14b = 75;
        sh2 = rest14.substring(0, cut14b);
        var overflow14 = rest14.substring(cut14b).replace(/^,?\s*/, '');
        if (overflow14 && !sh3) sh3 = overflow14;
      } else {
        sh2 = rest14;
      }
    } else {
      sh1 = autoText;
    }
  }
  placeAt(M.specialHandling.row, M.specialHandling.col, sh1);
  placeAt(M.specialHandling2.row, M.specialHandling2.col, sh2);
  placeAt(M.specialHandling3.row, M.specialHandling3.col, sh3);
  placeAt(M.generatorCertName.row, M.generatorCertName.col, manifest.generatorPrintName);

  // === Continuation Pages ===
  if (wasteLineCount > 4) {
    var contMap = getActiveRaw22aMap();
    var _fo22a = parseFieldOffsets22a(req);
    applyFieldOffsets22a(contMap, _fo22a);
    var remainingLines = wasteLineCount - 4;
    var contPageNum = 2;
    var manifestLineStart = 5;
    var contPageCount = Math.ceil(remainingLines / CONT_MAX_WASTE_LINES);
    for (var cpIdx = 0; cpIdx < contPageCount; cpIdx++) {
      var pg = cpIdx + 2;
      var linesOnThisPage = Math.min(remainingLines, CONT_MAX_WASTE_LINES);
      placeAt(contMap.generatorEpaId.row, contMap.generatorEpaId.col, manifest.generatorEpaId, pg);
      // Page number not printed - "Page __" is preprinted; only print total pages ("of __")
      placeAt(contMap.totalPages.row, contMap.totalPages.col, String(totalPages), pg);
      placeAt(contMap.manifestTrackingNum.row, contMap.manifestTrackingNum.col, manifest.manifestTrackingNum, pg);
      placeAt(contMap.generatorName.row, contMap.generatorName.col, manifest.generatorName, pg);
      placeAt(contMap.contTransporterName.row, contMap.contTransporterName.col, manifest.contTransporterName, pg);
      placeAt(contMap.contTransporterEpaId.row, contMap.contTransporterEpaId.col, manifest.contTransporterEpaId, pg);
      placeAt(contMap.contTransporter2Name.row, contMap.contTransporter2Name.col, manifest.contTransporter2Name, pg);
      placeAt(contMap.contTransporter2EpaId.row, contMap.contTransporter2EpaId.col, manifest.contTransporter2EpaId, pg);
      for (var cw = 0; cw < linesOnThisPage; cw++) {
        var mLineNum = manifestLineStart + cw;
        var contRow = CONT_WASTE_START_ROW + (cw * CONT_WASTE_ROW_SPACING);
        var cwRawDesc = (manifest['waste' + mLineNum + 'Description'] || '').replace(/\s+/g, ' ').trim();
        var cwErgNum = getErgNumber(cwRawDesc);
        var cwDesc = formatShipDesc(cwRawDesc);
        if (cwErgNum && cwDesc.indexOf('ERG') === -1) cwDesc += ', ERG # ' + cwErgNum;
        var cwDescLines = wrapDesc(cwDesc, 40, 40);
        for (var cdl = 0; cdl < cwDescLines.length && cdl < 3; cdl++) {
          placeAt(contRow + cdl + (contMap.wasteDesc.rowOffset || 0), contMap.wasteDesc.col, cwDescLines[cdl], pg);
        }
        placeAt(contRow + (contMap.wasteHm.rowOffset || 0), contMap.wasteHm.col, manifest['waste' + mLineNum + 'HM'], pg);
        placeAt(contRow + (contMap.wasteContainerNum.rowOffset || 0), contMap.wasteContainerNum.col, manifest['waste' + mLineNum + 'ContainerNum'], pg);
        placeAt(contRow + (contMap.wasteContainerType.rowOffset || 0), contMap.wasteContainerType.col, manifest['waste' + mLineNum + 'ContainerType'], pg);
        placeAt(contRow + (contMap.wasteQty.rowOffset || 0), contMap.wasteQty.col, manifest['waste' + mLineNum + 'Qty'], pg);
        placeAt(contRow + (contMap.wasteUom.rowOffset || 0), contMap.wasteUom.col, manifest['waste' + mLineNum + 'Unit'], pg);
        var cwCodes = parseWC((manifest['waste' + mLineNum + 'WasteCodes'] || '').trim());
        for (var cci = 0; cci < 6 && cci < cwCodes.length; cci++) {
          var cwRow2 = contRow + (cci >= 3 ? 1 : 0) + (contMap.wasteWc1.rowOffset || 0);
          var cwColOff = (cci % 3) * 5;
          placeAt(cwRow2, contMap.wasteWc1.col + cwColOff, cwCodes[cci], pg);
        }
      }
      // Box 14 - build from THIS page's waste lines only (not main page lines 1-4)
      var contParts14 = [];
      var contSh3 = manifest.specialHandling3 || '';
      for (var cp14 = 0; cp14 < linesOnThisPage; cp14++) {
        var cpLineNum = manifestLineStart + cp14;
        var cpPid = manifest['waste' + cpLineNum + 'ProfileId'] || '';
        var cpCleanPid = cpPid ? cpPid.split(/\s+/)[0] : '';
        var cpSize = manifest['waste' + cpLineNum + 'ContainerSize'] || '';
        var cpType = manifest['waste' + cpLineNum + 'ContainerType'] || '';
        var cpDesc = manifest['waste' + cpLineNum + 'Description'] || '';
        if (!cpDesc && !cpPid) continue;
        var cpEntry = '9b.' + cpLineNum + '= ';
        if (cpCleanPid) cpEntry += cpCleanPid;
        if (cpSize) cpEntry += ' ' + cpSize;
        if (cpType) cpEntry += ' ' + cpType;
        contParts14.push(cpEntry.trim());
      }
      var contAutoText = contParts14.join(', ');
      var cSh1 = '', cSh2 = '';
      if (contAutoText.length > 75) {
        var cCut = contAutoText.lastIndexOf(', ', 75);
        if (cCut <= 0) cCut = 75;
        cSh1 = contAutoText.substring(0, cCut);
        var cRest = contAutoText.substring(cCut).replace(/^,?\s*/, '');
        if (cRest.length > 75) {
          var cCut2 = cRest.lastIndexOf(', ', 75);
          if (cCut2 <= 0) cCut2 = 75;
          cSh2 = cRest.substring(0, cCut2);
          var cOverflow = cRest.substring(cCut2).replace(/^,?\s*/, '');
          if (cOverflow && !contSh3) contSh3 = cOverflow;
        } else {
          cSh2 = cRest;
        }
      } else {
        cSh1 = contAutoText;
      }
      placeAt(contMap.specialHandling.row, contMap.specialHandling.col, cSh1, pg);
      placeAt(contMap.specialHandling2.row, contMap.specialHandling2.col, cSh2, pg);
      placeAt(contMap.specialHandling3.row, contMap.specialHandling3.col, contSh3, pg);
      placeAt(contMap.contTransporterPrintName.row, contMap.contTransporterPrintName.col, manifest.contTransporterPrintName, pg);
      placeAt(contMap.contTransporterDate.row, contMap.contTransporterDate.col, manifest.contTransporterDate, pg);
      placeAt(contMap.contTransporter2PrintName.row, contMap.contTransporter2PrintName.col, manifest.contTransporter2PrintName, pg);
      placeAt(contMap.contTransporter2Date.row, contMap.contTransporter2Date.col, manifest.contTransporter2Date, pg);
      placeAt(contMap.contDiscrepancyInfo.row, contMap.contDiscrepancyInfo.col, manifest.contDiscrepancyInfo, pg);
      remainingLines -= linesOnThisPage;
      manifestLineStart += linesOnThisPage;
      contPageNum++;
    }
  }

  // === Build HTML with CSS absolute positioning ===
  // Printer: Epson LQ-590II at 15 CPI, 6 LPI
  // Column positions in RAW_MAP are on a 12-col-per-inch grid (form layout).
  // Font at 8pt Courier New ≈ 15 CPI to match printer character width.
  // Base offsets account for pre-printed form header area.
  // Fine-tune via query params: ?rowOffset=0.1&colOffset=-0.1
  var CPI = 12;  // column grid (form layout units, NOT printer CPI)
  var LPI = 6;   // lines per inch
  var BASE_TOP_OFFSET = 0.5;   // inches - shift down for form header (v45 value)
  var BASE_LEFT_OFFSET = 0.0;  // inches - left adjustment
  // Apply saved alignment shifts (colShift/rowShift from Alignment tab) + query param overrides
  var savedColShiftIn = colShift / CPI;  // convert column shift to inches
  var savedRowShiftIn = rowShift / LPI;  // convert row shift to inches
  // My Printer per-browser offsets are in character/row positions (same units as server alignment)
  // Must convert to inches by dividing by CPI/LPI, just like savedColShiftIn/savedRowShiftIn
  var myPrinterColIn = (parseFloat(req.query.colOffset) || 0) / CPI;
  var myPrinterRowIn = (parseFloat(req.query.rowOffset) || 0) / LPI;
  var colOffsetIn = BASE_LEFT_OFFSET + savedColShiftIn + myPrinterColIn;
  var rowOffsetIn = BASE_TOP_OFFSET + savedRowShiftIn + myPrinterRowIn;
  // Continuation page (22A) shifts - applied to page 2+
  var colShift22aVal = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
  var rowShift22aVal = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
  var contColExtra = (parseFloat(req.query.colOffset22a) || 0) || (parseFloat(req.query.colOffset) || 0);
  var contRowExtra = (parseFloat(req.query.rowOffset22a) || 0) || (parseFloat(req.query.rowOffset) || 0);
  var contColOffsetIn = BASE_LEFT_OFFSET + (colShift22aVal / CPI) + (contColExtra / CPI);
  var contRowOffsetIn = BASE_TOP_OFFSET + (rowShift22aVal / LPI) + (contRowExtra / LPI);

  var html = '<!DOCTYPE html><html><head><title>Print Manifest</title><style>';
  html += '@page { margin: 0; size: 8.5in 11in; }';
  html += '@media print { body { margin: 0; padding: 0; } .no-print { display: none !important; } }';
  html += 'body { margin: 0; padding: 0; }';
  html += '.page { position: relative; width: 8.5in; height: 11in; overflow: hidden; page-break-after: always; }';
  html += '.page:last-child { page-break-after: auto; }';
  html += '.field { position: absolute; font-family: "Courier New", Courier, monospace; font-size: 9pt; font-weight: bold; line-height: 1; white-space: pre; margin: 0; padding: 0; }';
  html += '.toolbar { padding: 10px; background: #f0f0f0; text-align: center; font-family: sans-serif; }';
  html += '.toolbar button { padding: 8px 20px; font-size: 16px; margin: 0 5px; cursor: pointer; }';
  html += '.toolbar .print-btn { background: #7c3aed; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar .close-btn { background: #6b7280; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar label { margin: 0 8px; font-size: 13px; }';
  html += '.toolbar input[type=number] { width: 60px; padding: 2px 4px; }';
  html += '</style></head><body>';

  // Toolbar (hidden when printing)
  html += '<div class="no-print toolbar">';
  html += '<button class="print-btn" onclick="window.print()">Print Manifest</button>';
  html += '<button class="close-btn" onclick="window.close()">Close</button>';
  html += '<span style="margin-left:20px;font-size:12px;color:#666">Select your Epson LQ-590II in the print dialog. Set margins to None.</span>';
  html += '</div>';

  // Group placements by page
  var maxPage = 1;
  for (var pi = 0; pi < placements.length; pi++) {
    if (placements[pi].page > maxPage) maxPage = placements[pi].page;
  }

  // Support ?page=N to print only a specific page
  var requestedPage = parseInt(req.query.page) || 0;

  for (var pg = 1; pg <= maxPage; pg++) {
    // Skip pages that weren't requested (if a specific page was requested)
    if (requestedPage > 0 && pg !== requestedPage) continue;
    html += '<div class="page">';
    // Use continuation shifts for page 2+, main form shifts for page 1
    var pgColOff = (pg >= 2) ? contColOffsetIn : colOffsetIn;
    var pgRowOff = (pg >= 2) ? contRowOffsetIn : rowOffsetIn;
    for (var fi = 0; fi < placements.length; fi++) {
      var p = placements[fi];
      if (p.page !== pg) continue;
      // Convert row/col to inches: col 1 = 0in from left, row 1 = 0in from top
      var leftIn = ((p.col - 1) / CPI) + pgColOff;
      var topIn = ((p.row - 1) / LPI) + pgRowOff;
      // Escape HTML
      var safeText = p.text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
      html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;">' + safeText + '</span>';
    }
    html += '</div>';
  }

  html += '</body></html>';
  res.type('html').send(html);
});

// === Non-Haz Manifest Print Endpoints ===
// Same form layout as hazardous, but uses non-haz alignment data

// Non-Haz ESC/P2 text print (same as /api/print/manifest/:id but with non-haz alignment)
app.get('/api/print/nonhaz/:id', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('Non-Haz ESC/P2 print: failed to re-read data:', e.message); }
  // Re-sync non-haz alignment variables from data
  customAlignmentNonhaz = data.customAlignmentNonhaz || null;
  savedDefaultsNonhaz = data.savedDefaultsNonhaz || null;
  // Use non-haz alignment shifts
  var nhColShift = (typeof data.colShiftNonhaz === 'number') ? data.colShiftNonhaz : 0;
  var nhRowShift = (typeof data.rowShiftNonhaz === 'number') ? data.rowShiftNonhaz : 0;
  // Add My Printer per-browser global shift from query params
  nhColShift += (parseFloat(req.query.colOffset) || 0);
  nhRowShift += (parseFloat(req.query.rowOffset) || 0);
  // Temporarily set global colShift/rowShift to non-haz values
  var origColShift = colShift;
  var origRowShift = rowShift;
  var origCustomAlignment = customAlignment;
  var origCustomAlignment22a = customAlignment22a;
  colShift = nhColShift;
  rowShift = nhRowShift;
  customAlignment = data.customAlignmentNonhaz || null;
  customAlignment22a = data.customAlignmentNonhaz22a || null;
  console.log('Non-Haz ESC/P2 Print: using colShift=' + nhColShift + ', rowShift=' + nhRowShift);

  var manifest = null;
  for (var i = 0; i < data.manifests.length; i++) {
    if (data.manifests[i].id === req.params.id) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) {
    colShift = origColShift; rowShift = origRowShift;
    customAlignment = origCustomAlignment; customAlignment22a = origCustomAlignment22a;
    return res.status(404).send('Manifest not found');
  }

  // Auto-file manifest as printed
  fileManifestAsPrinted(manifest.id);

  var MAP = getActiveMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(MAP, _fo);

  var CANVAS_ROWS = 66;
  function createCanvas() {
    var pageLines = [];
    for (var l = 0; l < CANVAS_ROWS; l++) {
      var row = '';
      for (var c = 0; c < 132; c++) { row += ' '; }
      pageLines.push(row);
    }
    return pageLines;
  }

  function placeText(pageLines, row, col, text) {
    if (!text) return;
    text = String(text);
    var actualRow = Math.round(row + rowShift);
    var actualCol = Math.round(col + colShift);
    if (actualRow < 0 || actualRow >= CANVAS_ROWS) return;
    if (actualCol < 0) actualCol = 0;
    var line = pageLines[actualRow];
    for (var ci = 0; ci < text.length; ci++) {
      var idx = actualCol + ci;
      if (idx >= 0 && idx < line.length) {
        line = line.substring(0, idx) + text[ci] + line.substring(idx + 1);
      }
    }
    pageLines[actualRow] = line;
  }

  function wrapDesc(text, maxFirst, maxCont) {
    if (!text) return [];
    var remaining = String(text);
    if (remaining.length <= maxFirst) return [remaining];
    var result = [];
    var cut = remaining.lastIndexOf(' ', maxFirst);
    if (cut <= 0) cut = maxFirst;
    result.push(remaining.substring(0, cut));
    remaining = remaining.substring(cut).replace(/^\s+/, '');
    while (remaining.length > 0) {
      if (remaining.length <= maxCont) { result.push(remaining); break; }
      cut = remaining.lastIndexOf(' ', maxCont);
      if (cut <= 0) cut = maxCont;
      result.push(remaining.substring(0, cut));
      remaining = remaining.substring(cut).replace(/^\s+/, '');
    }
    return result;
  }

  function parseWC(allCodes) {
    if (!allCodes) return [];
    var codeArr = allCodes.split(/[\s,]+/).filter(function(c) { return c.length > 0; });
    var needsSmart = false;
    for (var sc = 0; sc < codeArr.length; sc++) {
      if (codeArr[sc].length > 4) { needsSmart = true; break; }
    }
    if (needsSmart) {
      var smartCodes = [];
      var joined = allCodes.replace(/[\s,]+/g, '');
      var letterRe = /[A-Za-z]\d{3}/g;
      var lm;
      var positions = [];
      while ((lm = letterRe.exec(joined)) !== null) {
        positions.push({start: lm.index, end: lm.index + lm[0].length, code: lm[0]});
      }
      var lastEnd = 0;
      for (var pi = 0; pi < positions.length; pi++) {
        var gap = joined.substring(lastEnd, positions[pi].start);
        if (gap.length > 0) {
          var gapNums = gap.match(/\d{3}/g);
          if (gapNums) { for (var gi = 0; gi < gapNums.length; gi++) smartCodes.push(gapNums[gi]); }
        }
        smartCodes.push(positions[pi].code);
        lastEnd = positions[pi].end;
      }
      var trail = joined.substring(lastEnd);
      if (trail.length > 0) {
        var trailNums = trail.match(/\d{3}/g);
        if (trailNums) { for (var ti = 0; ti < trailNums.length; ti++) smartCodes.push(trailNums[ti]); }
      }
      if (smartCodes.length > 1) codeArr = smartCodes;
    }
    return codeArr;
  }

  var rawWLC = parseInt(manifest.wasteLineCount) || 4;
  var wasteLineCount = 0;
  for (var wlc = 1; wlc <= Math.max(rawWLC, 4); wlc++) {
    var wd = (manifest['waste' + wlc + 'Description'] || '').replace(/^RQ,?\s*/i, '').trim();
    var wco = (manifest['waste' + wlc + 'WasteCodes'] || '').trim();
    var wq = (manifest['waste' + wlc + 'Qty'] || '').trim();
    if (wd || wco || wq) wasteLineCount = wlc;
  }
  if (wasteLineCount < 4) wasteLineCount = 4;
  var totalPages = wasteLineCount <= 4 ? 1 : Math.ceil((wasteLineCount - 4) / CONT_MAX_WASTE_LINES) + 1;

  // Build page 1
  var page1 = createCanvas();
  placeText(page1, MAP.generatorEpaId.row, MAP.generatorEpaId.col, manifest.generatorEpaId);
  if (manifest.pageTotal) placeText(page1, MAP.totalPages.row, MAP.totalPages.col, manifest.pageTotal);
  // Box 4 - Manifest Tracking Number (non-haz numbers are assigned by us, so print them)
  if (manifest.manifestTrackingNum) placeText(page1, MAP.manifestTrackingNum.row, MAP.manifestTrackingNum.col, manifest.manifestTrackingNum);
  placeText(page1, MAP.emergencyPhone.row, MAP.emergencyPhone.col, manifest.emergencyPhone);
  placeText(page1, MAP.generatorName.row, MAP.generatorName.col, manifest.generatorName);
  placeText(page1, MAP.generatorPhone.row, MAP.generatorPhone.col, manifest.generatorPhone);
  placeText(page1, MAP.generatorMailAddr.row, MAP.generatorMailAddr.col, manifest.generatorAddress);
  placeText(page1, MAP.generatorMailCity.row, MAP.generatorMailCity.col, manifest.generatorCityStZip);
  placeText(page1, MAP.generatorSiteAddr.row, MAP.generatorSiteAddr.col, manifest.genSiteAddress);
  placeText(page1, MAP.generatorSiteCity.row, MAP.generatorSiteCity.col, manifest.genSiteCityStZip);
  placeText(page1, MAP.transporter1Name.row, MAP.transporter1Name.col, manifest.transporter1Name);
  placeText(page1, MAP.transporter1EpaId.row, MAP.transporter1EpaId.col, manifest.transporter1EpaId);
  placeText(page1, MAP.transporter2Name.row, MAP.transporter2Name.col, manifest.transporter2Name);
  placeText(page1, MAP.transporter2EpaId.row, MAP.transporter2EpaId.col, manifest.transporter2EpaId);
  placeText(page1, MAP.facilityName.row, MAP.facilityName.col, manifest.facilityName);
  placeText(page1, MAP.facilityEpaId.row, MAP.facilityEpaId.col, manifest.facilityEpaId);
  placeText(page1, MAP.facilityAddress.row, MAP.facilityAddress.col, manifest.facilityAddress);
  placeText(page1, MAP.facilityPhone.row, MAP.facilityPhone.col, manifest.facilityPhone);
  placeText(page1, MAP.facilityCity.row, MAP.facilityCity.col, manifest.facilityCityStZip);

  // ERG lookup
  var ERG_LOOKUP_NH = {
    '1005': '125', '1017': '124', '1049': '115', '1072': '122', '1075': '115',
    '1090': '127', '1170': '127', '1202': '128', '1203': '128', '1219': '129',
    '1230': '131', '1263': '128', '1268': '128', '1270': '128', '1381': '136',
    '1402': '138', '1547': '153', '1593': '160', '1760': '154', '1789': '157',
    '1805': '154', '1824': '154', '1830': '137', '1831': '137', '1863': '128',
    '1950': '126', '1978': '115', '1992': '131', '1993': '128', '1999': '130',
    '2014': '140', '2031': '157', '2078': '156', '2312': '153', '2672': '154',
    '2794': '154', '2795': '154', '2809': '172', '2810': '153', '2920': '132',
    '2924': '132', '3077': '171', '3082': '171', '3175': '133', '3257': '171',
    '3258': '171', '3264': '154', '3266': '154', '3291': '158', '3334': '171',
    '3335': '171'
  };

  function getErgNumberNH(text) {
    if (!text) return '';
    if (/non[\s\-]*rcra/i.test(text)) return '171';
    var match = text.match(/(?:UN|NA)\s*(\d{4})/i);
    if (match && ERG_LOOKUP_NH[match[1]]) return ERG_LOOKUP_NH[match[1]];
    var bareMatch = text.match(/\b(\d{4})\b/g);
    if (bareMatch) {
      for (var bi = 0; bi < bareMatch.length; bi++) {
        if (ERG_LOOKUP_NH[bareMatch[bi]]) return ERG_LOOKUP_NH[bareMatch[bi]];
      }
    }
    return '';
  }

  function formatShipDescNH(text) {
    if (!text) return '';
    var result = text.replace(/\s+/g, ' ').trim();
    result = result.replace(/\s*,\s*/g, ', ');
    result = result.toLowerCase().replace(/\b\w/g, function(c) { return c.toUpperCase(); });
    result = result.replace(/N\.O\.S\./gi, 'n.o.s.');
    result = result.replace(/\bNos\b/gi, 'n.o.s.');
    result = result.replace(/\bPg\b/g, 'PG');
    result = result.replace(/\bIii\b/g, 'III');
    result = result.replace(/\bIi\b/g, 'II');
    result = result.replace(/\bUn(\d)/g, 'UN$1');
    result = result.replace(/\bNa(\d)/g, 'NA$1');
    result = result.replace(/\bRq,/g, 'RQ,');
    result = result.replace(/\bRq\b/g, 'RQ');
    result = result.replace(/\bRcra\b/g, 'RCRA');
    result = result.replace(/\bErg\b/g, 'ERG');
    return result;
  }

  // Waste lines 1-4
  var maxOnPage1 = Math.min(wasteLineCount, 4);
  for (var w = 1; w <= maxOnPage1; w++) {
    var hmKey = 'waste' + w + 'hm';
    var descKey = 'waste' + w + 'desc';
    placeText(page1, MAP[hmKey].row, MAP[hmKey].col, manifest['waste' + w + 'HM']);
    var rawDesc = (manifest['waste' + w + 'Description'] || '').replace(/\s+/g, ' ').trim();
    var ergNum = getErgNumberNH(rawDesc);
    var descText = formatShipDescNH(rawDesc);
    if (ergNum && descText.indexOf('ERG') === -1) descText += ', ERG # ' + ergNum;
    var descMaxWidth = MAP['waste' + w + 'containerNum'].col - MAP[descKey].col - 1;
    var descLines = wrapDesc(descText, descMaxWidth, descMaxWidth);
    for (var dl = 0; dl < descLines.length && dl < 3; dl++) {
      placeText(page1, MAP[descKey].row + dl, MAP[descKey].col, descLines[dl]);
    }
    placeText(page1, MAP['waste' + w + 'containerNum'].row, MAP['waste' + w + 'containerNum'].col, manifest['waste' + w + 'ContainerNum']);
    placeText(page1, MAP['waste' + w + 'containerNum'].row, MAP['waste' + w + 'container'].col, manifest['waste' + w + 'ContainerType']);
    placeText(page1, MAP['waste' + w + 'qty'].row, MAP['waste' + w + 'qty'].col, manifest['waste' + w + 'Qty']);
    placeText(page1, MAP['waste' + w + 'uom'].row, MAP['waste' + w + 'uom'].col, manifest['waste' + w + 'Unit']);
    var wcKey = 'waste' + w + 'wc';
    var codes = parseWC((manifest['waste' + w + 'WasteCodes'] || '').trim());
    for (var ci = 0; ci < 6 && ci < codes.length; ci++) {
      var wcField = wcKey + (ci + 1);
      if (MAP[wcField]) placeText(page1, MAP[wcField].row, MAP[wcField].col, codes[ci]);
    }
  }

  // Box 14 - Use user-entered text if present, otherwise auto-generate from waste lines
  var sh3nh = manifest.specialHandling3 || '';
  var sh1nh = '';
  var sh2nh = '';
  if (manifest.specialHandling && manifest.specialHandling.trim()) {
    sh1nh = manifest.specialHandling;
    sh2nh = manifest.specialHandling2 || '';
  } else {
    var parts14nh = [];
    var box14maxNh = Math.min(wasteLineCount, 4);
    for (var b14 = 1; b14 <= box14maxNh; b14++) {
      var pid14 = manifest['waste' + b14 + 'ProfileId'] || '';
      var csize14 = manifest['waste' + b14 + 'ContainerSize'] || '';
      var ctype14 = manifest['waste' + b14 + 'ContainerType'] || '';
      var desc14 = manifest['waste' + b14 + 'Description'] || '';
      if (!desc14 && !pid14) continue;
      var label14 = '9b.' + b14 + '= ';
      var cleanPid = pid14 ? pid14.split(/\s+/)[0] : '';
      if (cleanPid) label14 += cleanPid;
      if (csize14) label14 += ' ' + csize14;
      if (ctype14) label14 += ' ' + ctype14;
      parts14nh.push(label14.trim());
    }
    var autoTextNh = parts14nh.join(', ');
    if (autoTextNh.length > 75) {
      var cut14 = autoTextNh.lastIndexOf(', ', 75);
      if (cut14 <= 0) cut14 = 75;
      sh1nh = autoTextNh.substring(0, cut14);
      var rest14 = autoTextNh.substring(cut14).replace(/^,?\s*/, '');
      if (rest14.length > 75) {
        var cut14b = rest14.lastIndexOf(', ', 75);
        if (cut14b <= 0) cut14b = 75;
        sh2nh = rest14.substring(0, cut14b);
        var overflow14 = rest14.substring(cut14b).replace(/^,?\s*/, '');
        if (overflow14 && !sh3nh) sh3nh = overflow14;
      } else {
        sh2nh = rest14;
      }
    } else {
      sh1nh = autoTextNh;
    }
  }
  placeText(page1, MAP.specialHandling.row, MAP.specialHandling.col, sh1nh);
  placeText(page1, MAP.specialHandling2.row, MAP.specialHandling2.col, sh2nh);
  placeText(page1, MAP.specialHandling3.row, MAP.specialHandling3.col, sh3nh);
  placeText(page1, MAP.generatorCertName.row, MAP.generatorCertName.col, manifest.generatorPrintName);

  var pages = [page1];

  // Continuation pages
  if (wasteLineCount > 4) {
    var savedMainColShiftNh = colShift;
    var savedMainRowShiftNh = rowShift;
    colShift = (typeof data.colShift22a === 'number') ? data.colShift22a : 0;
    rowShift = (typeof data.rowShift22a === 'number') ? data.rowShift22a : 0;
    // Add My Printer per-browser global shift for 22A
    colShift += (parseFloat(req.query.colOffset22a) || 0);
    rowShift += (parseFloat(req.query.rowOffset22a) || 0);
    var contMap22a = getActiveForm22aMap();
    var _fo22a = parseFieldOffsets22a(req);
    applyFieldOffsets22a(contMap22a, _fo22a);
    var remainingLines = wasteLineCount - 4;
    var manifestLineStart = 5;
    while (remainingLines > 0) {
      var linesOnPage = Math.min(remainingLines, CONT_MAX_WASTE_LINES);
      var contPage = createCanvas();
      placeText(contPage, contMap22a.generatorEpaId.row, contMap22a.generatorEpaId.col, manifest.generatorEpaId);
      placeText(contPage, contMap22a.totalPages.row, contMap22a.totalPages.col, String(totalPages));
      placeText(contPage, contMap22a.manifestTrackingNum.row, contMap22a.manifestTrackingNum.col, manifest.manifestTrackingNum);
      placeText(contPage, contMap22a.generatorName.row, contMap22a.generatorName.col, manifest.generatorName);
      placeText(contPage, contMap22a.contTransporterName.row, contMap22a.contTransporterName.col, manifest.contTransporterName);
      placeText(contPage, contMap22a.contTransporterEpaId.row, contMap22a.contTransporterEpaId.col, manifest.contTransporterEpaId);
      placeText(contPage, contMap22a.contTransporter2Name.row, contMap22a.contTransporter2Name.col, manifest.contTransporter2Name);
      placeText(contPage, contMap22a.contTransporter2EpaId.row, contMap22a.contTransporter2EpaId.col, manifest.contTransporter2EpaId);
      for (var cw = 0; cw < linesOnPage; cw++) {
        var mLineNum = manifestLineStart + cw;
        var contRow = CONT_WASTE_START_ROW + (cw * CONT_WASTE_ROW_SPACING);
        var cwRawDesc = (manifest['waste' + mLineNum + 'Description'] || '').replace(/\s+/g, ' ').trim();
        var cwErgNum = getErgNumberNH(cwRawDesc);
        var cwDesc = formatShipDescNH(cwRawDesc);
        if (cwErgNum && cwDesc.indexOf('ERG') === -1) cwDesc += ', ERG # ' + cwErgNum;
        var cwDescLines = wrapDesc(cwDesc, 40, 40);
        for (var cdl = 0; cdl < cwDescLines.length && cdl < 3; cdl++) {
          placeText(contPage, contRow + cdl, contMap22a.wasteDesc.col, cwDescLines[cdl]);
        }
        placeText(contPage, contRow, contMap22a.wasteHm.col, manifest['waste' + mLineNum + 'HM']);
        placeText(contPage, contRow, contMap22a.wasteContainerNum.col, manifest['waste' + mLineNum + 'ContainerNum']);
        placeText(contPage, contRow, contMap22a.wasteContainerType.col, manifest['waste' + mLineNum + 'ContainerType']);
        placeText(contPage, contRow, contMap22a.wasteQty.col, manifest['waste' + mLineNum + 'Qty']);
        placeText(contPage, contRow, contMap22a.wasteUom.col, manifest['waste' + mLineNum + 'Unit']);
        var cwCodes = parseWC((manifest['waste' + mLineNum + 'WasteCodes'] || '').trim());
        for (var cci = 0; cci < 6 && cci < cwCodes.length; cci++) {
          var cwRow2 = contRow + (cci >= 3 ? 1 : 0);
          var cwColOff = (cci % 3) * 5;
          placeText(contPage, cwRow2, contMap22a.wasteWc1.col + cwColOff, cwCodes[cci]);
        }
      }
      // Box 14 for continuation
      var contParts = [];
      for (var cp14 = 0; cp14 < linesOnPage; cp14++) {
        var cpLineNum = manifestLineStart + cp14;
        var cpPid = manifest['waste' + cpLineNum + 'ProfileId'] || '';
        var cpCleanPid = cpPid ? cpPid.split(/\s+/)[0] : '';
        var cpSize = manifest['waste' + cpLineNum + 'ContainerSize'] || '';
        var cpType = manifest['waste' + cpLineNum + 'ContainerType'] || '';
        var cpDesc = manifest['waste' + cpLineNum + 'Description'] || '';
        if (!cpDesc && !cpPid) continue;
        var cpEntry = '9b.' + cpLineNum + '= ';
        if (cpCleanPid) cpEntry += cpCleanPid;
        if (cpSize) cpEntry += ' ' + cpSize;
        if (cpType) cpEntry += ' ' + cpType;
        contParts.push(cpEntry.trim());
      }
      var cAutoText = contParts.join(', ');
      if (cAutoText.length <= 75) {
        placeText(contPage, contMap22a.specialHandling.row, contMap22a.specialHandling.col, cAutoText);
      } else {
        var cCut = cAutoText.lastIndexOf(', ', 75);
        if (cCut <= 0) cCut = 75;
        placeText(contPage, contMap22a.specialHandling.row, contMap22a.specialHandling.col, cAutoText.substring(0, cCut));
        var cRest = cAutoText.substring(cCut).replace(/^,?\s*/, '');
        if (contMap22a.specialHandling2) placeText(contPage, contMap22a.specialHandling2.row, contMap22a.specialHandling2.col, cRest.substring(0, 75));
      }
      placeText(contPage, contMap22a.contTransporterPrintName.row, contMap22a.contTransporterPrintName.col, manifest.contTransporterPrintName);
      placeText(contPage, contMap22a.contTransporterDate.row, contMap22a.contTransporterDate.col, manifest.contTransporterDate);
      placeText(contPage, contMap22a.contTransporter2PrintName.row, contMap22a.contTransporter2PrintName.col, manifest.contTransporter2PrintName);
      placeText(contPage, contMap22a.contTransporter2Date.row, contMap22a.contTransporter2Date.col, manifest.contTransporter2Date);
      placeText(contPage, contMap22a.contDiscrepancyInfo.row, contMap22a.contDiscrepancyInfo.col, manifest.contDiscrepancyInfo);
      pages.push(contPage);
      remainingLines -= linesOnPage;
      manifestLineStart += linesOnPage;
    }
    colShift = savedMainColShiftNh;
    rowShift = savedMainRowShiftNh;
  }

  // Build output text
  var output = '';
  for (var pg = 0; pg < pages.length; pg++) {
    if (pg > 0) output += '\f';
    for (var rl = 0; rl < pages[pg].length; rl++) {
      output += pages[pg][rl].replace(/\s+$/, '') + '\n';
    }
  }

  // Restore original alignment
  colShift = origColShift;
  rowShift = origRowShift;
  customAlignment = origCustomAlignment;
  customAlignment22a = origCustomAlignment22a;

  // Wrap in HTML with bold pre for darker printing
  var htmlOutput = '<!DOCTYPE html><html><head><title>Print Non-Haz Manifest</title><style>';
  htmlOutput += '@media print { @page { margin: 0; } body { margin: 0; } .print-btn { display: none; } }';
  htmlOutput += 'body { margin: 0; padding: 0; }';
  htmlOutput += 'pre { font-family: "Courier New", Courier, monospace; font-size: 10pt; font-weight: bold; margin: 0; padding: 0; line-height: 1; }';
  htmlOutput += '.print-btn { position: fixed; top: 10px; right: 10px; padding: 10px 24px; background: #2563eb; color: #fff; border: none; border-radius: 6px; font-size: 14px; font-weight: 600; cursor: pointer; z-index: 9999; box-shadow: 0 2px 8px rgba(0,0,0,0.2); }';
  htmlOutput += '.print-btn:hover { background: #1d4ed8; }';
  htmlOutput += '</style></head><body>';
  htmlOutput += '<button class="print-btn" onclick="window.print()">Print Manifest</button>';
  htmlOutput += '<pre>' + output.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;') + '</pre>';
  htmlOutput += '<script>setTimeout(function(){ window.print(); }, 500);</script></body></html>';
  res.type('text/html').send(htmlOutput);
});

// Non-Haz HTML CSS-positioned print (same as /api/print/direct/:id but with non-haz alignment)
app.get('/api/print/nonhaz-direct/:id', function(req, res) {
  // Re-load data from disk to ensure we have the latest
  try {
    var freshData = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    Object.keys(freshData).forEach(function(k) { data[k] = freshData[k]; });
  } catch(e) { console.error('Non-Haz Direct print: failed to re-read data:', e.message); }
  // Re-sync non-haz alignment variables from data
  customAlignmentNonhaz = data.customAlignmentNonhaz || null;
  savedDefaultsNonhaz = data.savedDefaultsNonhaz || null;
  // Use non-haz alignment shifts
  var nhColShift = (typeof data.colShiftNonhaz === 'number') ? data.colShiftNonhaz : 0;
  var nhRowShift = (typeof data.rowShiftNonhaz === 'number') ? data.rowShiftNonhaz : 0;
  var nhMyPrinterCol = parseFloat(req.query.colOffset) || 0;
  var nhMyPrinterRow = parseFloat(req.query.rowOffset) || 0;
  console.log('Non-Haz Direct Print: using colShift=' + nhColShift + ', rowShift=' + nhRowShift + ', myPrinterCol=' + nhMyPrinterCol + ', myPrinterRow=' + nhMyPrinterRow + ', hasCustomAlignment=' + !!customAlignmentNonhaz);

  var manifest = null;
  for (var i = 0; i < data.manifests.length; i++) {
    if (data.manifests[i].id === req.params.id) { manifest = data.manifests[i]; break; }
  }
  if (!manifest) return res.status(404).send('Manifest not found');

  // Auto-file manifest as printed
  fileManifestAsPrinted(manifest.id);

  // Use non-haz raw map (same positions as haz, but separate alignment)
  var nhCustomAlignmentRaw = data.customAlignmentNonhaz || null;
  var M = getActiveNonhazRawMap();
  var _fo = parseFieldOffsets(req);
  applyFieldOffsets(M, _fo);

  var placements = [];
  function placeAt(row, col, text, pg) {
    if (!text) return;
    placements.push({ row: row, col: col, text: String(text), page: pg || 1 });
  }

  function wrapDesc(text, maxFirst, maxCont) {
    if (!text) return [];
    var remaining = String(text);
    if (remaining.length <= maxFirst) return [remaining];
    var result = [];
    var cut = remaining.lastIndexOf(' ', maxFirst);
    if (cut <= 0) cut = maxFirst;
    result.push(remaining.substring(0, cut));
    remaining = remaining.substring(cut).replace(/^\s+/, '');
    while (remaining.length > 0) {
      if (remaining.length <= maxCont) { result.push(remaining); break; }
      cut = remaining.lastIndexOf(' ', maxCont);
      if (cut <= 0) cut = maxCont;
      result.push(remaining.substring(0, cut));
      remaining = remaining.substring(cut).replace(/^\s+/, '');
    }
    return result;
  }

  function parseWC(allCodes) {
    if (!allCodes) return [];
    var codeArr = allCodes.split(/[\s,]+/).filter(function(c) { return c.length > 0; });
    var needsSmart = false;
    for (var sc = 0; sc < codeArr.length; sc++) {
      if (codeArr[sc].length > 4) { needsSmart = true; break; }
    }
    if (needsSmart) {
      var smartCodes = [];
      var joined = allCodes.replace(/[\s,]+/g, '');
      var letterRe = /[A-Za-z]\d{3}/g;
      var lm;
      var positions = [];
      while ((lm = letterRe.exec(joined)) !== null) {
        positions.push({start: lm.index, end: lm.index + lm[0].length, code: lm[0]});
      }
      var lastEnd = 0;
      for (var pi = 0; pi < positions.length; pi++) {
        var gap = joined.substring(lastEnd, positions[pi].start);
        if (gap.length > 0) {
          var gapNums = gap.match(/\d{3}/g);
          if (gapNums) { for (var gi = 0; gi < gapNums.length; gi++) smartCodes.push(gapNums[gi]); }
        }
        smartCodes.push(positions[pi].code);
        lastEnd = positions[pi].end;
      }
      var trail = joined.substring(lastEnd);
      if (trail.length > 0) {
        var trailNums = trail.match(/\d{3}/g);
        if (trailNums) { for (var ti = 0; ti < trailNums.length; ti++) smartCodes.push(trailNums[ti]); }
      }
      if (smartCodes.length > 1) codeArr = smartCodes;
    }
    return codeArr;
  }

  var rawWLC = parseInt(manifest.wasteLineCount) || 4;
  var wasteLineCount = 0;
  for (var wlc = 1; wlc <= Math.max(rawWLC, 4); wlc++) {
    var wd = (manifest['waste' + wlc + 'Description'] || '').replace(/^RQ,?\s*/i, '').trim();
    var wco = (manifest['waste' + wlc + 'WasteCodes'] || '').trim();
    var wq = (manifest['waste' + wlc + 'Qty'] || '').trim();
    if (wd || wco || wq) wasteLineCount = wlc;
  }
  if (wasteLineCount < 4) wasteLineCount = 4;
  var totalPages = wasteLineCount <= 4 ? 1 : Math.ceil((wasteLineCount - 4) / CONT_MAX_WASTE_LINES) + 1;

  // Page 1 fields
  placeAt(M.generatorEpaId.row, M.generatorEpaId.col, manifest.generatorEpaId);
  if (manifest.pageTotal) placeAt(M.totalPages.row, M.totalPages.col, manifest.pageTotal);
  // Box 4 - Manifest Tracking Number (non-haz numbers are assigned by us, so print them)
  if (manifest.manifestTrackingNum) placeAt(M.manifestTrackingNum.row, M.manifestTrackingNum.col, manifest.manifestTrackingNum);
  placeAt(M.emergencyPhone.row, M.emergencyPhone.col, manifest.emergencyPhone);
  placeAt(M.generatorName.row, M.generatorName.col, manifest.generatorName);
  placeAt(M.generatorPhone.row, M.generatorPhone.col, manifest.generatorPhone);
  placeAt(M.generatorMailAddr.row, M.generatorMailAddr.col, manifest.generatorAddress);
  placeAt(M.generatorMailCity.row, M.generatorMailCity.col, manifest.generatorCityStZip);
  placeAt(M.generatorSiteAddr.row, M.generatorSiteAddr.col, manifest.genSiteAddress);
  placeAt(M.generatorSiteCity.row, M.generatorSiteCity.col, manifest.genSiteCityStZip);
  placeAt(M.transporter1Name.row, M.transporter1Name.col, manifest.transporter1Name);
  placeAt(M.transporter1EpaId.row, M.transporter1EpaId.col, manifest.transporter1EpaId);
  placeAt(M.transporter2Name.row, M.transporter2Name.col, manifest.transporter2Name);
  placeAt(M.transporter2EpaId.row, M.transporter2EpaId.col, manifest.transporter2EpaId);
  placeAt(M.facilityName.row, M.facilityName.col, manifest.facilityName);
  placeAt(M.facilityEpaId.row, M.facilityEpaId.col, manifest.facilityEpaId);
  placeAt(M.facilityAddress.row, M.facilityAddress.col, manifest.facilityAddress);
  placeAt(M.facilityPhone.row, M.facilityPhone.col, manifest.facilityPhone);
  placeAt(M.facilityCity.row, M.facilityCity.col, manifest.facilityCityStZip);

  // ERG lookup
  var ERG_LOOKUP_NH2 = {
    '1005': '125', '1017': '124', '1049': '115', '1072': '122', '1075': '115',
    '1090': '127', '1170': '127', '1202': '128', '1203': '128', '1219': '129',
    '1230': '131', '1263': '128', '1268': '128', '1270': '128', '1381': '136',
    '1402': '138', '1547': '153', '1593': '160', '1760': '154', '1789': '157',
    '1805': '154', '1824': '154', '1830': '137', '1831': '137', '1863': '128',
    '1950': '126', '1978': '115', '1992': '131', '1993': '128', '1999': '130',
    '2014': '140', '2031': '157', '2078': '156', '2312': '153', '2672': '154',
    '2794': '154', '2795': '154', '2809': '172', '2810': '153', '2920': '132',
    '2924': '132', '3077': '171', '3082': '171', '3175': '133', '3257': '171',
    '3258': '171', '3264': '154', '3266': '154', '3291': '158', '3334': '171',
    '3335': '171'
  };

  function getErgNumberNH2(text) {
    if (!text) return '';
    if (/non[\s\-]*rcra/i.test(text)) return '171';
    var match = text.match(/(?:UN|NA)\s*(\d{4})/i);
    if (match && ERG_LOOKUP_NH2[match[1]]) return ERG_LOOKUP_NH2[match[1]];
    var bareMatch = text.match(/\b(\d{4})\b/g);
    if (bareMatch) {
      for (var bi = 0; bi < bareMatch.length; bi++) {
        if (ERG_LOOKUP_NH2[bareMatch[bi]]) return ERG_LOOKUP_NH2[bareMatch[bi]];
      }
    }
    return '';
  }

  function formatShipDescNH2(text) {
    if (!text) return '';
    var result = text.replace(/\s+/g, ' ').trim();
    result = result.replace(/\s*,\s*/g, ', ');
    result = result.toLowerCase().replace(/\b\w/g, function(c) { return c.toUpperCase(); });
    result = result.replace(/N\.O\.S\./gi, 'n.o.s.');
    result = result.replace(/\bNos\b/gi, 'n.o.s.');
    result = result.replace(/\bPg\b/g, 'PG');
    result = result.replace(/\bIii\b/g, 'III');
    result = result.replace(/\bIi\b/g, 'II');
    result = result.replace(/\bUn(\d)/g, 'UN$1');
    result = result.replace(/\bNa(\d)/g, 'NA$1');
    result = result.replace(/\bRq,/g, 'RQ,');
    result = result.replace(/\bRq\b/g, 'RQ');
    result = result.replace(/\bRcra\b/g, 'RCRA');
    result = result.replace(/\bErg\b/g, 'ERG');
    return result;
  }

  // Waste Lines 1-4
  var maxOnPage1 = Math.min(wasteLineCount, 4);
  for (var w = 1; w <= maxOnPage1; w++) {
    var hmKey = 'waste' + w + 'hm';
    var descKey = 'waste' + w + 'desc';
    var baseRow = M[hmKey].row;
    placeAt(M[hmKey].row, M[hmKey].col, manifest['waste' + w + 'HM']);
    var rawDesc = (manifest['waste' + w + 'Description'] || '').replace(/\s+/g, ' ').trim();
    var ergNum = getErgNumberNH2(rawDesc);
    var descText = formatShipDescNH2(rawDesc);
    if (ergNum && descText.indexOf('ERG') === -1) descText += ', ERG # ' + ergNum;
    var descMaxWidth = M['waste' + w + 'containerNum'].col - M[descKey].col - 1;
    var descLines = wrapDesc(descText, descMaxWidth, descMaxWidth);
    for (var dl = 0; dl < descLines.length && dl < 3; dl++) {
      placeAt(M[descKey].row + dl, M[descKey].col, descLines[dl]);
    }
    placeAt(M['waste' + w + 'containerNum'].row, M['waste' + w + 'containerNum'].col, manifest['waste' + w + 'ContainerNum']);
    placeAt(M['waste' + w + 'containerNum'].row, M['waste' + w + 'container'].col, manifest['waste' + w + 'ContainerType']);
    placeAt(M['waste' + w + 'qty'].row, M['waste' + w + 'qty'].col, manifest['waste' + w + 'Qty']);
    placeAt(M['waste' + w + 'uom'].row, M['waste' + w + 'uom'].col, manifest['waste' + w + 'Unit']);
    var wcKey = 'waste' + w + 'wc';
    var codes = parseWC((manifest['waste' + w + 'WasteCodes'] || '').trim());
    for (var ci = 0; ci < 6 && ci < codes.length; ci++) {
      var wcField = wcKey + (ci + 1);
      if (M[wcField]) placeAt(M[wcField].row, M[wcField].col, codes[ci]);
    }
  }

  // Box 14 - Use user-entered text if present, otherwise auto-generate from waste lines
  var sh3nh2 = manifest.specialHandling3 || '';
  var sh1nh2 = '';
  var sh2nh2 = '';
  if (manifest.specialHandling && manifest.specialHandling.trim()) {
    sh1nh2 = manifest.specialHandling;
    sh2nh2 = manifest.specialHandling2 || '';
  } else {
    var parts14nh2 = [];
    var box14maxNh2 = Math.min(wasteLineCount, 4);
    for (var b14 = 1; b14 <= box14maxNh2; b14++) {
      var pid14 = manifest['waste' + b14 + 'ProfileId'] || '';
      var csize14 = manifest['waste' + b14 + 'ContainerSize'] || '';
      var ctype14 = manifest['waste' + b14 + 'ContainerType'] || '';
      var desc14 = manifest['waste' + b14 + 'Description'] || '';
      if (!desc14 && !pid14) continue;
      var label14 = '9b.' + b14 + '= ';
      var cleanPid = pid14 ? pid14.split(/\s+/)[0] : '';
      if (cleanPid) label14 += cleanPid;
      if (csize14) label14 += ' ' + csize14;
      if (ctype14) label14 += ' ' + ctype14;
      parts14nh2.push(label14.trim());
    }
    var autoTextNh2 = parts14nh2.join(', ');
    if (autoTextNh2.length > 75) {
      var cut14 = autoTextNh2.lastIndexOf(', ', 75);
      if (cut14 <= 0) cut14 = 75;
      sh1nh2 = autoTextNh2.substring(0, cut14);
      var rest14 = autoTextNh2.substring(cut14).replace(/^,?\s*/, '');
      if (rest14.length > 75) {
        var cut14b = rest14.lastIndexOf(', ', 75);
        if (cut14b <= 0) cut14b = 75;
        sh2nh2 = rest14.substring(0, cut14b);
        var overflow14 = rest14.substring(cut14b).replace(/^,?\s*/, '');
        if (overflow14 && !sh3nh2) sh3nh2 = overflow14;
      } else {
        sh2nh2 = rest14;
      }
    } else {
      sh1nh2 = autoTextNh2;
    }
  }
  placeAt(M.specialHandling.row, M.specialHandling.col, sh1nh2);
  placeAt(M.specialHandling2.row, M.specialHandling2.col, sh2nh2);
  placeAt(M.specialHandling3.row, M.specialHandling3.col, sh3nh2);
  placeAt(M.generatorCertName.row, M.generatorCertName.col, manifest.generatorPrintName);

  // Continuation Pages
  if (wasteLineCount > 4) {
    var contMap = getActiveNonhazRaw22aMap();
    var _fo22a = parseFieldOffsets22a(req);
    applyFieldOffsets22a(contMap, _fo22a);
    var remainingLines = wasteLineCount - 4;
    var contPageNum = 2;
    var manifestLineStart = 5;
    var contPageCount = Math.ceil(remainingLines / CONT_MAX_WASTE_LINES);
    for (var cpIdx = 0; cpIdx < contPageCount; cpIdx++) {
      var pg = cpIdx + 2;
      var linesOnThisPage = Math.min(remainingLines, CONT_MAX_WASTE_LINES);
      placeAt(contMap.generatorEpaId.row, contMap.generatorEpaId.col, manifest.generatorEpaId, pg);
      placeAt(contMap.totalPages.row, contMap.totalPages.col, String(totalPages), pg);
      placeAt(contMap.manifestTrackingNum.row, contMap.manifestTrackingNum.col, manifest.manifestTrackingNum, pg);
      placeAt(contMap.generatorName.row, contMap.generatorName.col, manifest.generatorName, pg);
      placeAt(contMap.contTransporterName.row, contMap.contTransporterName.col, manifest.contTransporterName, pg);
      placeAt(contMap.contTransporterEpaId.row, contMap.contTransporterEpaId.col, manifest.contTransporterEpaId, pg);
      placeAt(contMap.contTransporter2Name.row, contMap.contTransporter2Name.col, manifest.contTransporter2Name, pg);
      placeAt(contMap.contTransporter2EpaId.row, contMap.contTransporter2EpaId.col, manifest.contTransporter2EpaId, pg);
      for (var cw = 0; cw < linesOnThisPage; cw++) {
        var mLineNum = manifestLineStart + cw;
        var contRow = CONT_WASTE_START_ROW + (cw * CONT_WASTE_ROW_SPACING);
        var cwRawDesc = (manifest['waste' + mLineNum + 'Description'] || '').replace(/\s+/g, ' ').trim();
        var cwErgNum = getErgNumberNH2(cwRawDesc);
        var cwDesc = formatShipDescNH2(cwRawDesc);
        if (cwErgNum && cwDesc.indexOf('ERG') === -1) cwDesc += ', ERG # ' + cwErgNum;
        var cwDescLines = wrapDesc(cwDesc, 40, 40);
        for (var cdl = 0; cdl < cwDescLines.length && cdl < 3; cdl++) {
          placeAt(contRow + cdl + (contMap.wasteDesc.rowOffset || 0), contMap.wasteDesc.col, cwDescLines[cdl], pg);
        }
        placeAt(contRow + (contMap.wasteHm.rowOffset || 0), contMap.wasteHm.col, manifest['waste' + mLineNum + 'HM'], pg);
        placeAt(contRow + (contMap.wasteContainerNum.rowOffset || 0), contMap.wasteContainerNum.col, manifest['waste' + mLineNum + 'ContainerNum'], pg);
        placeAt(contRow + (contMap.wasteContainerType.rowOffset || 0), contMap.wasteContainerType.col, manifest['waste' + mLineNum + 'ContainerType'], pg);
        placeAt(contRow + (contMap.wasteQty.rowOffset || 0), contMap.wasteQty.col, manifest['waste' + mLineNum + 'Qty'], pg);
        placeAt(contRow + (contMap.wasteUom.rowOffset || 0), contMap.wasteUom.col, manifest['waste' + mLineNum + 'Unit'], pg);
        var cwCodes = parseWC((manifest['waste' + mLineNum + 'WasteCodes'] || '').trim());
        for (var cci = 0; cci < 6 && cci < cwCodes.length; cci++) {
          var cwRow2 = contRow + (cci >= 3 ? 1 : 0) + (contMap.wasteWc1.rowOffset || 0);
          var cwColOff = (cci % 3) * 5;
          placeAt(cwRow2, contMap.wasteWc1.col + cwColOff, cwCodes[cci], pg);
        }
      }
      // Box 14 continuation
      var contParts14 = [];
      var contSh3 = manifest.specialHandling3 || '';
      for (var cp14 = 0; cp14 < linesOnThisPage; cp14++) {
        var cpLineNum = manifestLineStart + cp14;
        var cpPid = manifest['waste' + cpLineNum + 'ProfileId'] || '';
        var cpCleanPid = cpPid ? cpPid.split(/\s+/)[0] : '';
        var cpSize = manifest['waste' + cpLineNum + 'ContainerSize'] || '';
        var cpType = manifest['waste' + cpLineNum + 'ContainerType'] || '';
        var cpDesc = manifest['waste' + cpLineNum + 'Description'] || '';
        if (!cpDesc && !cpPid) continue;
        var cpEntry = '9b.' + cpLineNum + '= ';
        if (cpCleanPid) cpEntry += cpCleanPid;
        if (cpSize) cpEntry += ' ' + cpSize;
        if (cpType) cpEntry += ' ' + cpType;
        contParts14.push(cpEntry.trim());
      }
      var contAutoText = contParts14.join(', ');
      var cSh1 = '', cSh2 = '';
      if (contAutoText.length > 75) {
        var cCut = contAutoText.lastIndexOf(', ', 75);
        if (cCut <= 0) cCut = 75;
        cSh1 = contAutoText.substring(0, cCut);
        var cRest = contAutoText.substring(cCut).replace(/^,?\s*/, '');
        if (cRest.length > 75) {
          var cCut2 = cRest.lastIndexOf(', ', 75);
          if (cCut2 <= 0) cCut2 = 75;
          cSh2 = cRest.substring(0, cCut2);
          var cOverflow = cRest.substring(cCut2).replace(/^,?\s*/, '');
          if (cOverflow && !contSh3) contSh3 = cOverflow;
        } else {
          cSh2 = cRest;
        }
      } else {
        cSh1 = contAutoText;
      }
      placeAt(contMap.specialHandling.row, contMap.specialHandling.col, cSh1, pg);
      placeAt(contMap.specialHandling2.row, contMap.specialHandling2.col, cSh2, pg);
      placeAt(contMap.specialHandling3.row, contMap.specialHandling3.col, contSh3, pg);
      placeAt(contMap.contTransporterPrintName.row, contMap.contTransporterPrintName.col, manifest.contTransporterPrintName, pg);
      placeAt(contMap.contTransporterDate.row, contMap.contTransporterDate.col, manifest.contTransporterDate, pg);
      placeAt(contMap.contTransporter2PrintName.row, contMap.contTransporter2PrintName.col, manifest.contTransporter2PrintName, pg);
      placeAt(contMap.contTransporter2Date.row, contMap.contTransporter2Date.col, manifest.contTransporter2Date, pg);
      placeAt(contMap.contDiscrepancyInfo.row, contMap.contDiscrepancyInfo.col, manifest.contDiscrepancyInfo, pg);
      remainingLines -= linesOnThisPage;
      manifestLineStart += linesOnThisPage;
      contPageNum++;
    }
  }

  // Build HTML
  var CPI = 12;
  var LPI = 6;
  var BASE_TOP_OFFSET = 0.5;
  var BASE_LEFT_OFFSET = 0.0;
  var savedColShiftIn = nhColShift / CPI;
  var savedRowShiftIn = nhRowShift / LPI;
  // My Printer per-browser offsets are in character/row positions - convert to inches
  var nhMyPrinterColIn = (parseFloat(req.query.colOffset) || 0) / CPI;
  var nhMyPrinterRowIn = (parseFloat(req.query.rowOffset) || 0) / LPI;
  var colOffsetIn = BASE_LEFT_OFFSET + savedColShiftIn + nhMyPrinterColIn;
  var rowOffsetIn = BASE_TOP_OFFSET + savedRowShiftIn + nhMyPrinterRowIn;
  // Non-haz continuation shifts: dedicated Non-Haz 22A values, falling back to haz 22A if never set
  var nhColShift22a = (typeof data.colShiftNonhaz22a === 'number') ? data.colShiftNonhaz22a : ((typeof data.colShift22a === 'number') ? data.colShift22a : 0);
  var nhRowShift22a = (typeof data.rowShiftNonhaz22a === 'number') ? data.rowShiftNonhaz22a : ((typeof data.rowShift22a === 'number') ? data.rowShift22a : 0);
  var nhContColExtra = (parseFloat(req.query.colOffset22a) || 0) || (parseFloat(req.query.colOffset) || 0);
  var nhContRowExtra = (parseFloat(req.query.rowOffset22a) || 0) || (parseFloat(req.query.rowOffset) || 0);
  var contColOffsetIn = BASE_LEFT_OFFSET + (nhColShift22a / CPI) + (nhContColExtra / CPI);
  var contRowOffsetIn = BASE_TOP_OFFSET + (nhRowShift22a / LPI) + (nhContRowExtra / LPI);

  var html = '<!DOCTYPE html><html><head><title>Print Non-Haz Manifest</title><style>';
  html += '@page { margin: 0; size: 8.5in 11in; }';
  html += '@media print { body { margin: 0; padding: 0; } .no-print { display: none !important; } }';
  html += 'body { margin: 0; padding: 0; }';
  html += '.page { position: relative; width: 8.5in; height: 11in; overflow: hidden; page-break-after: always; }';
  html += '.page:last-child { page-break-after: auto; }';
  html += '.field { position: absolute; font-family: "Courier New", Courier, monospace; font-size: 9pt; font-weight: bold; line-height: 1; white-space: pre; margin: 0; padding: 0; }';
  html += '.toolbar { padding: 10px; background: #f0f0f0; text-align: center; font-family: sans-serif; }';
  html += '.toolbar button { padding: 8px 20px; font-size: 16px; margin: 0 5px; cursor: pointer; }';
  html += '.toolbar .print-btn { background: #059669; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar .close-btn { background: #6b7280; color: white; border: none; border-radius: 4px; }';
  html += '.toolbar label { margin: 0 8px; font-size: 13px; }';
  html += '.toolbar input[type=number] { width: 60px; padding: 2px 4px; }';
  html += '</style></head><body>';

  html += '<div class="no-print toolbar">';
  html += '<button class="print-btn" onclick="window.print()">Print Non-Haz Manifest</button>';
  html += '<button class="close-btn" onclick="window.close()">Close</button>';
  html += '<span style="margin-left:20px;font-size:12px;color:#666">Select your Epson LQ-590II in the print dialog. Set margins to None.</span>';
  html += '</div>';

  var maxPage = 1;
  for (var pi = 0; pi < placements.length; pi++) {
    if (placements[pi].page > maxPage) maxPage = placements[pi].page;
  }

  var requestedPage = parseInt(req.query.page) || 0;

  for (var pg = 1; pg <= maxPage; pg++) {
    if (requestedPage > 0 && pg !== requestedPage) continue;
    html += '<div class="page">';
    var pgColOff = (pg >= 2) ? contColOffsetIn : colOffsetIn;
    var pgRowOff = (pg >= 2) ? contRowOffsetIn : rowOffsetIn;
    for (var fi = 0; fi < placements.length; fi++) {
      var p = placements[fi];
      if (p.page !== pg) continue;
      var leftIn = ((p.col - 1) / CPI) + pgColOff;
      var topIn = ((p.row - 1) / LPI) + pgRowOff;
      var safeText = p.text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
      html += '<span class="field" style="left:' + leftIn.toFixed(4) + 'in;top:' + topIn.toFixed(4) + 'in;">' + safeText + '</span>';
    }
    html += '</div>';
  }

  html += '</body></html>';
  res.type('html').send(html);
});

// ============================================================
// JOB PICKUPS SYSTEM
// ============================================================

// Initialize pickups array if not present
if (!data.pickups) { data.pickups = []; saveData(data); }

// GET all pickups
app.get('/api/pickups', function(req, res) {
  res.json(data.pickups || []);
});

// POST create a new pickup job
app.post('/api/pickups', function(req, res) {
  var b = req.body || {};
  var pickup = {
    id: Date.now().toString(),
    generatorId: b.generatorId || '',
    generatorName: b.generatorName || '',
    generatorAddress: b.generatorAddress || '',
    generatorCity: b.generatorCity || '',
    generatorState: b.generatorState || '',
    generatorZip: b.generatorZip || '',
    generatorPhone: b.generatorPhone || '',
    generatorEpaId: b.generatorEpaId || '',
    contactName: b.contactName || '',
    contactPhone: b.contactPhone || '',
    wasteDescription: b.wasteDescription || '',
    containerCount: b.containerCount || '',
    containerSize: b.containerSize || '',
    containerType: b.containerType || '',
    requestedDate: b.requestedDate || '',
    requestedTimeWindow: b.requestedTimeWindow || '',
    priority: b.priority || 'routine',
    notes: b.notes || '',
    salesPerson: b.salesPerson || '',
    status: 'new',
    assignedDriver: '',
    assignedDate: '',
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString()
  };
  if (!data.pickups) data.pickups = [];
  data.pickups.push(pickup);
  saveData(data);
  broadcastSSE({ type: 'pickups', data: data.pickups });
  res.json({ success: true, pickup: pickup });
});

// PUT update a pickup job
app.put('/api/pickups/:id', function(req, res) {
  var b = req.body || {};
  var found = false;
  for (var i = 0; i < (data.pickups || []).length; i++) {
    if (data.pickups[i].id === req.params.id) {
      var fields = ['generatorId','generatorName','generatorAddress','generatorCity','generatorState','generatorZip','generatorPhone','generatorEpaId','contactName','contactPhone','wasteDescription','containerCount','containerSize','containerType','requestedDate','requestedTimeWindow','priority','notes','salesPerson','status','assignedDriver','assignedDate'];
      for (var f = 0; f < fields.length; f++) {
        if (b[fields[f]] !== undefined) data.pickups[i][fields[f]] = b[fields[f]];
      }
      data.pickups[i].updatedAt = new Date().toISOString();
      saveData(data);
      broadcastSSE({ type: 'pickups', data: data.pickups });
      return res.json({ success: true, pickup: data.pickups[i] });
    }
  }
  res.status(404).json({ error: 'Pickup not found' });
});

// PUT assign a driver to a pickup
app.put('/api/pickups/:id/assign', function(req, res) {
  var b = req.body || {};
  for (var i = 0; i < (data.pickups || []).length; i++) {
    if (data.pickups[i].id === req.params.id) {
      var pickup = data.pickups[i];
      pickup.assignedDriver = b.driver || '';
      pickup.assignedDriverId = b.driverId || '';
      pickup.assignedDate = b.date || pickup.requestedDate || '';
      pickup.status = 'assigned';
      pickup.updatedAt = new Date().toISOString();
      saveData(data);
      broadcastSSE({ type: 'pickups', data: data.pickups });

      // Cross-post to RouteBoard Weekly Schedule
      if (pickup.assignedDriverId && pickup.assignedDate) {
        var rbJob = {
          driverId: pickup.assignedDriverId,
          date: pickup.assignedDate,
          location: pickup.generatorName || 'Pickup',
          customerIds: [],
          truckId: '',
          trailerId: '',
          timeWindow: pickup.requestedTimeWindow || '',
          equipment: [],
          notes: 'From Manifest Platform: ' + (pickup.wasteDescription || '') + (pickup.containerCount ? ' (' + pickup.containerCount + ' x ' + (pickup.containerSize || '') + ')' : '') + (pickup.notes ? '\n' + pickup.notes : ''),
          status: 'Scheduled',
          _sourcePickupId: pickup.id
        };
        postToRouteBoard(rbJob, function(err) {
          if (err) console.error('Failed to post pickup to RouteBoard:', err.message);
        });
      }

      return res.json({ success: true, pickup: pickup });
    }
  }
  res.status(404).json({ error: 'Pickup not found' });
});

// PUT archive a completed pickup
app.put('/api/pickups/:id/archive', function(req, res) {
  for (var i = 0; i < (data.pickups || []).length; i++) {
    if (data.pickups[i].id === req.params.id) {
      data.pickups[i].status = 'archived';
      data.pickups[i].archivedAt = new Date().toISOString();
      data.pickups[i].updatedAt = new Date().toISOString();
      saveData(data);
      broadcastSSE({ type: 'pickups', data: data.pickups });
      return res.json({ success: true });
    }
  }
  res.status(404).json({ error: 'Pickup not found' });
});

// PUT unarchive a pickup (move back to active)
app.put('/api/pickups/:id/unarchive', function(req, res) {
  for (var i = 0; i < (data.pickups || []).length; i++) {
    if (data.pickups[i].id === req.params.id) {
      data.pickups[i].status = data.pickups[i].assignedDriver ? 'assigned' : 'new';
      delete data.pickups[i].archivedAt;
      data.pickups[i].updatedAt = new Date().toISOString();
      saveData(data);
      broadcastSSE({ type: 'pickups', data: data.pickups });
      return res.json({ success: true });
    }
  }
  res.status(404).json({ error: 'Pickup not found' });
});

// DELETE a pickup
app.delete('/api/pickups/:id', function(req, res) {
  var before = (data.pickups || []).length;
  data.pickups = (data.pickups || []).filter(function(p) { return p.id !== req.params.id; });
  if (data.pickups.length < before) {
    saveData(data);
    broadcastSSE({ type: 'pickups', data: data.pickups });
    return res.json({ success: true });
  }
  res.status(404).json({ error: 'Pickup not found' });
});

// GET drivers list (pulls from transporters or a dedicated drivers list)
app.get('/api/drivers', function(req, res) {
  var localDrivers = data.drivers || [];
  var transporterNames = (data.transporters || []).map(function(t) { return t.name || ''; }).filter(Boolean);
  // Also fetch RouteBoard drivers for the complete list
  getFromRouteBoard('/api/data', function(err, rbData) {
    var rbDrivers = [];
    if (!err && rbData && rbData.drivers) {
      rbDrivers = rbData.drivers.map(function(d) { return { id: d.id, name: d.name, role: d.role || '' }; });
    }
    res.json({ drivers: localDrivers, transporters: transporterNames, routeBoardDrivers: rbDrivers });
  });
});

// POST add a driver
app.post('/api/drivers', function(req, res) {
  var name = (req.body && req.body.name) ? req.body.name.trim() : '';
  if (!name) return res.status(400).json({ error: 'Driver name required' });
  if (!data.drivers) data.drivers = [];
  for (var i = 0; i < data.drivers.length; i++) {
    if (data.drivers[i].toLowerCase() === name.toLowerCase()) {
      return res.json({ success: true, message: 'Driver already exists' });
    }
  }
  data.drivers.push(name);
  saveData(data);
  res.json({ success: true, drivers: data.drivers });
});

// ============================================================
// QR DRUM TRACKING - SCAN DATA MODELS & ENDPOINTS
// ============================================================

// --- Scan data files ---
var SCAN_ASSOCIATIONS_FILE = path.join(DATA_DIR, 'scan-associations.json');
var SCAN_EVENTS_FILE = path.join(DATA_DIR, 'scan-events.json');
var UNASSIGNED_SCANS_FILE = path.join(DATA_DIR, 'unassigned-scans.json');

function loadScanAssociations() {
  try {
    if (fs.existsSync(SCAN_ASSOCIATIONS_FILE)) {
      var raw = fs.readFileSync(SCAN_ASSOCIATIONS_FILE, 'utf8');
      return JSON.parse(raw);
    }
  } catch (e) {
    console.error('Error loading scan associations:', e);
  }
  return {};
}

function saveScanAssociations(assocData) {
  fs.writeFileSync(SCAN_ASSOCIATIONS_FILE, JSON.stringify(assocData, null, 2));
}

function loadScanEvents() {
  try {
    if (fs.existsSync(SCAN_EVENTS_FILE)) {
      var raw = fs.readFileSync(SCAN_EVENTS_FILE, 'utf8');
      return JSON.parse(raw);
    }
  } catch (e) {
    console.error('Error loading scan events:', e);
  }
  return { events: [] };
}

function saveScanEvents(eventsData) {
  fs.writeFileSync(SCAN_EVENTS_FILE, JSON.stringify(eventsData, null, 2));
}

function loadUnassignedScans() {
  try {
    if (fs.existsSync(UNASSIGNED_SCANS_FILE)) {
      var raw = fs.readFileSync(UNASSIGNED_SCANS_FILE, 'utf8');
      return JSON.parse(raw);
    }
  } catch (e) {
    console.error('Error loading unassigned scans:', e);
  }
  return { scans: [] };
}

function saveUnassignedScans(unassignedData) {
  fs.writeFileSync(UNASSIGNED_SCANS_FILE, JSON.stringify(unassignedData, null, 2));
}

var scanAssociations = loadScanAssociations();
var scanEvents = loadScanEvents();
var unassignedScans = loadUnassignedScans();

// --- Facilities config ---
var FACILITIES_FILE = path.join(DATA_DIR, 'facilities.json');
function loadFacilities() {
  try {
    if (fs.existsSync(FACILITIES_FILE)) {
      return JSON.parse(fs.readFileSync(FACILITIES_FILE, 'utf8'));
    }
  } catch (e) { console.error('Error loading facilities:', e); }
  // Seed with IES 10-day facilities
  var seed = { facilities: [
    { id: 'fac-01', name: 'IES Yard - Fresno', type: '10-day', active: true },
    { id: 'fac-02', name: 'IES Yard - Bakersfield', type: '10-day', active: true }
  ]};
  fs.writeFileSync(FACILITIES_FILE, JSON.stringify(seed, null, 2));
  console.log('Seeded facilities: Fresno + Bakersfield');
  return seed;
}
function saveFacilities(f) { fs.writeFileSync(FACILITIES_FILE, JSON.stringify(f, null, 2)); }
var facilitiesData = loadFacilities();

// --- Holidays config ---
var HOLIDAYS_FILE = path.join(DATA_DIR, 'holidays.json');
function loadHolidays() {
  try {
    if (fs.existsSync(HOLIDAYS_FILE)) {
      return JSON.parse(fs.readFileSync(HOLIDAYS_FILE, 'utf8'));
    }
  } catch (e) { console.error('Error loading holidays:', e); }
  // Seed with US federal holidays for 2026-2027
  var seed = { holidays: [
    '2026-01-01','2026-01-19','2026-02-16','2026-05-25','2026-07-03','2026-07-04',
    '2026-09-07','2026-10-12','2026-11-11','2026-11-26','2026-12-25',
    '2027-01-01','2027-01-18','2027-02-15','2027-05-31','2027-07-04','2027-07-05',
    '2027-09-06','2027-10-11','2027-11-11','2027-11-25','2027-12-24','2027-12-25'
  ]};
  fs.writeFileSync(HOLIDAYS_FILE, JSON.stringify(seed, null, 2));
  console.log('Seeded US federal holidays 2026-2027');
  return seed;
}
var holidaysData = loadHolidays();

// --- 10-Day period tracking ---
var TEN_DAY_FILE = path.join(DATA_DIR, 'ten-day-periods.json');
function loadTenDayPeriods() {
  try {
    if (fs.existsSync(TEN_DAY_FILE)) {
      return JSON.parse(fs.readFileSync(TEN_DAY_FILE, 'utf8'));
    }
  } catch (e) { console.error('Error loading 10-day periods:', e); }
  return { periods: [] };
}
function saveTenDayPeriods(d) { fs.writeFileSync(TEN_DAY_FILE, JSON.stringify(d, null, 2)); }
var tenDayPeriods = loadTenDayPeriods();

function computeDeadline(pickupDateStr) {
  // Deadline = pickup date + 10 calendar days, rolled forward past weekends/holidays
  var d = new Date(pickupDateStr);
  d.setDate(d.getDate() + 10);
  var holidays = holidaysData.holidays || [];
  // Roll forward past weekends and holidays
  var maxRolls = 10; // safety
  while (maxRolls-- > 0) {
    var day = d.getDay();
    var dateStr = d.toISOString().substring(0, 10);
    if (day === 0) { d.setDate(d.getDate() + 1); continue; }
    if (day === 6) { d.setDate(d.getDate() + 2); continue; }
    if (holidays.indexOf(dateStr) !== -1) { d.setDate(d.getDate() + 1); continue; }
    break;
  }
  return d.toISOString().substring(0, 10);
}

function createTenDayPeriod(serial, facilityId, pickupDate, triggerEvent) {
  // Close any existing open period for this serial at a different facility
  for (var i = 0; i < tenDayPeriods.periods.length; i++) {
    var p = tenDayPeriods.periods[i];
    if (p.serial === serial && p.status === 'open') {
      p.status = 'transferred';
      p.closedAt = new Date().toISOString();
      p.closedReason = 'transfer-to-' + facilityId;
    }
  }
  // Check for existing open period at same facility
  var existing = null;
  for (var j = 0; j < tenDayPeriods.periods.length; j++) {
    if (tenDayPeriods.periods[j].serial === serial &&
        tenDayPeriods.periods[j].facilityId === facilityId &&
        tenDayPeriods.periods[j].status === 'open') {
      existing = tenDayPeriods.periods[j];
      break;
    }
  }
  if (existing) return existing; // Already tracking at this facility

  var startDate = pickupDate || new Date().toISOString().substring(0, 10);
  var period = {
    id: 'tdp-' + Date.now().toString() + '-' + Math.random().toString(36).substring(2, 6),
    serial: serial,
    facilityId: facilityId,
    startDate: startDate,
    deadline: computeDeadline(startDate),
    status: 'open', // open, loaded, transferred, departed
    createdAt: new Date().toISOString(),
    createdBy: triggerEvent || 'system',
    closedAt: null,
    closedReason: null
  };
  tenDayPeriods.periods.push(period);
  saveTenDayPeriods(tenDayPeriods);
  return period;
}

// --- Loads data model ---
var LOADS_FILE = path.join(DATA_DIR, 'loads.json');
function loadLoads() {
  try {
    if (fs.existsSync(LOADS_FILE)) {
      return JSON.parse(fs.readFileSync(LOADS_FILE, 'utf8'));
    }
  } catch (e) { console.error('Error loading loads:', e); }
  return { loads: [] };
}
function saveLoads(d) { fs.writeFileSync(LOADS_FILE, JSON.stringify(d, null, 2)); }
var loadsData = loadLoads();

// --- Associate a serial number with a manifest line (driver+) ---
app.post('/api/scans/associate', function(req, res) {
  var serial = (req.body.serial || '').trim();
  var manifestId = (req.body.manifestId || '').trim();
  var lineNumber = req.body.lineNum !== undefined ? req.body.lineNum : req.body.lineNumber;
  var wasteDescription = (req.body.wasteDescription || '').trim();

  if (!serial) {
    return res.status(400).json({ error: 'Serial number required' });
  }
  if (!manifestId) {
    return res.status(400).json({ error: 'Manifest ID required' });
  }
  if (lineNumber === undefined || lineNumber === null || lineNumber === '') {
    return res.status(400).json({ error: 'Line number required' });
  }

  // Check if serial is already associated
  if (scanAssociations[serial]) {
    return res.status(409).json({
      error: 'Serial already associated',
      existing: scanAssociations[serial]
    });
  }

  var association = {
    serial: serial,
    manifestId: manifestId,
    lineNum: Number(lineNumber),
    wasteDescription: wasteDescription,
    associatedBy: req.userId,
    associatedByName: req.userName,
    associatedAt: new Date().toISOString()
  };

  scanAssociations[serial] = association;
  saveScanAssociations(scanAssociations);

  // Also log an association event
  var event = {
    id: 'evt-' + Date.now().toString() + '-' + Math.random().toString(36).substring(2, 6),
    serial: serial,
    manifestId: manifestId,
    lineNum: Number(lineNumber),
    scanType: 'associate',
    facilityId: null,
    user: req.userId,
    userName: req.userName,
    timestamp: new Date().toISOString(),
    lat: req.body.lat || null,
    lng: req.body.lng || null
  };
  scanEvents.events.push(event);
  saveScanEvents(scanEvents);

  broadcast('scan', { action: 'associate', association: association });
  res.json({ success: true, association: association });
});

// --- Log a scan event (driver+) ---
app.post('/api/scans', function(req, res) {
  var serial = (req.body.serial || '').trim();
  var scanType = (req.body.scanType || req.body.type || 'staged').trim();
  var facilityId = (req.body.facilityId || '').trim() || null;
  var location = req.body.location || null;
  var notes = (req.body.notes || '').trim();
  var validTypes = ['associate', 'checkin', 'staged', 'loaded', '10day-in'];
  if (validTypes.indexOf(scanType) === -1) {
    return res.status(400).json({ error: 'Invalid scanType. Must be: ' + validTypes.join(', ') });
  }

  if (!serial) {
    return res.status(400).json({ error: 'Serial number required' });
  }

  // Look up association
  var association = scanAssociations[serial] || null;

  var event = {
    id: 'evt-' + Date.now().toString() + '-' + Math.random().toString(36).substring(2, 6),
    serial: serial,
    manifestId: association ? association.manifestId : null,
    lineNum: association ? association.lineNum : null,
    scanType: scanType,
    facilityId: facilityId,
    user: req.userId,
    userName: req.userName,
    timestamp: new Date().toISOString(),
    lat: req.body.lat || null,
    lng: req.body.lng || null
  };

  scanEvents.events.push(event);
  saveScanEvents(scanEvents);

  // If no association, park as unassigned
  if (!association) {
    var unassigned = {
      id: event.id,
      serial: serial,
      scannedBy: req.userId,
      scannedByName: req.userName,
      scannedAt: event.timestamp,
      location: location,
      notes: notes,
      resolved: false
    };
    unassignedScans.scans.push(unassigned);
    saveUnassignedScans(unassignedScans);
  }

  // 10-day auto-creation: checkin at a 10-day facility or explicit 10day-in
  var tenDayPeriod = null;
  if ((scanType === 'checkin' || scanType === '10day-in') && facilityId) {
    // Check if facility is a 10-day type
    var fac = null;
    for (var fi = 0; fi < facilitiesData.facilities.length; fi++) {
      if (facilitiesData.facilities[fi].id === facilityId) {
        fac = facilitiesData.facilities[fi];
        break;
      }
    }
    if (fac && fac.type === '10-day') {
      // Get pickup date from the associate event
      var pickupDate = null;
      if (association) {
        pickupDate = association.associatedAt ? association.associatedAt.substring(0, 10) : null;
      }
      tenDayPeriod = createTenDayPeriod(serial, facilityId, pickupDate, event.id);
    }
  }

  broadcast('scan', { action: scanType, event: event });
  res.json({
    success: true,
    event: event,
    association: association,
    unassigned: !association,
    tenDayPeriod: tenDayPeriod
  });
});

// --- Get scan lookup for a serial (driver+) ---
app.get('/api/scans/lookup/:serial', function(req, res) {
  var serial = req.params.serial;
  var association = scanAssociations[serial] || null;
  var history = scanEvents.events.filter(function(e) {
    return e.serial === serial;
  });
  res.json({
    serial: serial,
    association: association,
    history: history
  });
});

// --- Get scan history for a manifest, grouped by line (office+) ---
app.get('/api/manifests/:id/scans', function(req, res) {
  var manifestId = req.params.id;
  var events = scanEvents.events.filter(function(e) {
    return e.manifestId === manifestId;
  });

  // Group by line number
  var grouped = {};
  for (var i = 0; i < events.length; i++) {
    var lineKey = events[i].lineNum !== null && events[i].lineNum !== undefined ? String(events[i].lineNum) : 'unassigned';
    if (!grouped[lineKey]) {
      grouped[lineKey] = [];
    }
    grouped[lineKey].push(events[i]);
  }

  // Also get associations for this manifest
  var assocList = [];
  var skeys = Object.keys(scanAssociations);
  for (var ai = 0; ai < skeys.length; ai++) {
    if (scanAssociations[skeys[ai]].manifestId === manifestId) {
      assocList.push(scanAssociations[skeys[ai]]);
    }
  }

  res.json({ manifestId: manifestId, scansByLine: grouped, associations: assocList, totalEvents: events.length });
});

// --- Get loading status for a manifest (office+) ---
app.get('/api/manifests/:id/loading-status', function(req, res) {
  var manifestId = req.params.id;

  // Find all associations for this manifest
  var associations = [];
  var serials = Object.keys(scanAssociations);
  for (var i = 0; i < serials.length; i++) {
    if (scanAssociations[serials[i]].manifestId === manifestId) {
      associations.push(scanAssociations[serials[i]]);
    }
  }

  // Find all scan events for this manifest
  var events = scanEvents.events.filter(function(e) {
    return e.manifestId === manifestId;
  });

  // Determine drum status per line using scanType field
  var lineStatus = {};
  for (var j = 0; j < associations.length; j++) {
    var assoc = associations[j];
    var lineKey = String(assoc.lineNum);
    if (!lineStatus[lineKey]) {
      lineStatus[lineKey] = { drums: [], associated: 0, checkedIn: 0, staged: 0, loaded: 0 };
    }
    var drumEvents = events.filter(function(e) {
      return e.serial === assoc.serial;
    });
    // Determine current status from most recent scan type
    var drumStatus = 'associated';
    var statusOrder = { associate: 0, checkin: 1, staged: 2, loaded: 3 };
    var highestStatus = 0;
    for (var k = 0; k < drumEvents.length; k++) {
      var st = drumEvents[k].scanType;
      if (statusOrder[st] !== undefined && statusOrder[st] > highestStatus) {
        highestStatus = statusOrder[st];
        drumStatus = st === 'associate' ? 'associated' : st;
      }
    }
    lineStatus[lineKey][drumStatus === 'associated' ? 'associated' : drumStatus === 'checkin' ? 'checkedIn' : drumStatus]++;
    lineStatus[lineKey].drums.push({
      serial: assoc.serial,
      status: drumStatus,
      lastEvent: drumEvents.length > 0 ? drumEvents[drumEvents.length - 1] : null,
      wasteDescription: assoc.wasteDescription || ''
    });
  }

  // Get manifest to compare against container counts
  var manifest = null;
  for (var mi = 0; mi < (data.manifests || []).length; mi++) {
    if (data.manifests[mi].id === manifestId) {
      manifest = data.manifests[mi];
      break;
    }
  }

  // Build line-by-line summary with expected counts from manifest
  var lines = [];
  var wasteLines = manifest ? (manifest.wasteLines || manifest.lines || []) : [];
  for (var li = 0; li < wasteLines.length; li++) {
    var wl = wasteLines[li];
    var ln = String(wl.lineNum || wl.lineNumber || (li + 1));
    var status = lineStatus[ln] || { drums: [], associated: 0, checkedIn: 0, staged: 0, loaded: 0 };
    var expectedCount = parseInt(wl.containerCount || wl.numContainers || wl.qty || 0) || 0;
    lines.push({
      lineNum: parseInt(ln),
      wasteDescription: wl.wasteDescription || wl.description || '',
      containerType: wl.containerType || '',
      expectedCount: expectedCount,
      scannedCount: status.drums.length,
      checkedIn: status.checkedIn,
      staged: status.staged,
      loaded: status.loaded,
      drums: status.drums,
      complete: expectedCount > 0 && status.loaded >= expectedCount,
      warning: expectedCount > 0 && status.drums.length > expectedCount ? 'More drums scanned than expected' : null
    });
  }

  res.json({
    manifestId: manifestId,
    manifestTrackingNum: manifest ? (manifest.manifestTrackingNum || manifest.manifestTrackingNumber || '') : '',
    tsdFacility: manifest ? (manifest.designatedFacility || manifest.tsdfName || '') : '',
    totalDrums: associations.length,
    lines: lines,
    totalEvents: events.length
  });
});

// --- Check-in expected: drums with associate but no checkin (office+) ---
app.get('/api/checkin/expected', function(req, res) {
  // Find all serials that have been associated but not yet checked in
  var allSerials = Object.keys(scanAssociations);
  var byManifest = {};

  for (var i = 0; i < allSerials.length; i++) {
    var serial = allSerials[i];
    var assoc = scanAssociations[serial];
    var events = scanEvents.events.filter(function(e) {
      return e.serial === serial;
    });

    // Check if there's a checkin event already
    var hasCheckin = false;
    for (var j = 0; j < events.length; j++) {
      if (events[j].scanType === 'checkin') {
        hasCheckin = true;
        break;
      }
    }

    var mid = assoc.manifestId;
    if (!byManifest[mid]) {
      // Look up manifest info
      var manifest = null;
      for (var mi = 0; mi < (data.manifests || []).length; mi++) {
        if (data.manifests[mi].id === mid) { manifest = data.manifests[mi]; break; }
      }
      byManifest[mid] = {
        manifestId: mid,
        trackingNum: manifest ? (manifest.manifestTrackingNum || manifest.manifestTrackingNumber || mid) : mid,
        generator: manifest ? (manifest.generatorName || '') : '',
        expected: [],
        checkedIn: [],
        missing: [],
        unexpected: []
      };
    }

    var drumInfo = {
      serial: serial,
      lineNum: assoc.lineNum,
      wasteDescription: assoc.wasteDescription || '',
      associatedAt: assoc.associatedAt,
      associatedBy: assoc.associatedByName || assoc.associatedBy
    };

    if (hasCheckin) {
      byManifest[mid].checkedIn.push(drumInfo);
    } else {
      byManifest[mid].expected.push(drumInfo);
      byManifest[mid].missing.push(drumInfo);
    }
  }

  // Convert to array, compute progress
  var manifests = [];
  var mids = Object.keys(byManifest);
  for (var k = 0; k < mids.length; k++) {
    var m = byManifest[mids[k]];
    var total = m.expected.length + m.checkedIn.length;
    m.totalDrums = total;
    m.checkedInCount = m.checkedIn.length;
    m.progress = total > 0 ? Math.round((m.checkedIn.length / total) * 100) : 0;
    // Only include manifests that have drums pending check-in
    if (m.expected.length > 0) {
      manifests.push(m);
    }
  }

  // Also check for unexpected check-ins (serials checked in but not associated)
  var unexpectedCheckins = [];
  for (var ei = 0; ei < scanEvents.events.length; ei++) {
    var evt = scanEvents.events[ei];
    if (evt.scanType === 'checkin' && !scanAssociations[evt.serial]) {
      unexpectedCheckins.push({
        serial: evt.serial,
        checkedInAt: evt.timestamp,
        checkedInBy: evt.userName || evt.user
      });
    }
  }

  res.json({
    manifests: manifests,
    unexpectedCheckins: unexpectedCheckins
  });
});

// --- Yard Facilities API (driver+ for scan page facility picker) ---
app.get('/api/yard-facilities', function(req, res) {
  res.json(facilitiesData);
});

app.post('/api/yard-facilities', function(req, res) {
  var name = (req.body.name || '').trim();
  var type = (req.body.type || '10-day').trim();
  if (!name) return res.status(400).json({ error: 'Facility name required' });
  var fac = {
    id: 'fac-' + Date.now().toString(36) + '-' + Math.random().toString(36).substring(2, 5),
    name: name,
    type: type,
    active: true
  };
  facilitiesData.facilities.push(fac);
  saveFacilities(facilitiesData);
  res.status(201).json({ success: true, facility: fac });
});

app.put('/api/yard-facilities/:id', function(req, res) {
  var fac = null;
  for (var i = 0; i < facilitiesData.facilities.length; i++) {
    if (facilitiesData.facilities[i].id === req.params.id) { fac = facilitiesData.facilities[i]; break; }
  }
  if (!fac) return res.status(404).json({ error: 'Facility not found' });
  if (req.body.name !== undefined) fac.name = req.body.name.trim();
  if (req.body.type !== undefined) fac.type = req.body.type.trim();
  if (req.body.active !== undefined) fac.active = req.body.active;
  saveFacilities(facilitiesData);
  res.json({ success: true, facility: fac });
});

app.delete('/api/yard-facilities/:id', function(req, res) {
  var idx = -1;
  for (var i = 0; i < facilitiesData.facilities.length; i++) {
    if (facilitiesData.facilities[i].id === req.params.id) { idx = i; break; }
  }
  if (idx === -1) return res.status(404).json({ error: 'Facility not found' });
  // Check if any open periods reference this facility
  var openCount = 0;
  for (var p = 0; p < tenDayPeriods.periods.length; p++) {
    if (tenDayPeriods.periods[p].facilityId === req.params.id && tenDayPeriods.periods[p].status === 'open') {
      openCount++;
    }
  }
  if (openCount > 0) {
    return res.status(400).json({ error: 'Cannot delete: ' + openCount + ' open 10-day period(s) reference this facility' });
  }
  facilitiesData.facilities.splice(idx, 1);
  saveFacilities(facilitiesData);
  res.json({ success: true });
});

// --- 10-Day periods API (office+) ---
app.get('/api/10-day/periods', function(req, res) {
  var status = req.query.status || null;
  var facilityId = req.query.facilityId || null;
  var periods = tenDayPeriods.periods;
  if (status) {
    periods = periods.filter(function(p) { return p.status === status; });
  }
  if (facilityId) {
    periods = periods.filter(function(p) { return p.facilityId === facilityId; });
  }
  // Enrich with facility name and days remaining
  var today = new Date().toISOString().substring(0, 10);
  var enriched = periods.map(function(p) {
    var facName = '';
    for (var i = 0; i < facilitiesData.facilities.length; i++) {
      if (facilitiesData.facilities[i].id === p.facilityId) {
        facName = facilitiesData.facilities[i].name;
        break;
      }
    }
    var deadlineDate = new Date(p.deadline + 'T23:59:59');
    var todayDate = new Date(today + 'T00:00:00');
    var daysRemaining = Math.ceil((deadlineDate - todayDate) / (1000 * 60 * 60 * 24));
    var urgency = daysRemaining < 0 ? 'overdue' : daysRemaining <= 2 ? 'urgent' : daysRemaining <= 5 ? 'warning' : 'ok';
    return {
      id: p.id, serial: p.serial, facilityId: p.facilityId, facilityName: facName,
      startDate: p.startDate, deadline: p.deadline, status: p.status,
      daysRemaining: daysRemaining, urgency: urgency,
      createdAt: p.createdAt, closedAt: p.closedAt, closedReason: p.closedReason
    };
  });
  res.json({ periods: enriched });
});

// --- Loads CRUD API (office+) ---
app.get('/api/loads', function(req, res) {
  var status = req.query.status || null;
  var result = loadsData.loads;
  if (status) {
    result = result.filter(function(l) { return l.status === status; });
  }
  res.json({ loads: result });
});

app.get('/api/loads/:id', function(req, res) {
  var load = null;
  for (var i = 0; i < loadsData.loads.length; i++) {
    if (loadsData.loads[i].id === req.params.id) { load = loadsData.loads[i]; break; }
  }
  if (!load) return res.status(404).json({ error: 'Load not found' });

  // Enrich with loading status for each manifest
  var manifestStatuses = [];
  for (var mi = 0; mi < load.manifestIds.length; mi++) {
    var mid = load.manifestIds[mi];
    // Get associations for this manifest
    var assocs = [];
    var skeys = Object.keys(scanAssociations);
    for (var si = 0; si < skeys.length; si++) {
      if (scanAssociations[skeys[si]].manifestId === mid) {
        assocs.push(scanAssociations[skeys[si]]);
      }
    }
    var evts = scanEvents.events.filter(function(e) { return e.manifestId === mid; });
    var loadedCount = 0;
    var totalDrums = assocs.length;
    var wrongTsdf = [];
    for (var ai = 0; ai < assocs.length; ai++) {
      var drumEvts = evts.filter(function(e) { return e.serial === assocs[ai].serial; });
      var isLoaded = false;
      for (var di = 0; di < drumEvts.length; di++) {
        if (drumEvts[di].scanType === 'loaded') isLoaded = true;
      }
      if (isLoaded) loadedCount++;
    }
    // Look up manifest info
    var manifest = null;
    for (var mii = 0; mii < (data.manifests || []).length; mii++) {
      if (data.manifests[mii].id === mid) { manifest = data.manifests[mii]; break; }
    }
    manifestStatuses.push({
      manifestId: mid,
      trackingNum: manifest ? (manifest.manifestTrackingNum || manifest.manifestTrackingNumber || mid) : mid,
      tsdFacility: manifest ? (manifest.designatedFacility || manifest.tsdfName || '') : '',
      generator: manifest ? (manifest.generatorName || '') : '',
      totalDrums: totalDrums,
      loadedCount: loadedCount,
      complete: totalDrums > 0 && loadedCount >= totalDrums
    });
  }

  res.json({ load: load, manifests: manifestStatuses });
});

app.post('/api/loads', function(req, res) {
  var manifestIds = req.body.manifestIds || [];
  var truck = (req.body.truck || '').trim();
  var driver = (req.body.driver || '').trim();
  var notes = (req.body.notes || '').trim();
  var tsdFacility = (req.body.tsdFacility || '').trim();

  if (!manifestIds.length) {
    return res.status(400).json({ error: 'At least one manifest required' });
  }

  var load = {
    id: 'load-' + Date.now().toString() + '-' + Math.random().toString(36).substring(2, 6),
    manifestIds: manifestIds,
    tsdFacility: tsdFacility,
    truck: truck,
    driver: driver,
    notes: notes,
    status: 'loading', // loading, departed, delivered
    createdAt: new Date().toISOString(),
    createdBy: req.userId,
    createdByName: req.userName,
    departedAt: null,
    deliveredAt: null
  };

  loadsData.loads.push(load);
  saveLoads(loadsData);

  broadcast('loads', { action: 'created', load: load });
  res.status(201).json({ success: true, load: load });
});

app.put('/api/loads/:id', function(req, res) {
  var load = null;
  var loadIdx = -1;
  for (var i = 0; i < loadsData.loads.length; i++) {
    if (loadsData.loads[i].id === req.params.id) { load = loadsData.loads[i]; loadIdx = i; break; }
  }
  if (!load) return res.status(404).json({ error: 'Load not found' });

  // Update fields
  if (req.body.truck !== undefined) load.truck = req.body.truck;
  if (req.body.driver !== undefined) load.driver = req.body.driver;
  if (req.body.notes !== undefined) load.notes = req.body.notes;
  if (req.body.manifestIds !== undefined) load.manifestIds = req.body.manifestIds;

  // Status transitions
  if (req.body.status) {
    var newStatus = req.body.status;
    if (newStatus === 'departed' && load.status === 'loading') {
      load.status = 'departed';
      load.departedAt = new Date().toISOString();
      // Close 10-day periods for loaded drums on this load's manifests
      for (var mi = 0; mi < load.manifestIds.length; mi++) {
        var mid = load.manifestIds[mi];
        var skeys = Object.keys(scanAssociations);
        for (var si = 0; si < skeys.length; si++) {
          if (scanAssociations[skeys[si]].manifestId === mid) {
            var serial = skeys[si];
            // Close any open 10-day period for this serial
            for (var pi = 0; pi < tenDayPeriods.periods.length; pi++) {
              if (tenDayPeriods.periods[pi].serial === serial && tenDayPeriods.periods[pi].status === 'open') {
                tenDayPeriods.periods[pi].status = 'departed';
                tenDayPeriods.periods[pi].closedAt = load.departedAt;
                tenDayPeriods.periods[pi].closedReason = 'departed-load-' + load.id;
              }
            }
          }
        }
      }
      saveTenDayPeriods(tenDayPeriods);
    } else if (newStatus === 'delivered' && (load.status === 'departed' || load.status === 'loading')) {
      load.status = 'delivered';
      load.deliveredAt = new Date().toISOString();
      // Update manifest statuses
      for (var mj = 0; mj < load.manifestIds.length; mj++) {
        for (var mk = 0; mk < (data.manifests || []).length; mk++) {
          if (data.manifests[mk].id === load.manifestIds[mj]) {
            data.manifests[mk].deliveredAt = load.deliveredAt;
            data.manifests[mk].deliveredViaLoad = load.id;
          }
        }
      }
      saveData(data);
    }
  }

  loadsData.loads[loadIdx] = load;
  saveLoads(loadsData);
  broadcast('loads', { action: 'updated', load: load });
  res.json({ success: true, load: load });
});

app.delete('/api/loads/:id', function(req, res) {
  var idx = -1;
  for (var i = 0; i < loadsData.loads.length; i++) {
    if (loadsData.loads[i].id === req.params.id) { idx = i; break; }
  }
  if (idx === -1) return res.status(404).json({ error: 'Load not found' });
  if (loadsData.loads[idx].status !== 'loading') {
    return res.status(400).json({ error: 'Cannot delete a load that has departed or been delivered' });
  }
  loadsData.loads.splice(idx, 1);
  saveLoads(loadsData);
  res.json({ success: true });
});

// --- Unassigned scans (office+) ---
app.get('/api/unassigned-scans', function(req, res) {
  var pending = unassignedScans.scans.filter(function(s) {
    return !s.resolved;
  });
  res.json(pending);
});

// --- Assign an unassigned scan (office+) ---
app.post('/api/unassigned-scans/:id/assign', function(req, res) {
  var scanId = req.params.id;
  var manifestId = (req.body.manifestId || '').trim();
  var lineNumber = req.body.lineNumber;

  if (!manifestId || lineNumber === undefined || lineNumber === null || lineNumber === '') {
    return res.status(400).json({ error: 'Manifest ID and line number required' });
  }

  // Find the unassigned scan
  var scan = null;
  var scanIdx = -1;
  for (var i = 0; i < unassignedScans.scans.length; i++) {
    if (unassignedScans.scans[i].id === scanId) {
      scan = unassignedScans.scans[i];
      scanIdx = i;
      break;
    }
  }

  if (!scan) {
    return res.status(404).json({ error: 'Unassigned scan not found' });
  }

  if (scan.resolved) {
    return res.status(400).json({ error: 'Scan already resolved' });
  }

  // Create association
  var association = {
    serial: scan.serial,
    manifestId: manifestId,
    lineNumber: Number(lineNumber),
    wasteDescription: (req.body.wasteDescription || '').trim(),
    associatedBy: req.userId,
    associatedByName: req.userName,
    associatedAt: new Date().toISOString()
  };

  scanAssociations[scan.serial] = association;
  saveScanAssociations(scanAssociations);

  // Mark as resolved
  unassignedScans.scans[scanIdx].resolved = true;
  unassignedScans.scans[scanIdx].resolvedBy = req.userId;
  unassignedScans.scans[scanIdx].resolvedAt = new Date().toISOString();
  unassignedScans.scans[scanIdx].assignedManifestId = manifestId;
  unassignedScans.scans[scanIdx].assignedLineNumber = Number(lineNumber);
  saveUnassignedScans(unassignedScans);

  // Update the original scan event with the association
  for (var j = 0; j < scanEvents.events.length; j++) {
    if (scanEvents.events[j].id === scanId) {
      scanEvents.events[j].manifestId = manifestId;
      scanEvents.events[j].lineNumber = Number(lineNumber);
      scanEvents.events[j].associated = true;
      break;
    }
  }
  saveScanEvents(scanEvents);

  broadcast('scan', { action: 'assign-unassigned', association: association });
  res.json({ success: true, association: association });
});

// ============================================================
// PAGE ROUTES
// ============================================================

// Root route: mobile devices get landing page, desktop gets full platform
app.get('/', function(req, res) {
  var ua = (req.headers['user-agent'] || '').toLowerCase();
  var isMobile = /iphone|ipod|android.*mobile|windows phone|blackberry/i.test(ua);
  if (isMobile) {
    return res.sendFile(path.join(__dirname, 'mobile.html'));
  }
  res.sendFile(path.join(__dirname, 'index.html'));
});

// Full platform (accessible from mobile landing page)
app.get('/platform', function(req, res) {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/login', function(req, res) {
  res.sendFile(path.join(__dirname, 'login.html'));
});

app.get('/scan', function(req, res) {
  res.sendFile(path.join(__dirname, 'scan.html'));
});

app.get('/checkin', function(req, res) {
  res.sendFile(path.join(__dirname, 'checkin.html'));
});

app.get('/loading', function(req, res) {
  res.sendFile(path.join(__dirname, 'loading.html'));
});

app.get('/loads', function(req, res) {
  res.sendFile(path.join(__dirname, 'loads.html'));
});

app.get('/tenday', function(req, res) {
  res.sendFile(path.join(__dirname, 'tenday.html'));
});

app.get('/loads/new', function(req, res) {
  res.sendFile(path.join(__dirname, 'loads.html'));
});

app.get('/loads/:id', function(req, res) {
  res.sendFile(path.join(__dirname, 'loads.html'));
});

app.get('/admin', function(req, res) {
  res.redirect('/admin/users');
});

app.get('/admin/users', function(req, res) {
  res.sendFile(path.join(__dirname, 'admin.html'));
});

// Serve static files
app.use(express.static(path.join(__dirname)));

// Start server
app.listen(PORT, function() {
  console.log('Manifest Platform running on port ' + PORT);
  console.log('Data directory: ' + DATA_DIR);
});
