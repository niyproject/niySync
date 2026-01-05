require('dotenv').config();
const { Server } = require("socket.io");
const { io } = require("socket.io-client");
const { Bonjour } = require('bonjour-service');
const chokidar = require('chokidar');
const fs = require('fs-extra');
const path = require('path');
const crypto = require('crypto');
const os = require('os');
const readline = require('readline');

// --- 1. CONFIGURATION ---
const PORT = parseInt(process.env.PORT_SYNC) || 3000;
const FOLDER_NAME = process.env.FOLDER_NAME || 'niysync';
const SYNC_DIR = path.resolve(process.cwd(), FOLDER_NAME);
const MANIFEST_PATH = path.join(SYNC_DIR, '.niy_manifest.json');
const TRASH_DIR = path.join(SYNC_DIR, '.niy_trash');
const TRASH_MAX_DAYS = parseInt(process.env.TRASH_MAX_DAYS) || 3;
const CHUNK_SIZE = 1024 * 1024; // 1MB Potongan

const AUTH_TOKEN = process.env.AUTH_TOKEN || "BUNG_RAHASIA_123";
const DEVICE_NAME = process.env.DEVICE_NAME || os.hostname();
const bonjour = new Bonjour();

const RED = "\x1b[31m", GREEN = "\x1b[32m", YELLOW = "\x1b[33m", CYAN = "\x1b[36m", RESET = "\x1b[0m";

const ignoreSync = new Map(); 
const cacheHash = new Map(); 
const connsRegistry = new Map(); 
const lastLogTracker = new Map();
const pendingTrashQueue = new Map();
const incomingChunks = new Map();

let ignoreList = ['.niy_manifest.json', '.niy_trash', '.DS_Store', 'node_modules', '.git', 'thumbs.db'];
let currentTrashMap = []; 
let manifestLock = false;

fs.ensureDirSync(SYNC_DIR);
fs.ensureDirSync(TRASH_DIR);

// --- 2. LOGGING & PROGRESS UI ---
function logActivity(action, fileName, sourceIp) {
    const cIp = cleanIP(sourceIp);
    const logKey = `${action}-${fileName}-${cIp}`;
    if (lastLogTracker.has(logKey) && (Date.now() - lastLogTracker.get(logKey) < 1500)) return;
    lastLogTracker.set(logKey, Date.now());

    const isMe = LOCAL_IPS.has(cIp);
    const src = isMe ? "ME" : (connsRegistry.get(cIp)?.name || cIp);
    const time = new Date().toLocaleTimeString('id-ID', { hour12: false }).replace(/:/g, '.');

    let color = RESET;
    if (action === "RESTORED") color = GREEN;
    else if (action === "TRASHED" || action === "DELETED") color = YELLOW;
    else if (action === "MOVED") color = CYAN;
    
    console.log(`[${color}${action}${RESET}] ${fileName} - ${src} - ${time}`);
}

function drawProgress(fileName, progress) {
    const width = 20;
    const completed = Math.round(width * progress);
    const bar = "█".repeat(completed) + "-".repeat(width - completed);
    process.stdout.write(`\r${CYAN}[SYNCING]${RESET} ${fileName} [${bar}] ${Math.round(progress * 100)}% `);
    if (progress >= 1) process.stdout.write('\n');
}

// --- 3. UTILITIES & SMART SCAN ---
async function loadManifest() { try { return await fs.readJson(MANIFEST_PATH); } catch (e) { return { deleted: {}, inventory: {} }; } }
async function saveManifest(inventory, deleted) {
    if (manifestLock) return setTimeout(() => saveManifest(inventory, deleted), 100); manifestLock = true;
    await fs.writeJson(MANIFEST_PATH, { inventory, deleted }, { spaces: 2 });
    manifestLock = false;
}

async function loadIgnoreList() {
    const ignoreFilePath = path.join(process.cwd(), '.niyignore');
    if (await fs.pathExists(ignoreFilePath)) {
        const content = await fs.readFile(ignoreFilePath, 'utf-8');
        ignoreList = content.split('\n').map(line => line.trim()).filter(line => line && !line.startsWith('#'));
    }
    ignoreList.push('.niy_manifest.json', '.niy_trash');
}

function shouldIgnore(relPath) {
    return ignoreList.some(pattern => relPath === pattern || relPath.startsWith(pattern + '/') || relPath.includes('/' + pattern + '/'));
}

async function getFileInfo(fPath, oldMeta = null) {
    try {
        const stats = await fs.stat(fPath);
        if (stats.isDirectory()) return { isDir: true, mtime: stats.mtime.getTime() };
        if (oldMeta && !oldMeta.isDir && oldMeta.mtime === stats.mtime.getTime() && oldMeta.size === stats.size && oldMeta.hash) return oldMeta;

        const data = await fs.readFile(fPath);
        return { isDir: false, hash: crypto.createHash('md5').update(data).digest('hex'), mtime: stats.mtime.getTime(), size: stats.size };
    } catch (e) { return null; }
}

async function scanFolder() {
    const inv = {};
    const manifestLama = await loadManifest();
    try {
        const files = await fs.readdir(SYNC_DIR, { recursive: true });
        for (const f of files) {
            const rel = f.replace(/\\/g, '/');
            if (shouldIgnore(rel)) continue;
            const info = await getFileInfo(path.join(SYNC_DIR, f), manifestLama.inventory ? manifestLama.inventory[rel] : null);
            if (info) inv[rel] = info;
        }
    } catch (e) {}
    return inv;
}

// --- 4. CORE SENDER (EVENT LOOP OPTIMIZED) ---
async function broadcastFile(relPath, isRestore = false) {
    if (!relPath || typeof relPath !== 'string') return;
    const fPath = path.join(SYNC_DIR, relPath);
    if (!(await fs.pathExists(fPath))) return;
    const info = await getFileInfo(fPath);
    if (!info || info.isDir) return;

    connsRegistry.forEach(async (reg) => {
        if (!reg.socket.connected) return;
        let fd;
        try {
            fd = await fs.open(fPath, 'r');
            const totalChunks = Math.ceil(info.size / CHUNK_SIZE);
            reg.socket.emit("file-start", { name: relPath, totalChunks, hash: info.hash, mtime: info.mtime, size: info.size, isRestore });

            for (let i = 0; i < totalChunks; i++) {
                const buffer = Buffer.alloc(Math.min(CHUNK_SIZE, info.size - i * CHUNK_SIZE));
                await fs.read(fd, buffer, 0, buffer.length, i * CHUNK_SIZE);
                
                // Mencegah Event Loop Blocking agar koneksi tidak terputus (Lost Connect)
                await new Promise(resolve => setImmediate(() => {
                    reg.socket.emit("file-chunk", { name: relPath, index: i, data: buffer });
                    resolve();
                }));

                if (totalChunks > 5) drawProgress(relPath, (i + 1) / totalChunks);
            }
        } catch (e) {
            console.log(`${RED}[ERR] Broadcast gagal: ${e.message}${RESET}`);
        } finally {
            if (fd) await fs.close(fd);
        }
    });
}

// --- 5. NETWORK HANDLERS ---
function setupSync(socket, remoteIp) {
    const cIp = cleanIP(remoteIp);
    
    Promise.all([scanFolder(), loadManifest()]).then(([inv, m]) => {
        socket.emit("cek-inventori", { inv, deleted: m.deleted });
    });

    socket.on("cek-inventori", async (data) => {
        const invKita = await scanFolder();
        const mKita = await loadManifest();

        for (const [f, mSbrg] of Object.entries(data.inv)) {
            if (mKita.deleted[f] && mKita.deleted[f] > mSbrg.mtime) {
                socket.emit("hapus-item", { name: f }); 
                continue;
            }
            if (mSbrg.isDir) { if (!invKita[f]) await fs.ensureDir(path.join(SYNC_DIR, f)); }
            else if (!invKita[f] || (invKita[f].hash !== mSbrg.hash && mSbrg.mtime > invKita[f].mtime)) {
                socket.emit("minta-file", { name: f });
            }
        }

        for (const [f, timeHapusSbrg] of Object.entries(data.deleted || {})) {
            if (invKita[f] && invKita[f].mtime < timeHapusSbrg) {
                ignoreSync.set(f, Date.now() + 5000);
                if (await pindahKeSampah(f)) {
                    const m = await loadManifest();
                    m.deleted[f] = timeHapusSbrg;
                    await saveManifest(invKita, m.deleted);
                    logActivity("TRASHED", f, cIp);
                }
            }
        }
    });

    socket.on("file-start", (d) => incomingChunks.set(d.name, { chunks: [], total: d.totalChunks, hash: d.hash, mtime: d.mtime, received: 0, isRestore: d.isRestore }));

    socket.on("file-chunk", async (d) => {
        const entry = incomingChunks.get(d.name);
        if (!entry) return;
        entry.chunks[d.index] = d.data;
        entry.received++;
        if (entry.received === entry.total) {
            const fPath = path.join(SYNC_DIR, d.name);
            const infoLokal = await getFileInfo(fPath);
            ignoreSync.set(d.name, Date.now() + 5000);
            await fs.ensureDir(path.dirname(fPath));
            await fs.writeFile(fPath, Buffer.concat(entry.chunks));
            await fs.utimes(fPath, entry.mtime / 1000, entry.mtime / 1000);
            
            const inv = await scanFolder();
            const m = await loadManifest();
            if (m.deleted[d.name]) delete m.deleted[d.name];
            await saveManifest(inv, m.deleted);
            
            logActivity(entry.isRestore ? "RESTORED" : (infoLokal ? "EDITED" : "CREATED"), d.name, cIp);
            incomingChunks.delete(d.name);
        }
    });

    socket.on("minta-file", d => d && d.name && broadcastFile(d.name));
    socket.on("buat-folder", async d => { 
        if (!d || !d.name) return;
        ignoreSync.set(d.name, Date.now() + 3000); 
        await fs.ensureDir(path.join(SYNC_DIR, d.name)); 
    });

    socket.on("hapus-item", async d => {
        if (!d || !d.name) return;
        const fPath = path.join(SYNC_DIR, d.name);
        if (await fs.pathExists(fPath)) {
            ignoreSync.set(d.name, Date.now() + 5000);
            if (await pindahKeSampah(d.name)) {
                const m = await loadManifest();
                m.deleted[d.name] = Date.now();
                await saveManifest(await scanFolder(), m.deleted);
                logActivity("TRASHED", d.name, cIp);
            }
        }
    });
}

// --- 6. WATCHER LOGIC ---
const watcher = chokidar.watch(SYNC_DIR, { 
    persistent: true, ignoreInitial: true, 
    ignored: (p) => shouldIgnore(p.replace(/\\/g, '/').split(FOLDER_NAME + '/').pop()),
    awaitWriteFinish: { stabilityThreshold: 1000, pollInterval: 100 } 
});

watcher.on('all', async (event, fPath) => {
    const rel = fPath.replace(/\\/g, '/').split(FOLDER_NAME + '/').pop();
    if (ignoreSync.has(rel) && Date.now() < ignoreSync.get(rel)) return;

    if (event === 'addDir') {
        logActivity("DIR_CREATED", rel, MY_IP);
        connsRegistry.forEach(r => r.socket.emit("buat-folder", { name: rel }));
    } else if (event === 'add' || event === 'change') {
        const info = await getFileInfo(fPath);
        if (!info || info.isDir) return;

        let isMove = false;
        for (const [oldPath, oldHash] of pendingTrashQueue.entries()) {
            if (oldHash === info.hash && oldPath !== rel) {
                clearTimeout(pendingTrashQueue.get(oldPath + "_timer"));
                pendingTrashQueue.delete(oldPath);
                connsRegistry.forEach(r => r.socket.emit("hapus-item", { name: oldPath }));
                logActivity("MOVED", `${oldPath} -> ${rel}`, MY_IP);
                isMove = true; break;
            }
        }
        
        const m = await loadManifest();
        if (m.deleted[rel]) delete m.deleted[rel];
        await saveManifest(await scanFolder(), m.deleted);

        if (!isMove) logActivity(event === 'add' ? "CREATED" : "EDITED", rel, MY_IP);
        await broadcastFile(rel);
    } else if (event === 'unlink' || event === 'unlinkDir') {
        const lastHash = cacheHash.get(rel);
        if (lastHash && event === 'unlink') {
            pendingTrashQueue.set(rel, lastHash);
            const timer = setTimeout(async () => {
                if (pendingTrashQueue.has(rel)) {
                    logActivity("DELETED", rel, MY_IP);
                    if (await pindahKeSampah(rel)) {
                        const m = await loadManifest();
                        m.deleted[rel] = Date.now();
                        await saveManifest(await scanFolder(), m.deleted);
                        pendingTrashQueue.delete(rel);
                        connsRegistry.forEach(r => r.socket.emit("hapus-item", { name: rel }));
                    }
                }
            }, 5000);
            pendingTrashQueue.set(rel + "_timer", timer);
        } else {
            logActivity("DELETED", rel, MY_IP);
            const m = await loadManifest();
            m.deleted[rel] = Date.now();
            await saveManifest(await scanFolder(), m.deleted);
            connsRegistry.forEach(r => r.socket.emit("hapus-item", { name: rel }));
        }
    }
});

// --- 7. STARTUP & TUNED NETWORK ---
async function main() {
    await loadIgnoreList();
    renderHeader();
    await bersihkanSampahLama();

    const ioS = new Server(PORT, { 
        maxHttpBufferSize: 1e9,
        pingTimeout: 120000, // 2 Menit (Batas sabar nunggu jawaban)
        pingInterval: 30000, // 30 Detik (Cek detak jantung)
        connectTimeout: 45000,
        allowEIO3: true
    });

    ioS.on("connection", (s) => pasangListeners(s, s.handshake.address));

    try {
        bonjour.publish({ name: `Niy-${Math.random().toString(36).substring(7)}`, type: 'niysync', port: PORT });
        const browser = bonjour.find({ type: 'niysync' });
        browser.on('up', (s) => {
            const ip = cleanIP(s.addresses?.find(a => a.includes('.')) || s.referer?.address);
            if (!ip || LOCAL_IPS.has(ip) || connsRegistry.has(ip)) return;
            const sc = io(`http://${ip}:${s.port}`, { 
                reconnection: true, 
                reconnectionAttempts: Infinity, 
                timeout: 60000,
                pingTimeout: 120000
            }); 
            sc.on("connect", () => !connsRegistry.has(ip) && pasangListeners(sc, ip));
        });
    } catch (e) {}
    console.log(`${CYAN}Ketik "list-trash" atau "restore <ID>"${RESET}`);
}

// --- UTILITY FUNCTIONS ---
function pasangListeners(socket, remoteIp) {
    const cIp = cleanIP(remoteIp);
    socket.emit("auth-request", { token: AUTH_TOKEN, name: DEVICE_NAME });
    socket.on("auth-request", d => {
        if (d.name === DEVICE_NAME || d.token !== AUTH_TOKEN) return socket.disconnect();
        connsRegistry.set(cIp, { socket, name: d.name }); renderHeader(); setupSync(socket, cIp);
    });
    socket.on("auth-success", d => { connsRegistry.set(cIp, { socket, name: d.name }); renderHeader(); setupSync(socket, cIp); });
    socket.on("disconnect", () => {
        if (connsRegistry.has(cIp)) {
            const n = connsRegistry.get(cIp).name; connsRegistry.delete(cIp);
            console.log(`${RED}\nLOST CONNECT WITH: ${n}\n${RESET}`); renderHeader();
        }
    });
}

function cleanIP(ip) { return ip ? ip.replace(/^.*:/, '') : ''; }
function getMyIP() {
    const ifaces = os.networkInterfaces();
    for (const n in ifaces) for (const i of ifaces[n]) if (i.family === 'IPv4' && !i.internal) return i.address;
    return '127.0.0.1';
}
const LOCAL_IPS = (() => {
    const ips = new Set(['127.0.0.1']);
    const ifaces = os.networkInterfaces();
    for (const n in ifaces) for (const i of ifaces[n]) if (i.family === 'IPv4') ips.add(i.address);
    return ips;
})();
const MY_IP = getMyIP();

function renderHeader() {
    const names = Array.from(connsRegistry.values()).map(d => d.name).join(' - ') || 'None';
    console.log(`\n=======================================\nMY IP: ${MY_IP} (${DEVICE_NAME})\nCONNECTED WITH: ${names}\n=======================================`);
}

async function bersihkanSampahLama() {
    try {
        const files = await fs.readdir(TRASH_DIR);
        const limit = TRASH_MAX_DAYS * 24 * 60 * 60 * 1000;
        for (const f of files) { if ((Date.now() - (await fs.stat(path.join(TRASH_DIR, f))).mtimeMs) > limit) await fs.remove(path.join(TRASH_DIR, f)); }
    } catch (e) {}
}

async function pindahKeSampah(name) {
    const src = path.join(SYNC_DIR, name);
    if (!(await fs.pathExists(src))) return;
    const now = Date.now();
    const dest = path.join(TRASH_DIR, `${now}_${name.replace(/\//g, '___')}`);
    try { await fs.move(src, dest, { overwrite: true }); await fs.utimes(dest, now/1000, now/1000); return true; } catch (e) { return false; }
}

async function listTrash() {
    try {
        const files = await fs.readdir(TRASH_DIR);
        currentTrashMap = files.filter(f => f.includes('___')).sort((a, b) => b.split('_')[0] - a.split('_')[0]);
        console.log(`\n${CYAN}--- DAFTAR SAMPAH ---${RESET}`);
        currentTrashMap.forEach((f, idx) => console.log(`[${idx + 1}] ${f.split('_').slice(1).join('_').replace(/___/g, '/')}`));
    } catch (e) {}
}

async function restoreByInput(input) {
    const id = parseInt(input);
    const target = (!isNaN(id) && currentTrashMap[id - 1]) ? currentTrashMap[id - 1] : null;
    if (!target) return;
    const rel = target.split('_').slice(1).join('_').replace(/___/g, '/');
    const dest = path.join(SYNC_DIR, rel);
    try {
        await fs.ensureDir(path.dirname(dest));
        ignoreSync.set(rel, Date.now() + 5000);
        await fs.move(path.join(TRASH_DIR, target), dest);
        const inv = await scanFolder();
        const m = await loadManifest();
        if (m.deleted[rel]) delete m.deleted[rel];
        await saveManifest(inv, m.deleted);
        logActivity("RESTORED", rel, MY_IP);
        await broadcastFile(rel, true);
    } catch (e) {}
}

const rl = readline.createInterface({ input: process.stdin, output: process.stdout, terminal: false });
rl.on('line', (l) => {
    const line = l.trim();
    if (line === 'list-trash') listTrash();
    else if (line.startsWith('restore ')) restoreByInput(line.replace('restore ', ''));
});

main();
