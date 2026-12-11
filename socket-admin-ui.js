'use strict';

import { ref, shallowRef, computed, onMounted, onUnmounted } from 'vue';
import { io } from 'socket.io-client';

const MAX_EVENTS = 250;
const MAX_HISTORY_POINTS = 60; // 2 minutes at 2s intervals
const SESSION_KEY = 'socket_admin_ui_session_id';

function formatUptime(seconds) {
    const s = Math.max(0, Math.floor(Number(seconds) || 0));
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = s % 60;
    const parts = [];
    if (d > 0) parts.push(`${d}d`);
    if (h > 0 || d > 0) parts.push(`${h}h`);
    if (m > 0 || h > 0 || d > 0) parts.push(`${m}m`);
    parts.push(`${sec}s`);
    return parts.join(' ');
}

function formatBytes(bytes) {
    const b = Number(bytes) || 0;
    if (b < 1024) return `${b} B`;
    if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
    return `${(b / (1024 * 1024)).toFixed(2)} MB`;
}

function formatTime(ts) {
    try {
        const d = ts ? new Date(ts) : new Date();
        return d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
    } catch (e) {
        return '';
    }
}

function summarizePayload(args) {
    if (args == null) return '';
    try {
        const text = typeof args === 'string' ? args : JSON.stringify(args);
        return text.length > 260 ? text.slice(0, 260) + '…' : text;
    } catch (e) {
        return String(args);
    }
}

function eventBadgeClass(kind) {
    switch (kind) {
        case 'connected':
            return 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/40 dark:text-emerald-300';
        case 'disconnected':
            return 'bg-rose-100 text-rose-700 dark:bg-rose-900/40 dark:text-rose-300';
        case 'received':
            return 'bg-blue-100 text-blue-700 dark:bg-blue-900/40 dark:text-blue-300';
        case 'sent':
            return 'bg-teal-100 text-teal-700 dark:bg-teal-900/40 dark:text-teal-300';
        case 'room_joined':
            return 'bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300';
        case 'room_left':
            return 'bg-slate-200 text-slate-700 dark:bg-slate-800 dark:text-slate-300';
        default:
            return 'bg-slate-100 text-slate-600 dark:bg-slate-800 dark:text-slate-300';
    }
}

export default {
    setup() {
        const isDark = ref(document.documentElement.classList.contains('dark'));
        const activeTab = ref('overview');
        const sidebarOpen = ref(false);
        const connected = ref(false);
        const connecting = ref(false);
        const authError = ref('');
        const username = ref('admin');
        const password = ref('');
        const serverUrl = ref(window.location.origin);

        const socketRef = shallowRef(null);
        const serverStats = ref(null);
        const serversMap = ref(new Map());
        const socketsMap = ref(new Map());
        const selectedSocketKey = ref('');
        const events = ref([]);
        const eventsPaused = ref(false);
        const socketFilter = ref('');
        const eventFilter = ref('');
        const namespaceFilter = ref('ALL');
        const hidePrivateRooms = ref(false);
        const hoveredClientIdx = ref(-1);

        // Live telemetry history (updated every 2s from server_stats)
        const clientHistory = ref([]); // [{ ts, label, total, ws, polling }]
        const trafficHistory = ref([]); // [{ ts, label, received, sent, bytesIn, bytesOut }]
        const totals = ref({ received: 0, sent: 0, bytesIn: 0, bytesOut: 0 });
        let pendingReceived = 0;
        let pendingSent = 0;
        let eventSeq = 0;

        function toggleTheme() {
            isDark.value = !isDark.value;
            const mode = isDark.value ? 'dark' : 'light';
            document.documentElement.classList.toggle('dark', isDark.value);
            document.documentElement.style.colorScheme = mode;
            try {
                localStorage.setItem('socket_admin_theme', mode);
            } catch (e) {}
        }

        function setTab(tab) {
            activeTab.value = tab;
            sidebarOpen.value = false;
        }

        function inspectNamespace(nsp) {
            namespaceFilter.value = nsp;
            activeTab.value = 'sockets';
            sidebarOpen.value = false;
        }

        function pushEvent(kind, nsp, socketId, detail, timestamp) {
            if (kind === 'received') {
                pendingReceived++;
                totals.value.received++;
            } else if (kind === 'sent') {
                pendingSent++;
                totals.value.sent++;
            }
            if (eventsPaused.value) return;
            const entry = {
                _id: ++eventSeq,
                kind,
                nsp: nsp || '/',
                socketId: socketId || '',
                detail: summarizePayload(detail),
                time: formatTime(timestamp)
            };
            events.value = [entry, ...events.value].slice(0, MAX_EVENTS);
        }

        function updateSocketsMap(mutator) {
            const next = new Map(socketsMap.value);
            mutator(next);
            socketsMap.value = next;
        }

        function recordStatsTick(stats) {
            const now = Date.now();
            const label = formatTime(now);
            const total = Number(stats?.clientsCount ?? socketsMap.value.size);
            const polling = Number(stats?.pollingClientsCount ?? 0);
            const ws = Math.max(0, total - polling);

            if (stats?.serverId || stats?.hostname) {
                const key = String(stats.serverId || `${stats.hostname}:${stats.pid || 0}`);
                const nextServers = new Map(serversMap.value);
                nextServers.set(key, {
                    id: key,
                    hostname: stats.hostname || '—',
                    pid: stats.pid || '—',
                    uptime: Number(stats.uptime) || 0,
                    clientsCount: total,
                    pollingClientsCount: polling,
                    lastPing: label
                });
                serversMap.value = nextServers;
            }

            clientHistory.value = [
                ...clientHistory.value,
                { ts: now, label, total, ws, polling }
            ].slice(-MAX_HISTORY_POINTS);

            let bytesIn = 0;
            let bytesOut = 0;
            let aggReceived = 0;
            let aggSent = 0;
            if (Array.isArray(stats?.aggregatedEvents)) {
                for (const ev of stats.aggregatedEvents) {
                    const count = Number(ev?.count) || 0;
                    if (ev?.type === 'bytesIn') bytesIn += count;
                    else if (ev?.type === 'bytesOut') bytesOut += count;
                    else if (ev?.type === 'event_received' || ev?.type === 'packetsIn') aggReceived += count;
                    else if (ev?.type === 'event_sent' || ev?.type === 'packetsOut') aggSent += count;
                }
            }

            const tickReceived = Math.max(pendingReceived, aggReceived);
            const tickSent = Math.max(pendingSent, aggSent);
            pendingReceived = 0;
            pendingSent = 0;

            totals.value = {
                received: totals.value.received + Math.max(0, aggReceived - tickReceived),
                sent: totals.value.sent + Math.max(0, aggSent - tickSent),
                bytesIn: totals.value.bytesIn + bytesIn,
                bytesOut: totals.value.bytesOut + bytesOut
            };

            trafficHistory.value = [
                ...trafficHistory.value,
                { ts: now, label, received: tickReceived, sent: tickSent, bytesIn, bytesOut }
            ].slice(-30);
        }

        function disconnectAdmin(clearSession = true) {
            if (socketRef.value) {
                socketRef.value.removeAllListeners();
                socketRef.value.close();
                socketRef.value = null;
            }
            connected.value = false;
            connecting.value = false;
            if (clearSession) {
                try {
                    sessionStorage.removeItem(SESSION_KEY);
                } catch (e) {}
            }
        }

        function connectAdmin(authPayload = null) {
            disconnectAdmin(false);
            authError.value = '';
            connecting.value = true;

            const auth = authPayload || {
                username: username.value.trim() || 'admin',
                password: password.value
            };

            const base = String(serverUrl.value || window.location.origin).replace(/\/+$/, '');
            const sock = io(`${base}/admin`, {
                auth,
                transports: ['websocket', 'polling'],
                reconnection: true
            });
            socketRef.value = sock;

            sock.on('connect', () => {
                connected.value = true;
                connecting.value = false;
                authError.value = '';
            });

            sock.on('connect_error', (err) => {
                connected.value = false;
                connecting.value = false;
                const msg = err?.message || 'Connection failed';
                authError.value = msg;
                if (/invalid|auth|credential/i.test(msg)) {
                    try {
                        sessionStorage.removeItem(SESSION_KEY);
                    } catch (e) {}
                    sock.close();
                }
            });

            sock.on('disconnect', () => {
                connected.value = false;
            });

            sock.on('session', (sessionId) => {
                if (sessionId) {
                    try {
                        sessionStorage.setItem(SESSION_KEY, String(sessionId));
                    } catch (e) {}
                }
            });

            sock.on('server_stats', (stats) => {
                serverStats.value = stats || null;
                recordStatsTick(stats);
            });

            sock.on('all_sockets', (list) => {
                const next = new Map();
                for (const item of list || []) {
                    if (!item?.id) continue;
                    const key = `${item.nsp || '/'}:${item.id}`;
                    next.set(key, {
                        ...item,
                        nsp: item.nsp || '/',
                        rooms: Array.isArray(item.rooms) ? [...item.rooms] : []
                    });
                }
                socketsMap.value = next;
            });

            sock.on('socket_connected', (item, ts) => {
                if (!item?.id) return;
                const nsp = item.nsp || '/';
                updateSocketsMap((map) => {
                    map.set(`${nsp}:${item.id}`, {
                        ...item,
                        nsp,
                        rooms: Array.isArray(item.rooms) ? [...item.rooms] : []
                    });
                });
                pushEvent('connected', nsp, item.id, item.handshake?.address || item.transport || '', ts);
            });

            sock.on('socket_updated', (patch) => {
                if (!patch?.id) return;
                const nsp = patch.nsp || '/';
                const key = `${nsp}:${patch.id}`;
                updateSocketsMap((map) => {
                    const existing = map.get(key);
                    if (existing) {
                        map.set(key, { ...existing, ...patch });
                    }
                });
            });

            sock.on('socket_disconnected', (nsp, id, reason, ts) => {
                const ns = nsp || '/';
                const key = `${ns}:${id}`;
                updateSocketsMap((map) => {
                    map.delete(key);
                });
                if (selectedSocketKey.value === key) {
                    selectedSocketKey.value = '';
                }
                pushEvent('disconnected', ns, id, reason || '', ts);
            });

            sock.on('room_joined', (nsp, room, id, ts) => {
                const ns = nsp || '/';
                const key = `${ns}:${id}`;
                updateSocketsMap((map) => {
                    const existing = map.get(key);
                    if (existing && !existing.rooms.includes(room)) {
                        map.set(key, { ...existing, rooms: [...existing.rooms, room] });
                    }
                });
                pushEvent('room_joined', ns, id, room, ts);
            });

            sock.on('room_left', (nsp, room, id, ts) => {
                const ns = nsp || '/';
                const key = `${ns}:${id}`;
                updateSocketsMap((map) => {
                    const existing = map.get(key);
                    if (existing) {
                        map.set(key, { ...existing, rooms: existing.rooms.filter((r) => r !== room) });
                    }
                });
                pushEvent('room_left', ns, id, room, ts);
            });

            sock.on('event_received', (nsp, id, args, ts) => {
                pushEvent('received', nsp, id, args, ts);
            });

            sock.on('event_sent', (nsp, id, args, ts) => {
                pushEvent('sent', nsp, id, args, ts);
            });
        }

        function kickSocket(item) {
            if (!socketRef.value || !item?.id) return;
            socketRef.value.emit('_disconnect', item.nsp || '/', true, item.id);
        }

        function leaveRoom(nsp, room, socketId) {
            if (!socketRef.value) return;
            socketRef.value.emit('leave', nsp || '/', room, socketId);
        }

        function toggleSelectSocket(s) {
            const key = `${s.nsp}:${s.id}`;
            selectedSocketKey.value = selectedSocketKey.value === key ? '' : key;
        }

        const allSockets = computed(() => Array.from(socketsMap.value.values()));
        const serversList = computed(() => Array.from(serversMap.value.values()));

        const selectedSocket = computed(() =>
            selectedSocketKey.value ? (socketsMap.value.get(selectedSocketKey.value) || null) : null
        );

        const namespaces = computed(() => {
            const map = new Map();
            if (Array.isArray(serverStats.value?.namespaces)) {
                for (const ns of serverStats.value.namespaces) {
                    if (ns?.name) map.set(ns.name, Number(ns.socketsCount) || 0);
                }
            }
            for (const s of allSockets.value) {
                const n = s.nsp || '/';
                if (!map.has(n)) map.set(n, 0);
            }
            if (map.size === 0) map.set('/', 0);
            return Array.from(map.entries())
                .map(([name, count]) => ({ name, count }))
                .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
        });

        const totalClients = computed(() => Number(serverStats.value?.clientsCount ?? allSockets.value.length));
        const pollingCount = computed(() =>
            Number(serverStats.value?.pollingClientsCount ?? allSockets.value.filter((s) => s.transport === 'polling').length)
        );
        const wsCount = computed(() => Math.max(0, totalClients.value - pollingCount.value));

        const donutCircumference = 2 * Math.PI * 42;
        const donutMetrics = computed(() => {
            const total = totalClients.value;
            const wsRatio = total > 0 ? wsCount.value / total : 0;
            const pollRatio = total > 0 ? pollingCount.value / total : 0;
            return {
                wsPct: Math.round(wsRatio * 100),
                pollPct: Math.round(pollRatio * 100),
                wsDash: wsRatio * donutCircumference,
                pollDash: pollRatio * donutCircumference,
                pollOffset: -(wsRatio * donutCircumference)
            };
        });

        const clientsChart = computed(() => {
            const pts = clientHistory.value;
            const W = 640, H = 200, padL = 36, padR = 16, padT = 16, padB = 26;
            const plotW = W - padL - padR;
            const plotH = H - padT - padB;
            const maxVal = Math.max(4, ...pts.map((p) => p.total));
            const yMax = Math.ceil(maxVal / 2) * 2;

            const coords = pts.map((p, i) => {
                const x = pts.length <= 1 ? padL + plotW : padL + (i / (pts.length - 1)) * plotW;
                const y = padT + plotH - (p.total / yMax) * plotH;
                return { x: Number(x.toFixed(1)), y: Number(y.toFixed(1)), ...p };
            });

            const linePath = coords.map((c, i) => `${i === 0 ? 'M' : 'L'}${c.x},${c.y}`).join(' ');
            const areaPath = coords.length > 0
                ? `${linePath} L${coords[coords.length - 1].x},${padT + plotH} L${coords[0].x},${padT + plotH} Z`
                : '';

            const gridLines = [0, 0.25, 0.5, 0.75, 1].map((frac) => ({
                y: Number((padT + plotH - frac * plotH).toFixed(1)),
                label: Math.round(yMax * frac)
            }));

            return {
                W, H, padL, padT, padB, plotH,
                yMax,
                peak: pts.length ? Math.max(...pts.map((p) => p.total)) : 0,
                coords,
                linePath,
                areaPath,
                gridLines,
                firstLabel: pts[0]?.label || '',
                midLabel: pts.length > 2 ? pts[Math.floor(pts.length / 2)].label : '',
                lastLabel: pts[pts.length - 1]?.label || ''
            };
        });

        const hoveredClientPoint = computed(() => {
            const idx = hoveredClientIdx.value;
            const coords = clientsChart.value.coords;
            if (idx < 0 || idx >= coords.length) return null;
            return coords[idx];
        });

        const trafficChart = computed(() => {
            const pts = trafficHistory.value;
            const W = 640, H = 190, padL = 36, padR = 16, padT = 16, padB = 26;
            const plotW = W - padL - padR;
            const plotH = H - padT - padB;
            const maxVal = Math.max(4, ...pts.map((p) => Math.max(p.received, p.sent)));
            const yMax = Math.ceil(maxVal / 2) * 2;
            const slotW = plotW / Math.max(pts.length, 15);
            const barW = Math.max(3, Math.min(11, (slotW - 4) / 2));

            const bars = pts.map((p, i) => {
                const baseX = padL + i * slotW + (slotW - barW * 2 - 2) / 2;
                const recH = (p.received / yMax) * plotH;
                const sentH = (p.sent / yMax) * plotH;
                return {
                    key: p.ts,
                    label: p.label,
                    rx: Number(baseX.toFixed(1)),
                    ry: Number((padT + plotH - recH).toFixed(1)),
                    rh: Number(Math.max(p.received > 0 ? 2 : 0, recH).toFixed(1)),
                    sx: Number((baseX + barW + 2).toFixed(1)),
                    sy: Number((padT + plotH - sentH).toFixed(1)),
                    sh: Number(Math.max(p.sent > 0 ? 2 : 0, sentH).toFixed(1)),
                    bw: Number(barW.toFixed(1)),
                    received: p.received,
                    sent: p.sent
                };
            });

            const gridLines = [0, 0.5, 1].map((frac) => ({
                y: Number((padT + plotH - frac * plotH).toFixed(1)),
                label: Math.round(yMax * frac)
            }));

            return {
                W, H, padL, plotH, padT,
                bars,
                gridLines,
                firstLabel: pts[0]?.label || '',
                lastLabel: pts[pts.length - 1]?.label || ''
            };
        });

        const filteredSockets = computed(() => {
            const q = socketFilter.value.trim().toLowerCase();
            return allSockets.value.filter((s) => {
                if (namespaceFilter.value !== 'ALL' && (s.nsp || '/') !== namespaceFilter.value) {
                    return false;
                }
                if (!q) return true;
                return (
                    String(s.id || '').toLowerCase().includes(q) ||
                    String(s.handshake?.address || '').toLowerCase().includes(q) ||
                    String(s.transport || '').toLowerCase().includes(q) ||
                    (s.rooms || []).some((r) => String(r).toLowerCase().includes(q))
                );
            });
        });

        const roomsList = computed(() => {
            const map = new Map();
            for (const s of allSockets.value) {
                const nsp = s.nsp || '/';
                if (namespaceFilter.value !== 'ALL' && nsp !== namespaceFilter.value) continue;
                for (const room of s.rooms || []) {
                    const key = `${nsp}::${room}`;
                    if (!map.has(key)) {
                        map.set(key, { nsp, name: room, isPrivate: room === s.id, members: [] });
                    }
                    map.get(key).members.push(s.id);
                }
            }
            return Array.from(map.values()).sort((a, b) => {
                if (a.isPrivate !== b.isPrivate) return a.isPrivate ? 1 : -1;
                return b.members.length - a.members.length || a.name.localeCompare(b.name);
            });
        });

        const displayedRooms = computed(() =>
            hidePrivateRooms.value ? roomsList.value.filter((r) => !r.isPrivate) : roomsList.value
        );

        const publicRoomsCount = computed(() => roomsList.value.filter((r) => !r.isPrivate).length);

        const filteredEvents = computed(() => {
            const q = eventFilter.value.trim().toLowerCase();
            return events.value.filter((ev) => {
                if (namespaceFilter.value !== 'ALL' && ev.nsp !== namespaceFilter.value) return false;
                if (!q) return true;
                return (
                    ev.kind.includes(q) ||
                    ev.nsp.toLowerCase().includes(q) ||
                    ev.socketId.toLowerCase().includes(q) ||
                    ev.detail.toLowerCase().includes(q)
                );
            });
        });

        const pageTitle = computed(() => {
            switch (activeTab.value) {
                case 'overview': return 'Dashboard';
                case 'sockets': return 'Sockets';
                case 'rooms': return 'Rooms';
                case 'events': return 'Events';
                case 'servers': return 'Servers';
                default: return 'Dashboard';
            }
        });

        onMounted(() => {
            try {
                const savedSession = sessionStorage.getItem(SESSION_KEY);
                if (savedSession) {
                    connectAdmin({ sessionId: savedSession });
                }
            } catch (e) {}
        });

        onUnmounted(() => {
            disconnectAdmin(false);
        });

        return {
            isDark,
            toggleTheme,
            activeTab,
            setTab,
            sidebarOpen,
            inspectNamespace,
            pageTitle,
            connected,
            connecting,
            authError,
            username,
            password,
            serverUrl,
            connectAdmin,
            disconnectAdmin,
            serverStats,
            serversList,
            allSockets,
            selectedSocketKey,
            selectedSocket,
            toggleSelectSocket,
            namespaces,
            namespaceFilter,
            socketFilter,
            filteredSockets,
            roomsList,
            displayedRooms,
            publicRoomsCount,
            hidePrivateRooms,
            events,
            eventsPaused,
            eventFilter,
            filteredEvents,
            totalClients,
            wsCount,
            pollingCount,
            totals,
            donutCircumference,
            donutMetrics,
            clientsChart,
            hoveredClientIdx,
            hoveredClientPoint,
            trafficChart,
            kickSocket,
            leaveRoom,
            formatUptime,
            formatBytes,
            eventBadgeClass
        };
    },

    template: `
    <!-- Unauthenticated Login Screen -->
    <div v-if="!connected" class="min-h-screen flex flex-col bg-slate-100 text-[#213547] dark:bg-slate-950 dark:text-slate-100">
        <div class="flex items-center justify-between px-6 py-4">
            <div class="inline-flex items-center gap-2.5 text-sm font-medium">
                <span class="inline-flex h-7 w-7 items-center justify-center rounded-lg bg-[#42b883]/15 text-[#42b883]">
                    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="9"/><path d="M13 7l-4 5h4l-2 5"/></svg>
                </span>
                <span>Socket.IO Admin</span>
            </div>
            <button type="button" @click="toggleTheme()" :aria-label="isDark ? 'Switch to light mode' : 'Switch to dark mode'" class="inline-flex cursor-pointer items-center gap-px rounded-full border border-slate-300/80 bg-white p-[2px] transition hover:border-[#42b883] dark:border-white/15 dark:bg-slate-900">
                <span class="inline-flex h-[20px] w-[20px] items-center justify-center rounded-full" :class="!isDark ? 'bg-slate-100 text-amber-500 shadow-sm' : 'text-white/40'">
                    <svg viewBox="0 0 20 20" width="12" height="12" fill="currentColor"><path d="M10 2a.75.75 0 0 1 .75.75v1.5a.75.75 0 0 1-1.5 0v-1.5A.75.75 0 0 1 10 2zm0 13a.75.75 0 0 1 .75.75v1.5a.75.75 0 0 1-1.5 0v-1.5A.75.75 0 0 1 10 15zm8-5a.75.75 0 0 1-.75.75h-1.5a.75.75 0 0 1 0-1.5h1.5A.75.75 0 0 1 18 10zM5 10a.75.75 0 0 1-.75.75h-1.5a.75.75 0 0 1 0-1.5h1.5A.75.75 0 0 1 5 10zm10.536-4.536a.75.75 0 0 1 0 1.06l-1.06 1.061a.75.75 0 1 1-1.061-1.06l1.06-1.061a.75.75 0 0 1 1.061 0zM6.464 14.596a.75.75 0 0 1 0 1.06l-1.06 1.061a.75.75 0 1 1-1.061-1.06l1.06-1.061a.75.75 0 0 1 1.061 0zm8.132 1.061a.75.75 0 1 1-1.061 1.06l-1.06-1.06a.75.75 0 0 1 1.061-1.061l1.061 1.06zM5.465 5.464a.75.75 0 1 1-1.061 1.06L3.343 5.465a.75.75 0 0 1 1.061-1.061l1.06 1.06zM10 6.5a3.5 3.5 0 1 0 0 7 3.5 3.5 0 0 0 0-7z"/></svg>
                </span>
                <span class="inline-flex h-[20px] w-[20px] items-center justify-center rounded-full" :class="isDark ? 'bg-slate-800 text-[#42d392] shadow-sm' : 'text-slate-400'">
                    <svg viewBox="0 0 20 20" width="12" height="12" fill="currentColor"><path fill-rule="evenodd" d="M7.455 2.004a.75.75 0 0 1 .26.77 7 7 0 0 0 9.958 7.967.75.75 0 0 1 1.067.853A8.5 8.5 0 1 1 6.647 1.921a.75.75 0 0 1 .808.083z" clip-rule="evenodd"/></svg>
                </span>
            </button>
        </div>

        <div class="flex-1 flex items-center justify-center p-4">
            <div class="w-full max-w-md rounded-2xl border border-slate-200/90 bg-white p-7 shadow-xl dark:border-slate-800 dark:bg-slate-900">
                <div class="mb-6 flex items-center gap-3">
                    <div class="flex h-11 w-11 items-center justify-center rounded-xl bg-[#42b883]/15 text-[#42b883] dark:text-[#42d392]">
                        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="9"/><path d="M13 7l-4 5h4l-2 5"/></svg>
                    </div>
                    <div>
                        <h1 class="text-lg font-bold leading-tight">Socket.IO Admin UI</h1>
                        <p class="text-xs text-slate-500 dark:text-slate-400">Connect to <code class="font-mono">/admin</code> namespace</p>
                    </div>
                </div>
                <form @submit.prevent="connectAdmin()" class="flex flex-col gap-4">
                    <div>
                        <label class="block text-xs font-medium text-slate-600 dark:text-slate-300 mb-1.5">Server URL</label>
                        <input v-model="serverUrl" type="text" class="w-full rounded-xl border border-slate-300 bg-slate-50/50 px-3.5 py-2.5 text-sm focus:border-[#42b883] focus:outline-none dark:border-slate-700 dark:bg-slate-800" />
                    </div>
                    <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
                        <div>
                            <label class="block text-xs font-medium text-slate-600 dark:text-slate-300 mb-1.5">Username</label>
                            <input v-model="username" type="text" autocomplete="username" class="w-full rounded-xl border border-slate-300 bg-slate-50/50 px-3.5 py-2.5 text-sm focus:border-[#42b883] focus:outline-none dark:border-slate-700 dark:bg-slate-800" />
                        </div>
                        <div>
                            <label class="block text-xs font-medium text-slate-600 dark:text-slate-300 mb-1.5">Password</label>
                            <input v-model="password" type="password" autocomplete="current-password" class="w-full rounded-xl border border-slate-300 bg-slate-50/50 px-3.5 py-2.5 text-sm focus:border-[#42b883] focus:outline-none dark:border-slate-700 dark:bg-slate-800" />
                        </div>
                    </div>
                    <div v-if="authError" class="rounded-xl bg-rose-50 border border-rose-200 px-3.5 py-2.5 text-sm text-rose-700 dark:bg-rose-950/40 dark:border-rose-900 dark:text-rose-300">{{ authError }}</div>
                    <button type="submit" :disabled="connecting" class="mt-1 w-full rounded-xl bg-[#42b883] hover:bg-[#33a06f] px-4 py-2.5 text-sm font-medium text-white shadow-sm transition cursor-pointer disabled:opacity-50">
                        {{ connecting ? 'Connecting…' : 'Connect' }}
                    </button>
                </form>
            </div>
        </div>
    </div>

    <!-- Authenticated Dashboard Shell (admin.socket.io sidebar layout) -->
    <div v-else class="min-h-screen flex bg-slate-100 text-[#213547] dark:bg-slate-950 dark:text-slate-100">
        <!-- Mobile Backdrop -->
        <div v-if="sidebarOpen" @click="sidebarOpen = false" class="fixed inset-0 z-40 bg-black/40 md:hidden"></div>

        <!-- Left Navigation Sidebar -->
        <aside class="fixed inset-y-0 left-0 z-50 w-60 flex flex-col border-r border-slate-200 bg-white transition-transform duration-200 dark:border-slate-800 dark:bg-slate-900 md:static md:translate-x-0"
            :class="sidebarOpen ? 'translate-x-0' : '-translate-x-full'">
            <!-- Brand -->
            <div class="flex h-14 items-center gap-2.5 border-b border-slate-200 px-4 dark:border-slate-800">
                <span class="inline-flex h-8 w-8 items-center justify-center rounded-lg bg-[#42b883]/15 text-[#42b883] dark:text-[#42d392]">
                    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="9"/><path d="M13 7l-4 5h4l-2 5"/></svg>
                </span>
                <div class="min-w-0">
                    <div class="text-sm font-bold leading-tight truncate">Socket.IO Admin</div>
                    <div class="text-[11px] text-slate-400 truncate">Vue 3 Dashboard</div>
                </div>
            </div>

            <!-- Nav Links -->
            <nav class="flex-1 space-y-1 p-3 overflow-y-auto">
                <button type="button" @click="setTab('overview')"
                    class="w-full flex items-center justify-between rounded-xl px-3 py-2.5 text-sm font-medium transition cursor-pointer"
                    :class="activeTab === 'overview' ? 'bg-[#42b883]/12 text-[#2f9c6d] dark:bg-[#42b883]/15 dark:text-[#42d392]' : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800/70'">
                    <span class="inline-flex items-center gap-2.5">
                        <svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="3" width="7" height="9" rx="1"/><rect x="14" y="3" width="7" height="5" rx="1"/><rect x="14" y="12" width="7" height="9" rx="1"/><rect x="3" y="16" width="7" height="5" rx="1"/></svg>
                        Dashboard
                    </span>
                </button>

                <button type="button" @click="setTab('sockets')"
                    class="w-full flex items-center justify-between rounded-xl px-3 py-2.5 text-sm font-medium transition cursor-pointer"
                    :class="activeTab === 'sockets' ? 'bg-[#42b883]/12 text-[#2f9c6d] dark:bg-[#42b883]/15 dark:text-[#42d392]' : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800/70'">
                    <span class="inline-flex items-center gap-2.5">
                        <svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 22v-5"/><path d="M9 8V2"/><path d="M15 8V2"/><path d="M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z"/></svg>
                        Sockets
                    </span>
                    <span class="rounded-full bg-slate-100 px-2 py-0.5 text-xs font-mono text-slate-600 dark:bg-slate-800 dark:text-slate-300">{{ allSockets.length }}</span>
                </button>

                <button type="button" @click="setTab('rooms')"
                    class="w-full flex items-center justify-between rounded-xl px-3 py-2.5 text-sm font-medium transition cursor-pointer"
                    :class="activeTab === 'rooms' ? 'bg-[#42b883]/12 text-[#2f9c6d] dark:bg-[#42b883]/15 dark:text-[#42d392]' : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800/70'">
                    <span class="inline-flex items-center gap-2.5">
                        <svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 21h18"/><path d="M5 21V7l8-4v18"/><path d="M19 21V11l-6-4"/></svg>
                        Rooms
                    </span>
                    <span class="rounded-full bg-slate-100 px-2 py-0.5 text-xs font-mono text-slate-600 dark:bg-slate-800 dark:text-slate-300">{{ roomsList.length }}</span>
                </button>

                <button type="button" @click="setTab('events')"
                    class="w-full flex items-center justify-between rounded-xl px-3 py-2.5 text-sm font-medium transition cursor-pointer"
                    :class="activeTab === 'events' ? 'bg-[#42b883]/12 text-[#2f9c6d] dark:bg-[#42b883]/15 dark:text-[#42d392]' : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800/70'">
                    <span class="inline-flex items-center gap-2.5">
                        <svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>
                        Events
                    </span>
                    <span class="rounded-full bg-slate-100 px-2 py-0.5 text-xs font-mono text-slate-600 dark:bg-slate-800 dark:text-slate-300">{{ events.length }}</span>
                </button>

                <button type="button" @click="setTab('servers')"
                    class="w-full flex items-center justify-between rounded-xl px-3 py-2.5 text-sm font-medium transition cursor-pointer"
                    :class="activeTab === 'servers' ? 'bg-[#42b883]/12 text-[#2f9c6d] dark:bg-[#42b883]/15 dark:text-[#42d392]' : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800/70'">
                    <span class="inline-flex items-center gap-2.5">
                        <svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2"><rect x="2" y="3" width="20" height="7" rx="2"/><rect x="2" y="14" width="20" height="7" rx="2"/><line x1="6" y1="6.5" x2="6.01" y2="6.5"/><line x1="6" y1="17.5" x2="6.01" y2="17.5"/></svg>
                        Servers
                    </span>
                    <span class="rounded-full bg-slate-100 px-2 py-0.5 text-xs font-mono text-slate-600 dark:bg-slate-800 dark:text-slate-300">{{ serversList.length || 1 }}</span>
                </button>
            </nav>

            <!-- Connection Status Footer -->
            <div class="border-t border-slate-200 p-3 space-y-2.5 dark:border-slate-800">
                <div class="rounded-xl bg-slate-50 px-3 py-2 dark:bg-slate-800/70">
                    <div class="flex items-center gap-2 text-xs font-medium text-emerald-700 dark:text-emerald-300">
                        <span class="h-2 w-2 rounded-full bg-[#42b883] animate-pulse"></span>
                        Connected
                    </div>
                    <div class="mt-0.5 text-[11px] font-mono text-slate-400 truncate" :title="serverUrl">{{ serverUrl }}</div>
                </div>
                <button type="button" @click="disconnectAdmin(true)" class="w-full rounded-xl border border-rose-200 px-3 py-2 text-xs font-medium text-rose-600 hover:bg-rose-50 transition dark:border-rose-900/70 dark:text-rose-400 dark:hover:bg-rose-950/40 cursor-pointer">
                    Disconnect
                </button>
            </div>
        </aside>

        <!-- Main Workspace Column -->
        <div class="flex-1 min-w-0 flex flex-col">
            <!-- Top App Bar -->
            <header class="sticky top-0 z-30 h-14 flex items-center justify-between gap-3 border-b border-slate-200 bg-white/95 backdrop-blur px-4 md:px-6 dark:border-slate-800 dark:bg-slate-900/95">
                <div class="flex items-center gap-3 min-w-0">
                    <button type="button" @click="sidebarOpen = !sidebarOpen" class="md:hidden inline-flex h-9 w-9 items-center justify-center rounded-lg border border-slate-200 text-slate-600 dark:border-slate-700 dark:text-slate-300 cursor-pointer" aria-label="Toggle navigation">
                        <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><line x1="3" y1="6" x2="21" y2="6"/><line x1="3" y1="12" x2="21" y2="12"/><line x1="3" y1="18" x2="21" y2="18"/></svg>
                    </button>
                    <h1 class="text-base font-bold truncate">{{ pageTitle }}</h1>
                    <span class="hidden sm:inline-flex items-center gap-1.5 rounded-full bg-emerald-50 px-2.5 py-0.5 text-xs font-medium text-emerald-700 dark:bg-emerald-950/60 dark:text-emerald-300">
                        <span class="h-1.5 w-1.5 rounded-full bg-[#42b883] animate-pulse"></span>
                        Live
                    </span>
                </div>

                <div class="flex items-center gap-3">
                    <div class="flex items-center gap-1.5">
                        <span class="hidden sm:inline text-xs text-slate-400">Namespace:</span>
                        <select v-model="namespaceFilter" class="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs font-mono dark:border-slate-700 dark:bg-slate-800">
                            <option value="ALL">All ({{ namespaces.length }})</option>
                            <option v-for="ns in namespaces" :key="ns.name" :value="ns.name">{{ ns.name }} ({{ ns.count }})</option>
                        </select>
                    </div>
                    <button type="button" @click="toggleTheme()" :aria-label="isDark ? 'Switch to light mode' : 'Switch to dark mode'" class="inline-flex shrink-0 cursor-pointer items-center gap-px rounded-full border border-slate-300/80 bg-slate-100 p-[2px] transition hover:border-[#42b883] dark:border-white/15 dark:bg-[#2f2f2f]">
                        <span class="inline-flex h-[20px] w-[20px] items-center justify-center rounded-full" :class="!isDark ? 'bg-white text-amber-500 shadow-sm' : 'text-white/40'">
                            <svg viewBox="0 0 20 20" width="12" height="12" fill="currentColor"><path d="M10 2a.75.75 0 0 1 .75.75v1.5a.75.75 0 0 1-1.5 0v-1.5A.75.75 0 0 1 10 2zm0 13a.75.75 0 0 1 .75.75v1.5a.75.75 0 0 1-1.5 0v-1.5A.75.75 0 0 1 10 15zm8-5a.75.75 0 0 1-.75.75h-1.5a.75.75 0 0 1 0-1.5h1.5A.75.75 0 0 1 18 10zM5 10a.75.75 0 0 1-.75.75h-1.5a.75.75 0 0 1 0-1.5h1.5A.75.75 0 0 1 5 10zm10.536-4.536a.75.75 0 0 1 0 1.06l-1.06 1.061a.75.75 0 1 1-1.061-1.06l1.06-1.061a.75.75 0 0 1 1.061 0zM6.464 14.596a.75.75 0 0 1 0 1.06l-1.06 1.061a.75.75 0 1 1-1.061-1.06l1.06-1.061a.75.75 0 0 1 1.061 0zm8.132 1.061a.75.75 0 1 1-1.061 1.06l-1.06-1.06a.75.75 0 0 1 1.061-1.061l1.061 1.06zM5.465 5.464a.75.75 0 1 1-1.061 1.06L3.343 5.465a.75.75 0 0 1 1.061-1.061l1.06 1.06zM10 6.5a3.5 3.5 0 1 0 0 7 3.5 3.5 0 0 0 0-7z"/></svg>
                        </span>
                        <span class="inline-flex h-[20px] w-[20px] items-center justify-center rounded-full" :class="isDark ? 'bg-[#1a1a1a] text-[#42d392] shadow-sm' : 'text-slate-400'">
                            <svg viewBox="0 0 20 20" width="12" height="12" fill="currentColor"><path fill-rule="evenodd" d="M7.455 2.004a.75.75 0 0 1 .26.77 7 7 0 0 0 9.958 7.967.75.75 0 0 1 1.067.853A8.5 8.5 0 1 1 6.647 1.921a.75.75 0 0 1 .808.083z" clip-rule="evenodd"/></svg>
                        </span>
                    </button>
                </div>
            </header>

            <!-- Content Area -->
            <main class="flex-1 p-4 md:p-6 max-w-7xl w-full mx-auto">
                <!-- OVERVIEW / DASHBOARD -->
                <section v-if="activeTab === 'overview'" class="space-y-5">
                    <!-- KPI Cards -->
                    <div class="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
                        <div class="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="flex items-center justify-between">
                                <span class="text-xs font-medium text-slate-500 dark:text-slate-400">Connected Clients</span>
                                <span class="inline-flex h-8 w-8 items-center justify-center rounded-lg bg-emerald-50 text-[#42b883] dark:bg-emerald-950/60 dark:text-[#42d392]">
                                    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M22 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/></svg>
                                </span>
                            </div>
                            <div class="mt-2 flex items-baseline gap-2">
                                <span class="text-3xl font-bold text-[#42b883] dark:text-[#42d392]">{{ totalClients }}</span>
                                <span class="text-xs text-slate-400">peak {{ clientsChart.peak }}</span>
                            </div>
                            <div class="mt-1 text-[11px] text-slate-400">{{ donutMetrics.wsPct }}% WebSocket · {{ donutMetrics.pollPct }}% Polling</div>
                        </div>

                        <div class="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="flex items-center justify-between">
                                <span class="text-xs font-medium text-slate-500 dark:text-slate-400">Active Rooms</span>
                                <span class="inline-flex h-8 w-8 items-center justify-center rounded-lg bg-amber-50 text-amber-600 dark:bg-amber-950/50 dark:text-amber-400">
                                    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 21h18"/><path d="M5 21V7l8-4v18"/><path d="M19 21V11l-6-4"/></svg>
                                </span>
                            </div>
                            <div class="mt-2 flex items-baseline gap-2">
                                <span class="text-3xl font-bold">{{ roomsList.length }}</span>
                                <span class="text-xs text-slate-400">{{ publicRoomsCount }} public</span>
                            </div>
                            <div class="mt-1 text-[11px] text-slate-400">{{ namespaces.length }} namespace{{ namespaces.length === 1 ? '' : 's' }}</div>
                        </div>

                        <div class="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="flex items-center justify-between">
                                <span class="text-xs font-medium text-slate-500 dark:text-slate-400">Events (In / Out)</span>
                                <span class="inline-flex h-8 w-8 items-center justify-center rounded-lg bg-blue-50 text-blue-600 dark:bg-blue-950/50 dark:text-blue-400">
                                    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>
                                </span>
                            </div>
                            <div class="mt-2 text-2xl font-bold">
                                <span class="text-blue-600 dark:text-blue-400">{{ totals.received }}</span>
                                <span class="text-slate-400 text-base font-normal"> / </span>
                                <span class="text-[#42b883] dark:text-[#42d392]">{{ totals.sent }}</span>
                            </div>
                            <div class="mt-1 text-[11px] text-slate-400">{{ formatBytes(totals.bytesIn) }} in · {{ formatBytes(totals.bytesOut) }} out</div>
                        </div>

                        <div class="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="flex items-center justify-between">
                                <span class="text-xs font-medium text-slate-500 dark:text-slate-400">Server Uptime</span>
                                <span class="inline-flex h-8 w-8 items-center justify-center rounded-lg bg-violet-50 text-violet-600 dark:bg-violet-950/50 dark:text-violet-400">
                                    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="9"/><polyline points="12 7 12 12 15 15"/></svg>
                                </span>
                            </div>
                            <div class="mt-2 text-2xl font-bold">{{ serverStats ? formatUptime(serverStats.uptime) : '—' }}</div>
                            <div class="mt-1 text-[11px] text-slate-400 truncate">{{ serverStats?.hostname || '—' }} · PID {{ serverStats?.pid || '—' }}</div>
                        </div>
                    </div>

                    <!-- Charts Row 1: Clients Area Chart + Transport Donut -->
                    <div class="grid grid-cols-1 lg:grid-cols-3 gap-5">
                        <div class="lg:col-span-2 rounded-2xl border border-slate-200/90 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="flex items-center justify-between mb-3">
                                <div>
                                    <h2 class="text-sm font-bold">Clients Overview</h2>
                                    <p class="text-xs text-slate-400">Connected clients over the last 2 minutes (2s interval)</p>
                                </div>
                                <div v-if="hoveredClientPoint" class="rounded-lg bg-slate-100 px-2.5 py-1 text-xs font-mono dark:bg-slate-800">
                                    {{ hoveredClientPoint.label }} · <span class="text-[#42b883] font-bold">{{ hoveredClientPoint.total }}</span>
                                    (WS {{ hoveredClientPoint.ws }}, Poll {{ hoveredClientPoint.polling }})
                                </div>
                                <span v-else class="text-xs font-mono text-slate-400">Now: {{ totalClients }}</span>
                            </div>
                            <svg :viewBox="'0 0 ' + clientsChart.W + ' ' + clientsChart.H" class="w-full h-[200px] overflow-visible" @mouseleave="hoveredClientIdx = -1">
                                <defs>
                                    <linearGradient id="clientsAreaGrad" x1="0" y1="0" x2="0" y2="1">
                                        <stop offset="0%" stop-color="#42b883" stop-opacity="0.30" />
                                        <stop offset="100%" stop-color="#42b883" stop-opacity="0.01" />
                                    </linearGradient>
                                </defs>
                                <g v-for="g in clientsChart.gridLines" :key="'cg-' + g.y">
                                    <line :x1="clientsChart.padL" :y1="g.y" :x2="clientsChart.W - 16" :y2="g.y" class="stroke-slate-200 dark:stroke-slate-800" stroke-dasharray="3,3" stroke-width="1" />
                                    <text :x="clientsChart.padL - 8" :y="g.y + 4" text-anchor="end" class="fill-slate-400 text-[10px] font-mono">{{ g.label }}</text>
                                </g>
                                <path v-if="clientsChart.areaPath" :d="clientsChart.areaPath" fill="url(#clientsAreaGrad)" />
                                <path v-if="clientsChart.linePath" :d="clientsChart.linePath" fill="none" stroke="#42b883" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round" />
                                <!-- Interactive hover points -->
                                <g v-for="(c, idx) in clientsChart.coords" :key="'pt-' + c.ts">
                                    <circle :cx="c.x" :cy="c.y" r="8" fill="transparent" class="cursor-pointer" @mouseenter="hoveredClientIdx = idx" />
                                    <circle v-if="hoveredClientIdx === idx || idx === clientsChart.coords.length - 1"
                                        :cx="c.x" :cy="c.y" :r="hoveredClientIdx === idx ? 4.5 : 3.5" fill="#42b883" class="stroke-white dark:stroke-slate-900 pointer-events-none" stroke-width="2" />
                                </g>
                                <text :x="clientsChart.padL" :y="clientsChart.H - 4" class="fill-slate-400 text-[10px] font-mono">{{ clientsChart.firstLabel }}</text>
                                <text v-if="clientsChart.midLabel" :x="clientsChart.W / 2" :y="clientsChart.H - 4" text-anchor="middle" class="fill-slate-400 text-[10px] font-mono">{{ clientsChart.midLabel }}</text>
                                <text :x="clientsChart.W - 16" :y="clientsChart.H - 4" text-anchor="end" class="fill-slate-400 text-[10px] font-mono">{{ clientsChart.lastLabel }}</text>
                            </svg>
                        </div>

                        <div class="rounded-2xl border border-slate-200/90 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900 flex flex-col justify-between">
                            <div>
                                <h2 class="text-sm font-bold">Transport</h2>
                                <p class="text-xs text-slate-400">WebSocket vs HTTP Long-Polling</p>
                            </div>
                            <div class="flex items-center justify-center my-2">
                                <svg viewBox="0 0 120 120" class="w-44 h-44">
                                    <circle cx="60" cy="60" r="42" fill="none" class="stroke-slate-200 dark:stroke-slate-800" stroke-width="14" />
                                    <circle v-if="totalClients > 0" cx="60" cy="60" r="42" fill="none" stroke="#42b883" stroke-width="14"
                                        :stroke-dasharray="donutMetrics.wsDash + ' ' + donutCircumference"
                                        transform="rotate(-90 60 60)" class="transition-all duration-300" />
                                    <circle v-if="pollingCount > 0" cx="60" cy="60" r="42" fill="none" stroke="#f59e0b" stroke-width="14"
                                        :stroke-dasharray="donutMetrics.pollDash + ' ' + donutCircumference"
                                        :stroke-dashoffset="donutMetrics.pollOffset"
                                        transform="rotate(-90 60 60)" class="transition-all duration-300" />
                                    <text x="60" y="57" text-anchor="middle" class="fill-[#213547] dark:fill-white text-[22px] font-bold">{{ totalClients }}</text>
                                    <text x="60" y="72" text-anchor="middle" class="fill-slate-400 text-[10px]">clients</text>
                                </svg>
                            </div>
                            <div class="space-y-2 text-xs">
                                <div class="flex items-center justify-between rounded-xl bg-slate-50 px-3 py-2 dark:bg-slate-800/70">
                                    <span class="inline-flex items-center gap-2"><span class="h-2.5 w-2.5 rounded-full bg-[#42b883]"></span>WebSocket</span>
                                    <span class="font-mono font-bold">{{ wsCount }} <span class="text-slate-400 font-normal">({{ donutMetrics.wsPct }}%)</span></span>
                                </div>
                                <div class="flex items-center justify-between rounded-xl bg-slate-50 px-3 py-2 dark:bg-slate-800/70">
                                    <span class="inline-flex items-center gap-2"><span class="h-2.5 w-2.5 rounded-full bg-amber-500"></span>HTTP Long-Polling</span>
                                    <span class="font-mono font-bold">{{ pollingCount }} <span class="text-slate-400 font-normal">({{ donutMetrics.pollPct }}%)</span></span>
                                </div>
                            </div>
                        </div>
                    </div>

                    <!-- Charts Row 2: Event Throughput + Namespaces -->
                    <div class="grid grid-cols-1 lg:grid-cols-3 gap-5">
                        <div class="lg:col-span-2 rounded-2xl border border-slate-200/90 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="flex items-center justify-between mb-3">
                                <div>
                                    <h2 class="text-sm font-bold">Event Throughput</h2>
                                    <p class="text-xs text-slate-400">Events received vs sent per 2s tick</p>
                                </div>
                                <div class="flex items-center gap-4 text-xs">
                                    <span class="inline-flex items-center gap-1.5"><span class="h-2.5 w-2.5 rounded-sm bg-blue-500"></span>Received</span>
                                    <span class="inline-flex items-center gap-1.5"><span class="h-2.5 w-2.5 rounded-sm bg-[#42b883]"></span>Sent</span>
                                </div>
                            </div>
                            <svg :viewBox="'0 0 ' + trafficChart.W + ' ' + trafficChart.H" class="w-full h-[185px] overflow-visible">
                                <g v-for="g in trafficChart.gridLines" :key="'tg-' + g.y">
                                    <line :x1="trafficChart.padL" :y1="g.y" :x2="trafficChart.W - 16" :y2="g.y" class="stroke-slate-200 dark:stroke-slate-800" stroke-dasharray="3,3" stroke-width="1" />
                                    <text :x="trafficChart.padL - 8" :y="g.y + 4" text-anchor="end" class="fill-slate-400 text-[10px] font-mono">{{ g.label }}</text>
                                </g>
                                <g v-for="b in trafficChart.bars" :key="b.key">
                                    <rect v-if="b.rh > 0" :x="b.rx" :y="b.ry" :width="b.bw" :height="b.rh" rx="2" fill="#3b82f6">
                                        <title>{{ b.label }} — Received: {{ b.received }}</title>
                                    </rect>
                                    <rect v-if="b.sh > 0" :x="b.sx" :y="b.sy" :width="b.bw" :height="b.sh" rx="2" fill="#42b883">
                                        <title>{{ b.label }} — Sent: {{ b.sent }}</title>
                                    </rect>
                                </g>
                                <text :x="trafficChart.padL" :y="trafficChart.H - 4" class="fill-slate-400 text-[10px] font-mono">{{ trafficChart.firstLabel }}</text>
                                <text :x="trafficChart.W - 16" :y="trafficChart.H - 4" text-anchor="end" class="fill-slate-400 text-[10px] font-mono">{{ trafficChart.lastLabel }}</text>
                            </svg>
                        </div>

                        <div class="rounded-2xl border border-slate-200/90 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                            <div class="mb-3">
                                <h2 class="text-sm font-bold">Namespaces</h2>
                                <p class="text-xs text-slate-400">Click a namespace to inspect its sockets</p>
                            </div>
                            <div class="space-y-3">
                                <button v-for="ns in namespaces" :key="ns.name" type="button" @click="inspectNamespace(ns.name)"
                                    class="w-full text-left rounded-xl p-2 -mx-2 hover:bg-slate-50 dark:hover:bg-slate-800/60 transition cursor-pointer">
                                    <div class="flex items-center justify-between text-xs mb-1.5">
                                        <span class="font-mono font-medium">{{ ns.name }}</span>
                                        <span class="font-mono text-slate-500 dark:text-slate-400">{{ ns.count }} sockets</span>
                                    </div>
                                    <div class="h-2 w-full rounded-full bg-slate-100 dark:bg-slate-800 overflow-hidden">
                                        <div class="h-full rounded-full bg-[#42b883] transition-all duration-300" :style="{ width: (totalClients > 0 ? Math.min(100, Math.round((ns.count / Math.max(1, totalClients)) * 100)) : 0) + '%' }"></div>
                                    </div>
                                </button>
                            </div>
                        </div>
                    </div>
                </section>

                <!-- SOCKETS -->
                <section v-else-if="activeTab === 'sockets'" class="space-y-4">
                    <div class="flex flex-wrap items-center gap-3">
                        <input v-model="socketFilter" type="text" placeholder="Search by Socket ID, IP, transport, or room…" class="flex-1 min-w-[240px] rounded-xl border border-slate-200 bg-white px-3.5 py-2 text-sm shadow-sm focus:border-[#42b883] focus:outline-none dark:border-slate-800 dark:bg-slate-900" />
                    </div>

                    <div class="overflow-x-auto rounded-2xl border border-slate-200/90 bg-white shadow-sm dark:border-slate-800 dark:bg-slate-900">
                        <table class="w-full text-left text-sm">
                            <thead class="border-b border-slate-200 bg-slate-50 text-xs uppercase text-slate-500 dark:border-slate-800 dark:bg-slate-800/60 dark:text-slate-400">
                                <tr>
                                    <th class="px-4 py-3">Socket ID</th>
                                    <th class="px-4 py-3">Namespace</th>
                                    <th class="px-4 py-3">Transport</th>
                                    <th class="px-4 py-3">IP Address</th>
                                    <th class="px-4 py-3">Rooms</th>
                                    <th class="px-4 py-3 text-right">Actions</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-slate-100 dark:divide-slate-800">
                                <tr v-for="s in filteredSockets" :key="s.nsp + ':' + s.id" @click="toggleSelectSocket(s)" class="cursor-pointer hover:bg-slate-50 dark:hover:bg-slate-800/40" :class="selectedSocketKey === (s.nsp + ':' + s.id) ? 'bg-emerald-50/70 dark:bg-emerald-950/25' : ''">
                                    <td class="px-4 py-2.5 font-mono text-xs">{{ s.id }}</td>
                                    <td class="px-4 py-2.5 font-mono text-xs">{{ s.nsp }}</td>
                                    <td class="px-4 py-2.5">
                                        <span class="rounded-full px-2.5 py-0.5 text-xs font-medium" :class="s.transport === 'websocket' ? 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/40 dark:text-emerald-300' : 'bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300'">{{ s.transport || '—' }}</span>
                                    </td>
                                    <td class="px-4 py-2.5 font-mono text-xs">{{ s.handshake?.address || '—' }}</td>
                                    <td class="px-4 py-2.5">
                                        <div class="flex flex-wrap gap-1">
                                            <span v-for="r in (s.rooms || []).filter(r => r !== s.id)" :key="r" class="rounded-md bg-slate-100 px-1.5 py-0.5 font-mono text-xs dark:bg-slate-800">{{ r }}</span>
                                        </div>
                                    </td>
                                    <td class="px-4 py-2.5 text-right">
                                        <button type="button" @click.stop="kickSocket(s)" class="rounded-lg border border-rose-200 px-2.5 py-1 text-xs font-medium text-rose-600 hover:bg-rose-50 dark:border-rose-900 dark:text-rose-400 dark:hover:bg-rose-950/40 cursor-pointer">Disconnect</button>
                                    </td>
                                </tr>
                                <tr v-if="filteredSockets.length === 0">
                                    <td colspan="6" class="px-4 py-10 text-center text-slate-400">No sockets match the current filter.</td>
                                </tr>
                            </tbody>
                        </table>
                    </div>

                    <!-- Socket Inspector -->
                    <div v-if="selectedSocket" class="rounded-2xl border border-slate-200/90 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
                        <div class="flex items-center justify-between mb-3">
                            <h3 class="text-sm font-bold">Socket Details · <span class="font-mono text-[#42b883] dark:text-[#42d392]">{{ selectedSocket.id }}</span></h3>
                            <button type="button" @click="selectedSocketKey = ''" class="rounded-lg border border-slate-200 px-2.5 py-1 text-xs font-medium text-slate-600 hover:bg-slate-50 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800 cursor-pointer">Close</button>
                        </div>
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-4 text-xs">
                            <div>
                                <div class="font-medium text-slate-500 mb-1.5">Handshake</div>
                                <pre class="overflow-x-auto rounded-xl bg-slate-50 p-3 font-mono text-[11px] dark:bg-slate-950">{{ JSON.stringify(selectedSocket.handshake || {}, null, 2) }}</pre>
                            </div>
                            <div>
                                <div class="font-medium text-slate-500 mb-1.5">Data &amp; Rooms</div>
                                <pre class="overflow-x-auto rounded-xl bg-slate-50 p-3 font-mono text-[11px] dark:bg-slate-950">{{ JSON.stringify({ nsp: selectedSocket.nsp, transport: selectedSocket.transport, rooms: selectedSocket.rooms, data: selectedSocket.data }, null, 2) }}</pre>
                            </div>
                        </div>
                    </div>
                </section>

                <!-- ROOMS -->
                <section v-else-if="activeTab === 'rooms'" class="space-y-4">
                    <div class="flex items-center justify-between">
                        <label class="inline-flex items-center gap-2 text-sm text-slate-600 dark:text-slate-300 cursor-pointer select-none">
                            <input v-model="hidePrivateRooms" type="checkbox" class="rounded border-slate-300 text-[#42b883]" />
                            Hide private rooms (socket IDs)
                        </label>
                        <span class="text-xs text-slate-400">Showing {{ displayedRooms.length }} of {{ roomsList.length }}</span>
                    </div>
                    <div class="overflow-x-auto rounded-2xl border border-slate-200/90 bg-white shadow-sm dark:border-slate-800 dark:bg-slate-900">
                        <table class="w-full text-left text-sm">
                            <thead class="border-b border-slate-200 bg-slate-50 text-xs uppercase text-slate-500 dark:border-slate-800 dark:bg-slate-800/60 dark:text-slate-400">
                                <tr>
                                    <th class="px-4 py-3">Room</th>
                                    <th class="px-4 py-3">Namespace</th>
                                    <th class="px-4 py-3">Type</th>
                                    <th class="px-4 py-3">Members</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-slate-100 dark:divide-slate-800">
                                <tr v-for="r in displayedRooms" :key="r.nsp + '::' + r.name" class="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                                    <td class="px-4 py-2.5 font-mono text-xs">{{ r.name }}</td>
                                    <td class="px-4 py-2.5 font-mono text-xs">{{ r.nsp }}</td>
                                    <td class="px-4 py-2.5">
                                        <span class="rounded-full px-2 py-0.5 text-xs font-medium" :class="r.isPrivate ? 'bg-slate-100 text-slate-600 dark:bg-slate-800 dark:text-slate-400' : 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/40 dark:text-emerald-300'">{{ r.isPrivate ? 'Private' : 'Public' }}</span>
                                    </td>
                                    <td class="px-4 py-2.5">
                                        <div class="flex flex-wrap items-center gap-1.5">
                                            <span v-for="mid in r.members" :key="mid" class="inline-flex items-center gap-1 rounded-md bg-slate-100 px-2 py-0.5 font-mono text-xs dark:bg-slate-800">
                                                {{ mid }}
                                                <button v-if="!r.isPrivate" type="button" @click="leaveRoom(r.nsp, r.name, mid)" title="Remove from room" class="text-rose-500 hover:text-rose-700 cursor-pointer">×</button>
                                            </span>
                                        </div>
                                    </td>
                                </tr>
                                <tr v-if="displayedRooms.length === 0">
                                    <td colspan="4" class="px-4 py-10 text-center text-slate-400">No rooms to display.</td>
                                </tr>
                            </tbody>
                        </table>
                    </div>
                </section>

                <!-- EVENTS -->
                <section v-else-if="activeTab === 'events'" class="space-y-4">
                    <div class="flex flex-wrap items-center gap-3">
                        <input v-model="eventFilter" type="text" placeholder="Filter events by type, socket ID, or payload…" class="flex-1 min-w-[240px] rounded-xl border border-slate-200 bg-white px-3.5 py-2 text-sm shadow-sm focus:border-[#42b883] focus:outline-none dark:border-slate-800 dark:bg-slate-900" />
                        <button type="button" @click="eventsPaused = !eventsPaused" class="rounded-xl border border-slate-200 bg-white px-3.5 py-2 text-sm font-medium shadow-sm hover:bg-slate-50 dark:border-slate-800 dark:bg-slate-900 cursor-pointer">{{ eventsPaused ? 'Resume' : 'Pause' }}</button>
                        <button type="button" @click="events = []" class="rounded-xl border border-slate-200 bg-white px-3.5 py-2 text-sm font-medium shadow-sm hover:bg-slate-50 dark:border-slate-800 dark:bg-slate-900 cursor-pointer">Clear</button>
                    </div>
                    <div class="overflow-x-auto rounded-2xl border border-slate-200/90 bg-white shadow-sm dark:border-slate-800 dark:bg-slate-900">
                        <table class="w-full text-left text-sm">
                            <thead class="border-b border-slate-200 bg-slate-50 text-xs uppercase text-slate-500 dark:border-slate-800 dark:bg-slate-800/60 dark:text-slate-400">
                                <tr>
                                    <th class="px-3.5 py-3">Time</th>
                                    <th class="px-3.5 py-3">Type</th>
                                    <th class="px-3.5 py-3">Namespace</th>
                                    <th class="px-3.5 py-3">Socket</th>
                                    <th class="px-3.5 py-3">Payload</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-slate-100 dark:divide-slate-800">
                                <tr v-for="ev in filteredEvents" :key="ev._id" class="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                                    <td class="px-3.5 py-2 font-mono text-xs whitespace-nowrap text-slate-500">{{ ev.time }}</td>
                                    <td class="px-3.5 py-2 whitespace-nowrap">
                                        <span class="rounded-full px-2 py-0.5 text-xs font-medium" :class="eventBadgeClass(ev.kind)">{{ ev.kind }}</span>
                                    </td>
                                    <td class="px-3.5 py-2 font-mono text-xs whitespace-nowrap">{{ ev.nsp }}</td>
                                    <td class="px-3.5 py-2 font-mono text-xs whitespace-nowrap">{{ ev.socketId }}</td>
                                    <td class="px-3.5 py-2 font-mono text-xs break-all text-slate-600 dark:text-slate-300">{{ ev.detail }}</td>
                                </tr>
                                <tr v-if="filteredEvents.length === 0">
                                    <td colspan="5" class="px-4 py-10 text-center text-slate-400">No events recorded yet.</td>
                                </tr>
                            </tbody>
                        </table>
                    </div>
                </section>

                <!-- SERVERS -->
                <section v-else-if="activeTab === 'servers'" class="space-y-4">
                    <div class="overflow-x-auto rounded-2xl border border-slate-200/90 bg-white shadow-sm dark:border-slate-800 dark:bg-slate-900">
                        <table class="w-full text-left text-sm">
                            <thead class="border-b border-slate-200 bg-slate-50 text-xs uppercase text-slate-500 dark:border-slate-800 dark:bg-slate-800/60 dark:text-slate-400">
                                <tr>
                                    <th class="px-4 py-3">Hostname</th>
                                    <th class="px-4 py-3">PID</th>
                                    <th class="px-4 py-3">Uptime</th>
                                    <th class="px-4 py-3">Clients</th>
                                    <th class="px-4 py-3">Last Ping</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-slate-100 dark:divide-slate-800">
                                <tr v-for="srv in serversList" :key="srv.id" class="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                                    <td class="px-4 py-3 font-mono text-xs font-medium">{{ srv.hostname }}</td>
                                    <td class="px-4 py-3 font-mono text-xs">{{ srv.pid }}</td>
                                    <td class="px-4 py-3 font-mono text-xs">{{ formatUptime(srv.uptime) }}</td>
                                    <td class="px-4 py-3 font-mono text-xs">{{ srv.clientsCount }} ({{ srv.pollingClientsCount }} polling)</td>
                                    <td class="px-4 py-3 font-mono text-xs text-slate-500">{{ srv.lastPing }}</td>
                                </tr>
                                <tr v-if="serversList.length === 0">
                                    <td colspan="5" class="px-4 py-10 text-center text-slate-400">Waiting for server stats heartbeat…</td>
                                </tr>
                            </tbody>
                        </table>
                    </div>
                </section>
            </main>
        </div>
    </div>
    `
};
