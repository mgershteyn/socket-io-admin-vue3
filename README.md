# Socket.IO Admin UI — Vue 3

A lightweight, **zero-build**, native **Vue 3** + **Tailwind CSS** dashboard for [`@socket.io/admin-ui`](https://github.com/socketio/socket.io-admin-ui).

Drop two files (`index.html` and `socket-admin-ui.js`) into any static directory or Express app — no Webpack, Vite, Vuetify, or Vue 2 bundle required.

## Features

- **Native Vue 3 Composition API** (zero build step, standard ES modules + importmap)
- **Live SVG Charts** (no external charting library):
  - **Clients Overview**: rolling 2-minute connected-clients area/line chart with interactive point hover
  - **Transport Distribution**: WebSocket vs HTTP Long-Polling donut chart
  - **Event Throughput**: received vs sent events dual-bar chart per 2-second tick
  - **Namespaces**: clickable distribution bars to filter sockets by namespace
- **Full Admin Views**:
  - **Dashboard**: KPI cards (connected clients, active rooms, events & bytes in/out, server uptime)
  - **Sockets**: search/filter by ID, IP, transport, or room; click any row to open the **Socket Inspector** (Handshake + Data/Rooms JSON); force-disconnect sockets
  - **Rooms**: view public & private rooms (with toggle to hide private socket-ID rooms) and remove sockets from rooms
  - **Events**: live color-coded stream with pause/resume, filter, and clear
  - **Servers**: live server instance list (hostname, PID, uptime, clients, last ping)
- **Light & Dark Mode** with `localStorage` persistence and system preference detection
- **Responsive Layout** with persistent desktop sidebar and collapsible mobile drawer

## Quick Start

### 1. Enable `@socket.io/admin-ui` on your Socket.IO server

```js
const { Server } = require("socket.io");
const { instrument } = require("@socket.io/admin-ui");

const io = new Server(httpServer);

instrument(io, {
  auth: {
    type: "basic",
    username: "admin",
    password: "$2b$10$..." // bcrypt hash
  },
  mode: "development"
});
```

### 2. Serve the UI files

Copy `index.html` and `socket-admin-ui.js` into a static folder served by your app (for example, `public/socket-admin-ui/`):

```js
app.use("/socket-admin-ui", express.static("public/socket-admin-ui"));
```

Then open `http://localhost:3000/socket-admin-ui/` and sign in with your `@socket.io/admin-ui` credentials.

> **Same-origin advantage:** Serving the UI from your own Socket.IO server requires no CORS configuration for `/admin`. If you host the UI on a different origin, add that origin to your Socket.IO server's `cors` config with `credentials: true`.

## Self-Hosting Dependencies (Optional)

By default, `index.html` loads Vue 3, `socket.io-client`, and Tailwind CSS v4 from jsDelivr so it works out of the box. To run completely offline/self-hosted:

1. Replace the `importmap` URLs in `index.html` with local paths to `vue.esm-browser.prod.js` and `socket.io.esm.min.js`.
2. Replace the Tailwind browser CDN `<script>` with your own precompiled Tailwind CSS stylesheet.

## License

MIT
