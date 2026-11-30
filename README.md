# OpenChat WebSocket relay server

Node.js + `ws`. Ready for **Render.com**.

## Run locally
```bash
npm install
npm start
# listens on process.env.PORT || 3000
```

## Deploy on Render
- New → **Web Service**, root directory `server/`, runtime **Node**. 
- Build `npm install`, start `npm start`. 
- Render injects **`PORT`**. 
- `render.yaml` is included. 
- Client URL: `wss://<your-service>.onrender.com`. 

## Protocol (JSON, WS text frames)
client→server `register`, `message`, `file`, `voice`, `delete`; server→client `registered`, `peers`, forwarded `message/file/voice/delete` + `from`, `error`.
