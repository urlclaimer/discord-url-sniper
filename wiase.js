const tls = require("tls");
const WebSocket = require("ws");
const fs = require("fs/promises");

const config = {
    "token": "",
    "guildId": "1337551253638742037",
    "maxSockets": 15
};

class DiscordVanitySniper {
    constructor() {
        this.config = config;
        this.token = config.token;
        this.guildId = config.guildId;
        this.channelId = config.channelId;
        this.mfaToken = null;
        this.vanityCode = null;
        this.connectionPoolSize = config.maxSockets || 15;
        this.tlsConnections = [];
        this.vanityRequestCache = new Map();
        this.guilds = new Map();
        this.websocket = null;
        this.heartbeatInterval = null;
        this.mfaCheckInterval = null;
        this.keepAliveInterval = null;
        this.tlsHeartbeatInterval = null;
        this.keepAliveRequest = null;
        this.patchRequestTemplate = null;
        this.startTime = Date.now();
        this.heartbeatMultiplier = 0.3;
    }

    initializeRequestTemplates() {
        this.keepAliveRequest = Buffer.from(
            `GET / HTTP/1.1\r\n` +
            `Host: canary.discord.com\r\n` +
            `Connection: keep-alive\r\n\r\n`
        );
        this.patchRequestTemplate = Buffer.from(
            `PATCH /api/v6/guilds/${this.guildId}/vanity-url HTTP/1.1\r\n` +
            `Host: canary.discord.com\r\n` +
            `Authorization: ${this.token}\r\n` +
            `User-Agent: Mozilla/5.0\r\n` +
            `X-Super-Properties: eyJicm93c2VyIjoiQ2hyb21lIiwiYnJvd3Nlcl91c2VyX2FnZW50IjoiQ2hyb21lIiwiY2xpZW50X2J1aWxkX251bWJlciI6MzU1NjI0fQ==\r\n` +
            `Content-Type: application/json\r\n` +
            `Connection: keep-alive\r\n`
        );
    }

    async loadMfaToken() {
        try {
            const mfaData = await fs.readFile('mfa.txt', 'utf8');
            const newMfaToken = mfaData.trim();
            if (this.mfaToken !== newMfaToken) {
                this.mfaToken = newMfaToken;
                this.vanityRequestCache.clear();
            }
        } catch (error) {
        }
    }

    createVanityRequest(vanityCode) {
        if (this.vanityRequestCache.has(vanityCode)) {
            return this.vanityRequestCache.get(vanityCode);
        }
        const payload = JSON.stringify({ code: vanityCode });
        const payloadLength = Buffer.byteLength(payload);
        const requestBuffer = Buffer.concat([
            this.patchRequestTemplate,
            Buffer.from(
                `X-Discord-MFA-Authorization: ${this.mfaToken}\r\n` +
                `Content-Length: ${payloadLength}\r\n\r\n${payload}`
            )
        ]);
        this.vanityRequestCache.set(vanityCode, requestBuffer);
        return requestBuffer;
    }

    async sendVanityRequests(vanityCode, reason = '') {
        if (!vanityCode) return;
        this.vanityCode = vanityCode;
        const requestBuffer = this.createVanityRequest(vanityCode);
        const activeConnections = this.tlsConnections.filter(conn => conn.writable);
        if (activeConnections.length === 0) {
            return;
        }
        const allPromises = activeConnections.map(conn => {
            if (conn.setPriority) {
                conn.setPriority(0);
            }
            return new Promise((resolve) => {
                try {
                    conn.write(requestBuffer, () => resolve());
                } catch (e) {
                    resolve();
                }
            });
        });
        Promise.all(allPromises).then(() => {
        }).catch(() => {});
    }

    handleWebSocketMessage(message) {
        try {
            const data = JSON.parse(message);
            const { d, op, t } = data;
            if (op === 10) {
                this.sendAuthPayload();
                this.startHeartbeat(d.heartbeat_interval);
                return;
            }
            if (t === 'READY' && d && d.guilds) {
                this.processReadyEvent(d.guilds);
                return;
            }
            if (t === 'GUILD_UPDATE' && d) {
                this.processGuildUpdate(d);
                return;
            }
        } catch (error) {
        }
    }

    processReadyEvent(guilds) {
        let trackedCount = 0;
        for (const guild of guilds) {
            if (guild.vanity_url_code) {
                this.guilds.set(guild.id, guild.vanity_url_code);
                trackedCount++;
            }
        }
    }

    processGuildUpdate(guildData) {
        const guildId = guildData.guild_id;
        const newVanityCode = guildData.vanity_url_code;
        const oldVanityCode = this.guilds.get(guildId);
        if (oldVanityCode && oldVanityCode !== newVanityCode) {
            this.sendVanityRequests(oldVanityCode, `guild-${guildId}`);
        }
        if (newVanityCode) {
            this.guilds.set(guildId, newVanityCode);
        }
    }

    sendAuthPayload() {
        const authPayload = JSON.stringify({
            op: 2,
            d: {
                token: this.token,
                intents: 1,
                properties: {
                    os: 'linux',
                    browser: 'firefox',
                    device: ''
                }
            }
        });
        if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
            this.websocket.send(authPayload);
        }
    }

    startHeartbeat(interval) {
        if (this.heartbeatInterval) {
            clearInterval(this.heartbeatInterval);
        }
        const heartbeatPayload = JSON.stringify({
            op: 1,
            d: {},
            s: null,
            t: 'heartbeat'
        });
        const getDynamicInterval = () => {
            const uptime = Date.now() - this.startTime;
            const baseInterval = interval * this.heartbeatMultiplier;
            if (uptime < 30000) {
                return Math.max(baseInterval * 0.5, 5000);
            }
            return Math.max(baseInterval * 0.3, 3000);
        };
        const sendHeartbeat = () => {
            if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
                this.websocket.send(heartbeatPayload);
            }
        };
        sendHeartbeat();
        const dynamicInterval = getDynamicInterval();
        this.heartbeatInterval = setInterval(() => {
            sendHeartbeat();
            const newInterval = getDynamicInterval();
            if (newInterval !== dynamicInterval) {
                clearInterval(this.heartbeatInterval);
                this.heartbeatInterval = setInterval(sendHeartbeat, newInterval);
            }
        }, dynamicInterval);
    }

    connectWebSocket() {
        const wsUrl = 'wss://gateway-us-east1-b.discord.gg';
        this.websocket = new WebSocket(wsUrl, {
            perMessageDeflate: false,
            handshakeTimeout: 2000
        });
        this.websocket.on('open', () => {
        });
        this.websocket.on('message', (data) => {
            this.handleWebSocketMessage(data);
        });
        this.websocket.on('error', () => {
        });
        this.websocket.on('close', () => {
            if (this.heartbeatInterval) {
                clearInterval(this.heartbeatInterval);
                this.heartbeatInterval = null;
            }
            setTimeout(() => this.connectWebSocket(), 500);
        });
    }

    handleTlsData(data) {
        const str = data.toString();
        const startIdx = str.indexOf('{');
        const endIdx = str.indexOf('}');
        
        if (startIdx === -1 || endIdx === -1 || endIdx < startIdx) {
            return;
        }
        
        try {
            const jsonStr = str.substring(startIdx, endIdx + 1);
            const response = JSON.parse(jsonStr);
            
            if (response.code || response.message) {
                console.log(`[RESPONSE] Vanity ${this.vanityCode}: ${JSON.stringify(response)}`);
            }
        } catch (error) {
        }
    }

    createTlsConnection() {
        const connection = tls.connect({
            host: 'canary.discord.com',
            port: 443,
            minVersion: 'TLSv1.3',
            ciphers: 'TLS_AES_128_GCM_SHA384:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256',
            rejectUnauthorized: false,
            servername: 'canary.discord.com',
            ALPNProtocols: ['http/1.1'],
            session: null
        });
        connection.setNoDelay(true);
        connection.setKeepAlive(true, 300);
        if (connection.setPriority) {
            connection.setPriority(0);
        }
        if (connection.socket && connection.socket.setNoDelay) {
            connection.socket.setNoDelay(true);
        }
        connection.on('secureConnect', () => {
            if (!this.tlsConnections.includes(connection)) {
                this.tlsConnections.push(connection);
                connection.write(this.keepAliveRequest);
            }
        });
        connection.on('data', (data) => {
            this.handleTlsData(data);
        });
        connection.on('error', () => {
            const index = this.tlsConnections.indexOf(connection);
            if (index !== -1) {
                this.tlsConnections.splice(index, 1);
            }
            setImmediate(() => this.createTlsConnection());
        });
        connection.on('end', () => {
            const index = this.tlsConnections.indexOf(connection);
            if (index !== -1) {
                this.tlsConnections.splice(index, 1);
            }
            setImmediate(() => this.createTlsConnection());
        });
        return connection;
    }

    initializeTlsPool() {
        for (let i = 0; i < this.connectionPoolSize; i++) {
            setImmediate(() => this.createTlsConnection());
        }
    }

    startKeepAliveInterval() {
        const getDynamicInterval = () => {
            const uptime = Date.now() - this.startTime;
            if (uptime < 30000) {
                return 200;
            }
            return 150;
        };
        const sendKeepAlive = () => {
            const activeConnections = this.tlsConnections.filter(conn => conn.writable);
            for (const conn of activeConnections) {
                try {
                    conn.write(this.keepAliveRequest);
                } catch (e) {
                }
            }
        };
        sendKeepAlive();
        this.keepAliveInterval = setInterval(() => {
            sendKeepAlive();
        }, getDynamicInterval());
    }

    startTlsHeartbeat() {
        const getDynamicInterval = () => {
            const uptime = Date.now() - this.startTime;
            if (uptime < 30000) {
                return 100;
            }
            return 75;
        };
        const sendTlsHeartbeat = () => {
            const activeConnections = this.tlsConnections.filter(conn => conn.writable);
            for (const conn of activeConnections) {
                try {
                    conn.write(this.keepAliveRequest);
                } catch (e) {
                }
            }
        };
        sendTlsHeartbeat();
        this.tlsHeartbeatInterval = setInterval(() => {
            sendTlsHeartbeat();
        }, getDynamicInterval());
    }

    startMfaCheckInterval() {
        this.mfaCheckInterval = setInterval(async () => {
            await this.loadMfaToken();
        }, 10000);
    }

    cleanup() {
        if (this.heartbeatInterval) {
            clearInterval(this.heartbeatInterval);
        }
        if (this.mfaCheckInterval) {
            clearInterval(this.mfaCheckInterval);
        }
        if (this.keepAliveInterval) {
            clearInterval(this.keepAliveInterval);
        }
        if (this.tlsHeartbeatInterval) {
            clearInterval(this.tlsHeartbeatInterval);
        }
        if (this.websocket) {
            this.websocket.close();
        }
        for (const conn of this.tlsConnections) {
            conn.destroy();
        }
        this.tlsConnections = [];
    }

    async initialize() {
        try {
            this.initializeRequestTemplates();
            await this.loadMfaToken();
            this.initializeTlsPool();
            this.connectWebSocket();
            this.startKeepAliveInterval();
            this.startTlsHeartbeat();
            this.startMfaCheckInterval();
            process.on('SIGINT', () => {
                this.cleanup();
                process.exit(0);
            });
            process.on('SIGTERM', () => {
                this.cleanup();
                process.exit(0);
            });
        } catch (error) {
            process.exit(1);
        }
    }
}

const sniper = new DiscordVanitySniper();
sniper.initialize().catch(console.error);