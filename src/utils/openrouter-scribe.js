const WebSocket = require('ws');
const { setTimeout: wait } = require('node:timers/promises');

const RECONNECT_DELAYS_MS = [1000, 2000, 4000];
const TERMINAL_EVENTS = new Set(['auth_error', 'quota_exceeded', 'unaccepted_terms', 'invalid_request']);

async function connectScribe({ apiKey, signal, onTranscript, onReconnecting, onReconnected, onDisconnect }) {
    const lifetime = new AbortController();
    const connectionSignal = AbortSignal.any([signal, lifetime.signal]);
    const options = { apiKey, signal: connectionSignal, onTranscript, onDisconnect: reconnect };
    let socket = await openScribeSocket(options);

    async function reconnect(error) {
        socket = null;
        for (const delay of RECONNECT_DELAYS_MS) {
            if (connectionSignal.aborted || error.retryable === false) break;
            onReconnecting(error.message);
            try {
                await wait(delay, undefined, { signal: connectionSignal });
                socket = await openScribeSocket(options);
            } catch (retryError) {
                error = retryError;
                continue;
            }
            if (!connectionSignal.aborted) onReconnected();
            return;
        }
        if (!connectionSignal.aborted) onDisconnect(error.message);
    }

    return {
        sendRealtimeInput(input) {
            // During reconnect, discard audio chunks instead of replaying a partial turn.
            socket?.sendRealtimeInput(input);
        },
        close() {
            lifetime.abort();
        },
    };
}

function openScribeSocket({ apiKey, signal, onTranscript, onDisconnect }) {
    const url = new URL('wss://openrouter.ai/api/alpha/realtime');
    url.searchParams.set('model', 'elevenlabs/scribe-v3-live');
    url.searchParams.set('audio_format', 'pcm_24000');
    url.searchParams.set('commit_strategy', 'vad');
    url.searchParams.set('vad_silence_threshold_secs', '0.5');

    return new Promise((resolve, reject) => {
        signal.throwIfAborted();
        const ws = new WebSocket(url, {
            headers: { Authorization: `Bearer ${apiKey}` },
            handshakeTimeout: 10000,
            maxPayload: 1024 * 1024,
        });
        let ready = false;
        let failure;
        const close = () => ws.close();
        const startupTimeout = setTimeout(() => fail('Timed out waiting for Scribe to start.'), 15000);
        signal.addEventListener('abort', close, { once: true });

        function fail(message, retryable = true) {
            if (failure || signal.aborted) return;
            failure = Object.assign(new Error(message), { retryable });
            if (!ready) reject(failure);
            ws.terminate();
        }

        ws.on('unexpected-response', (request, response) => {
            response.resume();
            const hint = {
                401: 'Check your OpenRouter API key.',
                402: 'Check your OpenRouter balance.',
                403: 'Check Realtime access and workspace settings.',
                429: 'Too many sessions. Try again shortly.',
            }[response.statusCode];
            const retryable = response.statusCode === 429 || response.statusCode >= 500;
            fail(`OpenRouter HTTP ${response.statusCode}.${hint ? ` ${hint}` : ''}`, retryable);
        });
        ws.on('error', error => {
            if (!failure && !signal.aborted) fail(error.message);
        });
        ws.on('close', (code, reason) => {
            clearTimeout(startupTimeout);
            signal.removeEventListener('abort', close);
            const error = failure || new Error(reason.toString() || `Connection closed (${code}).`);
            if (!ready) reject(error);
            else if (!signal.aborted) onDisconnect(error);
        });
        ws.on('message', data => {
            if (signal.aborted || failure) return;
            let event;
            try {
                event = JSON.parse(data.toString());
            } catch {
                fail('Invalid Scribe response.');
                return;
            }
            if (event.error) {
                const message = typeof event.error === 'string' ? event.error : event.error.message || 'Realtime transcription failed.';
                fail(`${event.message_type || 'Scribe error'}: ${message}`, !TERMINAL_EVENTS.has(event.message_type));
                return;
            }
            if (event.message_type === 'session_started' && !ready) {
                ready = true;
                clearTimeout(startupTimeout);
                resolve({
                    sendRealtimeInput({ audio }) {
                        if (ws.readyState !== WebSocket.OPEN) return;
                        if (typeof audio?.data !== 'string' || audio.mimeType !== 'audio/pcm;rate=24000' || audio.data.length > 256 * 1024) {
                            throw new Error('Expected mono PCM audio at 24 kHz.');
                        }
                        if (ws.bufferedAmount > 256 * 1024) {
                            fail('The connection could not keep up with live audio.');
                            return;
                        }
                        ws.send(JSON.stringify({ message_type: 'input_audio_chunk', audio_base_64: audio.data, sample_rate: 24000 }));
                    },
                });
            } else if (ready && event.message_type === 'committed_transcript' && typeof event.text === 'string') {
                const text = event.text.trim();
                if (text) onTranscript(text);
            }
        });
    });
}

module.exports = { connectScribe };
