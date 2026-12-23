const CHAT_ENDPOINT = 'https://openrouter.ai/api/v1/chat/completions';

async function streamOpenRouterChat({ apiKey, model, reasoningEffort, messages, signal, onToken }) {
    if (!apiKey || !model) {
        throw new Error('Set the OpenRouter API key and model under Home → AI responses.');
    }

    const body = { model, messages, stream: true };
    if (reasoningEffort) {
        body.reasoning = { effort: reasoningEffort };
    }

    const response = await fetch(CHAT_ENDPOINT, {
        method: 'POST',
        headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.any([signal, AbortSignal.timeout(90_000)]),
    });

    if (!response.ok) {
        const payload = await response.json().catch(() => null);
        const detail = payload?.error?.message;
        throw new Error(`HTTP ${response.status}${typeof detail === 'string' ? `: ${detail}` : ''}`);
    }
    if (!response.body) throw new Error('No response stream received.');

    let buffer = '';
    let completed = false;
    const metadata = {};
    for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
        buffer += chunk;
        const lines = buffer.split('\n');
        buffer = lines.pop();

        // OpenRouter sends SSE comments as keepalives. JSON events can span network chunks.
        for (const line of lines) {
            if (!line.startsWith('data:')) continue;
            const data = line.slice(5).trim();
            if (data === '[DONE]') return metadata;

            const event = JSON.parse(data);
            if (typeof event.id === 'string' && event.id) metadata.id = event.id;
            if (typeof event.model === 'string' && event.model) metadata.model = event.model;
            const choice = event.choices?.[0];
            if (event.error || choice?.finish_reason === 'error') {
                throw new Error(event.error?.message || 'The model stopped with a streaming error.');
            }
            const token = choice?.delta?.content;
            if (typeof token === 'string' && token) onToken(token);
            if (choice?.finish_reason) completed = true;
        }
    }

    if (!completed) throw new Error('The response stream disconnected before the answer was complete.');
    return metadata;
}

module.exports = { streamOpenRouterChat };
