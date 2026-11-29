'use strict';

// Observe the fork's client-facing SSE, including separators and rendered tool receipts.
// The stream handler only needs write/end and the two lifecycle flags.
module.exports = function sharedReplyOutput(output, append, complete) {
    const parts = [];
    let tail = '', ended = false, failed = false;
    function collect(chunk) {
        if (ended || typeof chunk !== 'string') return;
        const lines = (tail + chunk).split('\n');
        tail = lines.pop();
        for (const line of lines) {
            if (!line.startsWith('data:')) continue;
            const data = line.slice(5).trim();
            if (data === '[DONE]') {
                ended = true;
                if (!failed) complete(parts.join(''));
                break;
            }
            let frame;
            try { frame = JSON.parse(data); } catch { continue; }
            if (frame?.error) failed = true;
            const text = frame?.choices?.[0]?.delta?.content;
            if (typeof text === 'string' && text) { parts.push(text); append?.(text); }
        }
    }
    return {
        get destroyed() { return output.destroyed; },
        get writableEnded() { return output.writableEnded; },
        write(chunk, ...args) { collect(chunk); return output.write(chunk, ...args); },
        end(chunk, ...args) { collect(chunk); return output.end(chunk, ...args); }
    };
};
