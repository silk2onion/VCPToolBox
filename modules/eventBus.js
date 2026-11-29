// modules/eventBus.js
'use strict';

const PRIORITY_ORDER = { immediate: 0, high: 1, medium: 2, low: 3 };

class EventBus {
    constructor() {
        this.queue = [];
        this.maxQueueSize = 50;
    }

    emit(type, data, priority = 'low') {
        this.queue.push({
            type,
            data,
            priority,
            timestamp: Date.now()
        });

        while (this.queue.length > this.maxQueueSize) {
            const lowIdx = this.queue.findIndex(e => e.priority === 'low');
            if (lowIdx !== -1) {
                this.queue.splice(lowIdx, 1);
            } else {
                const medIdx = this.queue.findIndex(e => e.priority === 'medium');
                if (medIdx !== -1) {
                    this.queue.splice(medIdx, 1);
                } else {
                    break;
                }
            }
        }
    }

    drain() {
        const events = this.queue;
        this.queue = [];
        return events.sort((a, b) =>
            (PRIORITY_ORDER[a.priority] ?? 3) - (PRIORITY_ORDER[b.priority] ?? 3)
        );
    }

    peek() {
        return this.queue.length;
    }

    peekAll() {
        return [...this.queue];
    }

    formatForBrain(events) {
        if (!events || events.length === 0) {
            return '最近没有什么特别的事发生。';
        }

        return events.map(e => {
            const time = new Date(e.timestamp).toLocaleTimeString('zh-CN', { hour12: false });
            const priority = e.priority === 'high' ? '【重要】' : '';
            switch (e.type) {
                case 'delegation_completed':
                    return `${priority}[${time}] 异步任务完成: ${e.data.agentName} 完成了委托任务 (${e.data.delegationId})`;
                case 'dream_completed':
                    return `[${time}] 你做了一个梦: ${e.data.summary || '(无摘要)'}`;
                case 'knowledge_updated':
                    return `[${time}] 知识库更新: "${e.data.diary}" 新增 ${e.data.chunkCount} 个内容块`;
                case 'new_email':
                    return `${priority}[${time}] 收到新邮件: 来自 ${e.data.from}，主题: ${e.data.subject}`;
                case 'heartbeat_completed':
                    return `${priority}[${time}] ${e.data.agentName} 完成心跳任务 "${e.data.taskId}" (${e.data.status}): ${e.data.summary || '(无摘要)'}`;
                default:
                    return `[${time}] ${e.type}: ${JSON.stringify(e.data).substring(0, 100)}`;
            }
        }).join('\n');
    }
}

module.exports = new EventBus();
