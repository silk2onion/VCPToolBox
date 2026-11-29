// AgentHeartbeat.js - VCP 心跳调度器
// 基于 cron 表达式周期性唤起指定 Agent 执行预设任务

const fs = require('fs');
const path = require('path');
const eventBus = require('../../modules/eventBus');
const PLUGIN_NAME = 'AgentHeartbeat';
const cron = require('node-cron');
const axios = require('axios');

// --- 配置与状态 ---
let VCP_SERVER_PORT;
let VCP_SERVER_ACCESS_KEY;
let VCP_API_TARGET_URL;
let TIMEZONE;
let DEFAULT_MAX_TOKENS;
let DEFAULT_TIMEOUT_MS;
let DELEGATION_MAX_ROUNDS;
let MIN_ROUND_TIMEOUT_MS; // 最小单轮保证时间，低于此值不再发起新请求
let DEBUG_MODE;

const CONFIG_PATH = path.join(__dirname, 'heartbeat_config.json');
let config = {};
let cronJobs = new Map();
let runningTasks = new Set();
let taskAbortControllers = new Map(); // AbortController 映射，用于任务取消

// --- 初始化 ---
function initialize(pluginConfig, dependencies) {
    VCP_SERVER_PORT = pluginConfig.PORT;
    VCP_SERVER_ACCESS_KEY = pluginConfig.Key;
    VCP_API_TARGET_URL = `http://127.0.0.1:${VCP_SERVER_PORT}/v1`;
    TIMEZONE = pluginConfig.HEARTBEAT_TIMEZONE || Intl.DateTimeFormat().resolvedOptions().timeZone;
    DEFAULT_MAX_TOKENS = parseInt(pluginConfig.HEARTBEAT_DEFAULT_MAX_TOKENS || '4096', 10);
    DEFAULT_TIMEOUT_MS = parseInt(pluginConfig.HEARTBEAT_DEFAULT_TIMEOUT_MS || '300000', 10);
    DELEGATION_MAX_ROUNDS = parseInt(pluginConfig.HEARTBEAT_DELEGATION_MAX_ROUNDS || '15', 10);
    MIN_ROUND_TIMEOUT_MS = parseInt(pluginConfig.HEARTBEAT_MIN_ROUND_TIMEOUT_MS || '60000', 10); // 单轮最小保证时间，默认60秒
    DEBUG_MODE = String(pluginConfig.DebugMode || 'false').toLowerCase() === 'true';

    loadConfig();
    loadHistory();
    registerAllCronJobs();
    watchConfigFile();

    console.log('[AgentHeartbeat] 初始化完成。活跃任务数:', cronJobs.size);
}

function shutdown() {
    configWatcher?.close(); configWatcher = null; clearTimeout(debounceTimer);
    // 取消所有正在运行的任务
    for (const [id, controller] of taskAbortControllers) {
        controller.abort();
        console.log(`[AgentHeartbeat] 已取消运行中的任务: ${id}`);
    }
    taskAbortControllers.clear();
    runningTasks.clear();

    // 停止所有 cron 定时任务
    for (const [id, job] of cronJobs) {
        job.stop();
    }
    cronJobs.clear();
    console.log('[AgentHeartbeat] 已关闭所有定时任务');
}

// --- 配置管理 ---
function loadConfig() {
    try {
        if (fs.existsSync(CONFIG_PATH)) {
            config = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
        } else {
            config = {};
            saveConfig();
        }
    } catch (e) {
        console.error('[AgentHeartbeat] 配置加载失败:', e.message);
        config = {};
    }
}

function saveConfig() {
    try {
        fs.writeFileSync(CONFIG_PATH, JSON.stringify(config, null, 2), 'utf8');
    } catch (e) {
        console.error('[AgentHeartbeat] 配置保存失败:', e.message);
    }
}

let configWatcher, debounceTimer;
function watchConfigFile() {
    configWatcher?.close(); clearTimeout(debounceTimer);
    try {
        configWatcher = fs.watch(CONFIG_PATH, () => {
            clearTimeout(debounceTimer);
            debounceTimer = setTimeout(() => {
                if (DEBUG_MODE) console.log('[AgentHeartbeat] 配置文件变更，重新加载');
                loadConfig();
                registerAllCronJobs();
            }, 500);
        });
    } catch (e) {
        console.error('[AgentHeartbeat] 配置文件监听失败:', e.message);
    }
}

// --- Cron 任务管理 ---
function registerAllCronJobs() {
    for (const [id, job] of cronJobs) {
        job.stop();
    }
    cronJobs.clear();

    for (const [id, task] of Object.entries(config)) {
        if (task.enabled !== false && cron.validate(task.cron)) {
            const job = cron.schedule(task.cron, () => {
                onHeartbeatTrigger(id).catch(err => {
                    console.error(`[AgentHeartbeat] Cron 触发任务 ${id} 异常:`, err.message);
                });
            }, { timezone: TIMEZONE });
            cronJobs.set(id, job);
            if (DEBUG_MODE) console.log(`[AgentHeartbeat] 注册任务: ${id} → ${task.agent_name} @ ${task.cron}`);
        }
    }
}

// --- 心跳触发 ---
async function onHeartbeatTrigger(id) {
    if (runningTasks.has(id)) {
        console.log(`[AgentHeartbeat] 任务 ${id} 仍在执行中，跳过本次触发`);
        return;
    }

    // 确认 config 中存在该任务（防止任务被删除后 cron 仍回调）
    const taskConfig = config[id];
    if (!taskConfig) {
        console.warn(`[AgentHeartbeat] 任务 ${id} 的配置已不存在，跳过执行`);
        return;
    }

    runningTasks.add(id);

    // 创建 AbortController 用于任务取消
    const abortController = new AbortController();
    taskAbortControllers.set(id, abortController);

    const startTime = new Date().toISOString();
    taskConfig.last_run = startTime;
    taskConfig.run_count = (taskConfig.run_count || 0) + 1;
    saveConfig();

    console.log(`[AgentHeartbeat] 触发任务: ${id} → ${taskConfig.agent_name}`);

    const historyRecord = {
        timestamp: startTime,
        agent: taskConfig.agent_name,
        status: 'running'
    };

    try {
        await executeHeartbeatTask(id, taskConfig, abortController.signal);
        if (config[id]) {
            config[id].last_status = 'success';
            delete config[id].last_error; // 成功时清除上次错误信息
        }
        historyRecord.status = 'success';
        historyRecord.end_time = new Date().toISOString();
        eventBus.emit('heartbeat_completed', {
            taskId: id, agentName: taskConfig.agent_name,
            status: 'success', summary: ''
        }, 'low');
    } catch (error) {
        if (error.name === 'AbortError' || error.name === 'CanceledError' || abortController.signal.aborted) {
            console.log(`[AgentHeartbeat] 任务 ${id} 已被取消`);
            if (config[id]) {
                config[id].last_status = 'cancelled';
            }
            historyRecord.status = 'cancelled';
        } else {
            console.error(`[AgentHeartbeat] 任务 ${id} 执行失败:`, error.message);
            if (config[id]) {
                config[id].last_status = 'failed';
                config[id].last_error = error.message;
            }
            historyRecord.status = 'failed';
            historyRecord.error = error.message;
            eventBus.emit('heartbeat_completed', {
                taskId: id, agentName: taskConfig.agent_name,
                status: 'failed', summary: (error.message || '').substring(0, 200)
            }, 'low');
        }
        historyRecord.end_time = new Date().toISOString();
    } finally {
        runningTasks.delete(id);
        taskAbortControllers.delete(id);
        addHistoryRecord(id, historyRecord);
        saveConfig();
    }
}

async function executeHeartbeatTask(id, task, signal) {
    const maxTokens = task.max_tokens || DEFAULT_MAX_TOKENS;
    const timeout = task.timeout_ms || DEFAULT_TIMEOUT_MS;
    const startTime = Date.now();

    // 1. 获取基础系统提示词
    const systemPrompt = `[VCP 心跳任务]\n你正在执行一个定时心跳任务。任务ID: ${id}\n触发时间: ${new Date().toISOString()}\n第 ${task.run_count} 次执行\n\n[Agent 身份注入]\n{{agent:${task.agent_name}}}\n\n任务内容:\n${task.task_prompt}\n\n请专注完成任务，可以使用你拥有的所有工具。完成后输出 [[TaskComplete]] 及完成报告。如果无法完成，输出 [[TaskFailed]] 及原因。`;

    let messages = [
        { role: 'system', content: systemPrompt },
        { role: 'user', content: task.task_prompt }
    ];

    for (let round = 0; round < DELEGATION_MAX_ROUNDS; round++) {
        // 检查是否被取消
        if (signal.aborted) {
            throw new DOMException('任务已被取消', 'AbortError');
        }

        const remainingTime = timeout - (Date.now() - startTime);
        if (remainingTime < MIN_ROUND_TIMEOUT_MS) {
            console.log(`[AgentHeartbeat] 任务 ${id} 第${round}轮前剩余 ${Math.round(remainingTime / 1000)}s，不足最小保证 ${MIN_ROUND_TIMEOUT_MS / 1000}s，优雅结束`);
            throw new Error(`剩余时间不足: ${Math.round(remainingTime / 1000)}s < 最小保证 ${MIN_ROUND_TIMEOUT_MS / 1000}s`);
        }

        // 使用流式请求，兼容不支持非流模式的渠道
        const response = await axios.post(`${VCP_API_TARGET_URL}/chat/completions`, {
            model: task.model_id || task.agent_name,
            messages: messages,
            max_tokens: parseInt(maxTokens, 10) || 8192,
            temperature: 0.7,
            stream: true
        }, {
            headers: { 'X-VCP-Heartbeat-Run': 'hb_'+require('node:crypto').createHash('sha256').update(JSON.stringify([id,task.last_run])).digest('hex'), 'Authorization': `Bearer ${VCP_SERVER_ACCESS_KEY}`, 'Content-Type': 'application/json' },
            timeout: Math.min(timeout - (Date.now() - startTime), 118000),
            signal: signal,
            responseType: 'text'
        });

        // 从 SSE 流中拼接完整内容
        let content = '';
        const lines = (typeof response.data === 'string' ? response.data : '').split('\n');
        for (const line of lines) {
            if (!line.startsWith('data: ')) continue;
            const data = line.slice(6).trim();
            if (data === '[DONE]') break;
            try {
                const parsed = JSON.parse(data);
                const delta = parsed.choices?.[0]?.delta?.content;
                if (delta) content += delta;
            } catch (e) { /* skip malformed chunks */ }
        }
        if (!content) throw new Error('Agent 返回无效响应');

        if (/\[\[TaskComplete/i.test(content)) {
            if (DEBUG_MODE) console.log(`[AgentHeartbeat] 任务 ${id} 完成`);
            return;
        }

        if (/\[\[TaskFailed/i.test(content)) {
            throw new Error('Agent 主动放弃任务');
        }

        messages.push({ role: 'assistant', content: content });

        const delayMatch = content.match(/\[\[NextHeartbeat::(\d+)\]\]/i);
        if (delayMatch) {
            const delaySec = parseInt(delayMatch[1], 10);
            const remainingTime = timeout - (Date.now() - startTime);
            const actualDelay = Math.min(delaySec * 1000, Math.max(0, remainingTime - 10000));
            if (actualDelay > 0) {
                if (DEBUG_MODE) console.log(`[AgentHeartbeat] 任务 ${id} 延迟 ${Math.round(actualDelay / 1000)}s`);
                // 可中断的延迟：监听 abort 事件以支持取消
                await new Promise((resolve, reject) => {
                    const timer = setTimeout(resolve, actualDelay);
                    const onAbort = () => {
                        clearTimeout(timer);
                        reject(new DOMException('任务已被取消', 'AbortError'));
                    };
                    if (signal.aborted) {
                        clearTimeout(timer);
                        reject(new DOMException('任务已被取消', 'AbortError'));
                        return;
                    }
                    signal.addEventListener('abort', onAbort, { once: true });
                });
            }
        }

        messages.push({ role: 'user', content: '[系统提示] 任务仍在进行中，请继续执行。完成后输出 [[TaskComplete]]，无法完成则输出 [[TaskFailed]]。' });
    }

    throw new Error(`达到最大轮数限制 (${DELEGATION_MAX_ROUNDS} 轮)`);
}

// --- 命令处理 ---
async function processToolCall(args) {
    const command = args.command;

    try {
        let result;
        switch (command) {
            case 'AddHeartbeat':
                result = await cmdAddHeartbeat(args);
                break;
            case 'RemoveHeartbeat':
                result = await cmdRemoveHeartbeat(args);
                break;
            case 'ListHeartbeats':
                result = await cmdListHeartbeats();
                break;
            case 'ToggleHeartbeat':
                result = await cmdToggleHeartbeat(args);
                break;
            case 'TriggerNow':
                result = await cmdTriggerNow(args);
                break;
            case 'CancelTask':
                result = await cmdCancelTask(args);
                break;
            default:
                result = { error: `未知命令: ${command}` };
        }

        return { status: 'success', result: { content: [{ type: 'text', text: JSON.stringify(result, null, 2) }] } };
    } catch (error) {
        return { status: 'error', error: error.message };
    }
}

async function cmdAddHeartbeat(args) {
    const { id, agent_name, model_id, cron: cronExpr, task_prompt, enabled, max_tokens, result_handler } = args;

    if (!id || !agent_name || !cronExpr || !task_prompt) {
        throw new Error('缺少必需参数: id, agent_name, cron, task_prompt');
    }

    if (!cron.validate(cronExpr)) {
        throw new Error(`无效的 cron 表达式: ${cronExpr}`);
    }

    config[id] = {
        agent_name,
        model_id: model_id || null,  // 上游真实 model ID，留空则回退到 agent_name
        cron: cronExpr,
        task_prompt,
        enabled: enabled !== false,
        max_tokens: max_tokens || DEFAULT_MAX_TOKENS,
        result_handler: result_handler || 'diary',
        last_run: null,
        last_status: null,
        run_count: 0,
        created_at: new Date().toISOString()
    };

    saveConfig();
    registerAllCronJobs();
    return { success: true, message: `心跳任务 "${id}" 已注册` };
}

async function cmdRemoveHeartbeat(args) {
    const { id } = args;
    if (!config[id]) throw new Error(`任务 "${id}" 不存在`);

    // 如果任务正在执行，先取消它
    if (runningTasks.has(id)) {
        const controller = taskAbortControllers.get(id);
        if (controller) {
            controller.abort();
            console.log(`[AgentHeartbeat] 已取消运行中的任务 ${id} 并移除`);
        }
        // 等待短暂时间让 finally 块完成清理
        await new Promise(r => setTimeout(r, 100));
    }

    delete config[id];
    saveConfig();
    registerAllCronJobs();
    return { success: true, message: `心跳任务 "${id}" 已移除` };
}

async function cmdListHeartbeats() {
    const list = Object.entries(config).map(([id, task]) => ({
        id,
        agent: task.agent_name,
        cron: task.cron,
        enabled: task.enabled !== false,
        running: runningTasks.has(id),
        last_run: task.last_run,
        last_status: task.last_status,
        run_count: task.run_count || 0
    }));
    return {
        heartbeats: list,
        active_count: cronJobs.size,
        running_count: runningTasks.size,
        total_count: Object.keys(config).length
    };
}

async function cmdToggleHeartbeat(args) {
    const { id, enabled } = args;
    if (!config[id]) throw new Error(`任务 "${id}" 不存在`);

    config[id].enabled = enabled;
    saveConfig();
    registerAllCronJobs();
    return { success: true, message: `心跳任务 "${id}" 已${enabled ? '启用' : '禁用'}` };
}

async function cmdTriggerNow(args) {
    const { id } = args;
    if (!config[id]) throw new Error(`任务 "${id}" 不存在`);

    if (runningTasks.has(id)) {
        return { success: false, message: `任务 "${id}" 正在执行中，请稍后重试或使用 CancelTask 取消` };
    }

    // 异步触发，添加错误捕获防止 unhandled promise rejection
    onHeartbeatTrigger(id).catch(err => {
        console.error(`[AgentHeartbeat] TriggerNow 任务 ${id} 异常:`, err.message);
    });
    return { success: true, message: `心跳任务 "${id}" 已立即触发（异步执行中）` };
}

async function cmdCancelTask(args) {
    const { id } = args;
    if (!id) throw new Error('缺少必需参数: id');

    if (!runningTasks.has(id)) {
        return { success: false, message: `任务 "${id}" 当前未在执行中` };
    }

    const controller = taskAbortControllers.get(id);
    if (controller) {
        controller.abort();
        return { success: true, message: `已发送取消信号给任务 "${id}"，任务将在当前请求完成后终止` };
    }

    return { success: false, message: `任务 "${id}" 正在执行但无法取消（未找到控制器）` };
}

// --- 执行历史管理 ---
const HISTORY_PATH = path.join(__dirname, 'heartbeat_history.json');
const MAX_HISTORY_PER_TASK = 50;
let history = {};

function loadHistory() {
    try {
        if (fs.existsSync(HISTORY_PATH)) {
            history = JSON.parse(fs.readFileSync(HISTORY_PATH, 'utf8'));
        }
    } catch (e) {
        console.error('[AgentHeartbeat] 历史记录加载失败:', e.message);
        history = {};
    }
}

function saveHistory() {
    try {
        fs.writeFileSync(HISTORY_PATH, JSON.stringify(history, null, 2), 'utf8');
    } catch (e) {
        console.error('[AgentHeartbeat] 历史记录保存失败:', e.message);
    }
}

function addHistoryRecord(id, record) {
    if (!history[id]) history[id] = [];
    history[id].unshift(record);
    if (history[id].length > MAX_HISTORY_PER_TASK) {
        history[id] = history[id].slice(0, MAX_HISTORY_PER_TASK);
    }
    saveHistory();
}

// --- SSE 客户端管理 ---
module.exports = {initialize, shutdown, processToolCall};
