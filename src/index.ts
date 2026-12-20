import express, { Request, Response } from 'express';
import { randomUUID } from 'crypto';
import turnstile from './lib/ends/turnstile';
import iuam from './lib/ends/iuam';
import browse from './lib/ends/browse';
import recaptcha from './lib/ends/recaptcha';
import awswaf from './lib/ends/awswaf';
import submit from './lib/ends/submit';
import { connect } from "./lib/browser/br";

const VERSION = '2.2.0';
const num = (v: any, d: number) => { const n = Number(v); return Number.isFinite(n) && n > 0 ? n : d; };
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));

const app = express();
const port = num(process.env.PORT, 8742);
const authToken = process.env.AUTH_TOKEN || process.env.authToken || null;

const BROWSER_LIMIT = num(process.env.BROWSER_LIMIT || process.env.browserLimit, 8);
const MAX_QUEUE = num(process.env.MAX_QUEUE, 100);
const QUEUE_TIMEOUT = num(process.env.QUEUE_TIMEOUT, 30000);
const POOL_SIZE = process.env.PAGE_POOL_SIZE !== undefined ? Math.max(0, Number(process.env.PAGE_POOL_SIZE) || 0) : 3;
const HEALTH_INTERVAL = num(process.env.HEALTH_INTERVAL, 30000);
const HEALTH_FAILS = num(process.env.HEALTH_FAILS, 3);
const RECYCLE_AFTER = num(process.env.RECYCLE_AFTER, 300);
const MAX_INIT_FAILS = num(process.env.MAX_INIT_FAILS, 5);
(global as any).timeOut = num(process.env.TIMEOUT || process.env.timeOut, 60000);

const CACHE_TTL = 30 * 60 * 1000;
const memoryCache: { [key: string]: { expireAt: number; value: any } } = {};

function readCache(key: string): any {
    const entry = memoryCache[key];
    if (entry && Date.now() < entry.expireAt) return entry.value;
    if (entry) delete memoryCache[key];
    return null;
}

function writeCache(key: string, value: any, ttl: number = CACHE_TTL) {
    memoryCache[key] = { expireAt: Date.now() + ttl, value };
}

// --- Async job queue ---------------------------------------------------
// Decouples the HTTP request/response cycle from browser execution so a
// slow solve (up to 180s, see `execute`'s timeout clamp) never holds a
// connection open past Heroku's 30s router deadline (H12). A request is
// validated synchronously, then handed to the existing `execute()`
// pipeline in the background; the caller polls GET /job/:id for the result.
interface Job {
    id: string;
    mode: string;
    status: 'queued' | 'processing' | 'done';
    createdAt: number;
    finishedAt?: number;
    httpStatus?: number;
    body?: any;
}

const MAX_JOBS = num(process.env.MAX_JOBS, 500);
const JOB_TTL = num(process.env.JOB_TTL, 10 * 60 * 1000);
const jobs = new Map<string, Job>();

function newJob(mode: string): Job | null {
    if (jobs.size >= MAX_JOBS) return null;
    const job: Job = { id: randomUUID(), mode, status: 'queued', createdAt: Date.now() };
    jobs.set(job.id, job);
    return job;
}

function finishJob(job: Job, httpStatus: number, body: any) {
    job.status = 'done';
    job.httpStatus = httpStatus;
    job.body = body;
    job.finishedAt = Date.now();
}

function sweepJobs() {
    const now = Date.now();
    for (const [id, job] of jobs) {
        if (job.finishedAt && now - job.finishedAt > JOB_TTL) jobs.delete(id);
    }
}
setInterval(sweepJobs, 60000);
// -------------------------------------------------------------------------

app.use(express.json({ limit: '2mb' }));
app.use(express.urlencoded({ extended: true }));

let browser: any = null;
let handle: { killAll: () => void } | null = null;
let initPromise: Promise<any> | null = null;
let initFails = 0;
let served = 0;
let recycling = false;
const startedAt = Date.now();
const pagePool: any[] = [];

let running = 0;
const waiters: { resolve: (ok: boolean) => void; timer: any }[] = [];

function acquire(): Promise<boolean> {
    if (running < BROWSER_LIMIT) { running++; return Promise.resolve(true); }
    if (waiters.length >= MAX_QUEUE) return Promise.resolve(false);
    return new Promise(resolve => {
        const w: any = { resolve };
        w.timer = setTimeout(() => {
            const i = waiters.indexOf(w);
            if (i >= 0) waiters.splice(i, 1);
            resolve(false);
        }, QUEUE_TIMEOUT);
        waiters.push(w);
    });
}

function release() {
    const w = waiters.shift();
    if (w) { clearTimeout(w.timer); w.resolve(true); }
    else running--;
}

async function initBrowser() {
    if (browser && browser.isConnected()) return browser;
    if (initPromise) return initPromise;

    initPromise = (async () => {
        try {
            const isWindows = process.platform === "win32";
            const res = await connect({
                headless: false,
                turnstile: true,
                connectOption: { defaultViewport: null },
                disableXvfb: isWindows,
            });
            const b: any = res.browser;
            browser = b;
            handle = res;
            initFails = 0;
            b.on('disconnected', () => {
                console.log('Browser disconnected, will reconnect on next request');
                if (browser === b) {
                    browser = null;
                    handle = null;
                    pagePool.length = 0;
                }
            });
            return b;
        } catch (error) {
            initFails++;
            console.error(`Failed to initialize browser (${initFails}/${MAX_INIT_FAILS}):`, error);
            if (initFails >= MAX_INIT_FAILS) {
                console.error('Browser cannot start, exiting so the supervisor restarts the process');
                process.exit(1);
            }
            throw error;
        } finally {
            initPromise = null;
        }
    })();
    return initPromise;
}

async function restartBrowser(reason: string) {
    if (recycling) return;
    recycling = true;
    console.log(`Restarting browser: ${reason}`);
    const b = browser;
    const h = handle;
    browser = null;
    handle = null;
    pagePool.length = 0;
    served = 0;
    try { if (b) await Promise.race([b.close(), sleep(3000)]); } catch { }
    try { if (h) h.killAll(); } catch { }
    try {
        await initBrowser();
        await fillPool();
    } catch { }
    recycling = false;
}

async function createFreshPage() {
    const b = await initBrowser();
    return await b.newPage();
}

let filling = false;

async function fillPool() {
    if (filling) return;
    filling = true;
    try {
        while (browser && pagePool.length < POOL_SIZE) {
            try {
                pagePool.push(await createFreshPage());
            } catch {
                break;
            }
        }
    } finally {
        filling = false;
    }
}

interface ParsedProxy { server: string; username?: string; password?: string; }

function parseProxy(raw: any, headers: any = {}): ParsedProxy | null {
    const hs = headers['x-proxy-server'];
    if (hs) {
        return {
            server: String(hs),
            username: headers['x-proxy-username'] ? String(headers['x-proxy-username']) : undefined,
            password: headers['x-proxy-password'] ? String(headers['x-proxy-password']) : undefined,
        };
    }
    if (!raw) return null;
    try {
        if (typeof raw === 'string') {
            const u = new URL(raw);
            return {
                server: `${u.protocol}//${u.host}`,
                username: u.username ? decodeURIComponent(u.username) : undefined,
                password: u.password ? decodeURIComponent(u.password) : undefined,
            };
        }
        if (typeof raw === 'object') {
            let server = raw.server || raw.url || '';
            let username = raw.username;
            let password = raw.password;
            if (!server && raw.host && raw.port) server = `${raw.protocol || 'http'}://${raw.host}:${raw.port}`;
            if (server && /^[a-z]+:\/\/[^/]*@/i.test(server)) {
                const u = new URL(server);
                server = `${u.protocol}//${u.host}`;
                username = username || (u.username ? decodeURIComponent(u.username) : undefined);
                password = password || (u.password ? decodeURIComponent(u.password) : undefined);
            }
            if (!server) return null;
            return { server: String(server), username, password };
        }
    } catch { }
    return null;
}

async function getPage(proxy: ParsedProxy | null) {
    const b = await initBrowser();

    if (proxy && proxy.server) {
        const context = await b.createBrowserContext({ proxyServer: proxy.server });
        try {
            const page = await context.newPage();
            if (proxy.username) await page.authenticate({ username: proxy.username, password: proxy.password || '' });
            return { page, context };
        } catch (err) {
            await context.close().catch(() => { });
            throw err;
        }
    }

    let page = null;
    while (pagePool.length > 0) {
        const candidate = pagePool.shift();
        try {
            if (!candidate.isClosed()) {
                page = candidate;
                break;
            }
        } catch { }
    }

    if (!page) {
        page = await createFreshPage();
    }

    fillPool().catch(() => { });

    return { page, context: null as any };
}

function normalizePayload(data: any) {
    return {
        ...data,
        domain: data.domain || data.url,
        siteKey: data.siteKey || data.sitekey,
    };
}

async function withDeadline<T>(p: Promise<T>, ms: number): Promise<T> {
    let timer: any;
    const dl = new Promise<never>((_, rej) => { timer = setTimeout(() => rej(new Error(`Timeout: request exceeded ${Math.round(ms / 1000)}s`)), ms); });
    try {
        return await Promise.race([p, dl]);
    } finally {
        clearTimeout(timer);
    }
}

async function execute(mode: string, data: any, proxy: ParsedProxy | null): Promise<any> {
    const startTime = Date.now();

    if (!(await acquire())) {
        return { code: 429, message: 'Busy: queue is full or the wait for a free slot timed out, try again shortly', elapsed: ((Date.now() - startTime) / 1000).toFixed(2) + 's' };
    }

    let result: any;
    let page: any = null;
    let context: any = null;

    try {
        const got = await getPage(proxy);
        page = got.page;
        context = got.context;

        const timeout = Math.min(Number(data.timeout) || (global as any).timeOut || 60000, 180000);
        const work = (async () => {
            switch (mode) {
                case "turnstile":
                    return await turnstile(data as any, page)
                        .then(token => ({ code: 200, token }))
                        .catch(err => ({ code: 500, message: err.message }));
                case "iuam":
                    return await iuam(data as any, page)
                        .then(r => ({ code: 200, ...r }))
                        .catch(err => ({ code: 500, message: err.message }));
                case "browse":
                    return await browse(data as any, page)
                        .then(r => ({ ...r }))
                        .catch(err => ({ code: 500, message: err.message }));
                case "recaptcha":
                    return await recaptcha(data as any, page)
                        .then(r => ({ code: 200, ...r }))
                        .catch(err => ({ code: 500, message: err.message }));
                case "awswaf":
                    return await awswaf(data as any, page)
                        .then(r => ({ code: 200, ...r }))
                        .catch(err => ({ code: 500, message: err.message }));
                case "submit":
                    return await submit(data as any, page)
                        .then(r => ({ code: 200, ...r }))
                        .catch(err => ({ code: 500, message: err.message }));
                default:
                    return { code: 400, message: `Invalid mode "${mode}". Use "turnstile", "iuam", "browse", "recaptcha", "awswaf" or "submit".` };
            }
        })();
        result = await withDeadline(work, timeout + 15000);
    } catch (err: any) {
        result = { code: err && /^Timeout/.test(err.message) ? 504 : 500, message: err.message };
    } finally {
        if (page) { try { await page.close(); } catch { } }
        if (context) { try { await context.close(); } catch { } }
        release();
        served++;
        if (served >= RECYCLE_AFTER && running === 0 && !recycling) {
            restartBrowser(`recycle after ${served} requests`).catch(() => { });
        }
    }

    if (proxy && mode === 'browse' && result && !result.code && typeof result.final_url === 'string' && result.final_url.startsWith('chrome-error://')) {
        const last = (result.nav || []).slice(-1)[0];
        result = last && last.status === 407
            ? { code: 502, message: 'Proxy authentication failed (407): check the proxy username and password' }
            : { code: 502, message: 'Page failed to load through the proxy (browser error page)' };
    }

    if (!result.elapsed) {
        result.elapsed = ((Date.now() - startTime) / 1000).toFixed(2) + 's';
    }
    return result;
}

function tokenOk(req: Request, body: any) {
    if (!authToken) return true;
    const header = String(req.headers['x-auth-token'] || '').trim() || String(req.headers['authorization'] || '').replace(/^Bearer\s+/i, '').trim();
    return body?.authToken === authToken || header === authToken;
}

app.get('/', (_req: Request, res: Response) => {
    res.json({
        status: 'running',
        version: VERSION,
        modes: ['turnstile', 'iuam', 'browse', 'recaptcha', 'awswaf', 'submit'],
        endpoints: { solve: 'POST /cloudflare', compat: 'POST /v1', job: 'GET /job/:id', health: 'GET /health' },
    });
});

app.get('/health', async (req: Request, res: Response) => {
    let connected = !!(browser && browser.isConnected());
    let deep: boolean | undefined;
    if (connected && req.query.deep) {
        try {
            await Promise.race([browser.version(), sleep(3000).then(() => { throw new Error('probe timeout'); })]);
            deep = true;
        } catch {
            deep = false;
            connected = false;
        }
    }
    res.status(connected ? 200 : 503).json({
        ok: connected,
        browser: !!(browser && browser.isConnected()),
        deep,
        pages_ready: pagePool.length,
        running,
        queued: waiters.length,
        limit: BROWSER_LIMIT,
        served,
        uptime_s: Math.round((Date.now() - startedAt) / 1000),
        rss_mb: Math.round(process.memoryUsage().rss / 1048576),
        version: VERSION,
    });
});

app.post('/cloudflare', async (req: Request, res: Response): Promise<any> => {
    const data = normalizePayload(req.body || {});

    if (!data || typeof data.mode !== 'string') {
        return res.status(400).json({ code: 400, message: 'Bad Request: missing or invalid "mode" (use "turnstile", "iuam" or "browse")' });
    }

    if (data.mode !== 'browse' && !data.domain) {
        return res.status(400).json({ code: 400, message: 'Bad Request: missing "url" or "domain"' });
    }

    if ((data.mode === 'turnstile' || data.mode === 'recaptcha') && !data.siteKey) {
        return res.status(400).json({ code: 400, message: `Bad Request: missing "sitekey" for ${data.mode} mode` });
    }

    if (!tokenOk(req, req.body)) {
        return res.status(401).json({ code: 401, message: 'Unauthorized' });
    }

    const proxy = parseProxy(data.proxy, req.headers);
    if (proxy) data.proxy = proxy;
    delete data.authToken;

    let cacheKey = "";
    if (data.mode === "iuam") {
        cacheKey = JSON.stringify(data);
        const cached = readCache(cacheKey);
        if (cached) {
            return res.status(200).json({ ...cached, cached: true, elapsed: '0.00s' });
        }
    }

    const job = newJob(data.mode);
    if (!job) {
        return res.status(503).json({ code: 503, message: `Busy: job store is full (${MAX_JOBS} max), try again shortly` });
    }

    res.status(202).json({ code: 202, job_id: job.id, status: job.status, check: `GET /job/${job.id}` });

    job.status = 'processing';
    execute(data.mode, data, proxy)
        .then(result => {
            if (data.mode === "iuam" && result.code === 200) {
                writeCache(cacheKey, result, Number(data.ttl || data.expire) || CACHE_TTL);
            }
            finishJob(job, result.code ?? 200, result);
        })
        .catch((err: any) => {
            finishJob(job, 500, { code: 500, message: err?.message || 'Unknown error' });
        });
});

app.post('/v1', async (req: Request, res: Response): Promise<any> => {
    const body = req.body || {};
    const startTimestamp = Date.now();
    const v1Reply = (code: number, status: string, message: string, solution?: any) =>
        ({ code, body: { status, message, solution, startTimestamp, endTimestamp: Date.now(), version: VERSION } });
    const replyNow = (code: number, status: string, message: string) => {
        const r = v1Reply(code, status, message);
        return res.status(r.code).json(r.body);
    };

    if (!tokenOk(req, body)) return replyNow(401, 'error', 'Unauthorized');
    if (body.cmd !== 'request.get') return replyNow(400, 'error', `Unsupported cmd "${body.cmd}". Only request.get is supported.`);
    if (!body.url) return replyNow(400, 'error', 'Missing url');

    const proxy = parseProxy(body.proxy, req.headers);
    const data: any = {
        url: body.url,
        referer: body.referer,
        timeout: body.maxTimeout,
        html: 5000000,
        fullCookies: true,
        proxy: proxy || undefined,
    };

    const job = newJob('v1-browse');
    if (!job) return replyNow(503, 'error', `Busy: job store is full (${MAX_JOBS} max), try again shortly`);

    res.status(202).json({ status: 'ok', message: 'Job queued', job_id: job.id, startTimestamp, endTimestamp: Date.now(), version: VERSION });

    job.status = 'processing';
    execute('browse', data, proxy)
        .then(out => {
            let final: { code: number; body: any };
            if (out.code && out.code !== 200) {
                final = v1Reply(500, 'error', out.message || 'Solve failed');
            } else if (/just a moment|attention required|checking your browser/i.test(out.title || '')) {
                final = v1Reply(500, 'error', 'Challenge was not solved before the timeout');
            } else {
                const navs = out.nav || [];
                final = v1Reply(200, 'ok', 'Challenge solved or not present', {
                    url: out.final_url,
                    status: navs.length ? navs[navs.length - 1].status : 200,
                    headers: {},
                    response: out.html || '',
                    cookies: out.cookies || [],
                    userAgent: out.user_agent || '',
                });
            }
            finishJob(job, final.code, final.body);
        })
        .catch((err: any) => {
            const final = v1Reply(500, 'error', err?.message || 'Unknown error');
            finishJob(job, final.code, final.body);
        });
});

app.get('/job/:id', (req: Request, res: Response): any => {
    const job = jobs.get(req.params.id);
    if (!job) {
        return res.status(404).json({ code: 404, message: 'Job not found: unknown id, or result already expired' });
    }
    if (job.status !== 'done') {
        return res.status(202).json({ code: 202, job_id: job.id, status: job.status, elapsed: ((Date.now() - job.createdAt) / 1000).toFixed(2) + 's' });
    }
    res.status(job.httpStatus ?? 200).json(job.body);
});

app.use((_req: Request, res: Response) => {
    res.status(404).json({ code: 404, message: 'Not Found. Use POST /cloudflare, POST /v1, GET /job/:id or GET /health' });
});

function shutdown() {
    try { if (handle) handle.killAll(); } catch { }
    process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
process.on('unhandledRejection', (err: any) => { console.error('Unhandled rejection:', err && err.message ? err.message : err); });
process.on('uncaughtException', (err: any) => { console.error('Uncaught exception:', err && err.message ? err.message : err); });

let probing = false;
let probeFails = 0;

async function watchdog() {
    if (probing || recycling) return;
    probing = true;
    try {
        if (!browser || !browser.isConnected()) {
            await initBrowser();
            await fillPool();
            probeFails = 0;
            return;
        }
        await Promise.race([browser.version(), sleep(8000).then(() => { throw new Error('probe timeout'); })]);
        probeFails = 0;
        if (pagePool.length < POOL_SIZE) await fillPool();
    } catch (err: any) {
        probeFails++;
        console.error(`Health probe failed (${probeFails}/${HEALTH_FAILS}): ${err && err.message}`);
        if (probeFails >= HEALTH_FAILS) {
            probeFails = 0;
            probing = false;
            await restartBrowser('health probe failed');
        }
    } finally {
        probing = false;
    }
}

if (process.env.NODE_ENV !== 'development') {
    const server = app.listen(port, async () => {
        console.log(`\ncf-solver ${VERSION} running on http://localhost:${port}`);
        console.log(`Endpoints: POST /cloudflare, POST /v1, GET /job/:id, GET /health`);
        console.log(`Limit ${BROWSER_LIMIT} concurrent, queue ${MAX_QUEUE}, pool ${POOL_SIZE}, max jobs ${MAX_JOBS}\n`);

        try {
            await initBrowser();
            console.log('Browser initialized');
            await fillPool();
            console.log(`Page pool warmed (${pagePool.length} pages ready)`);
        } catch (err) {
            console.error('Initial browser launch failed (will retry):', err);
        }
        setInterval(() => { watchdog().catch(() => { }); }, HEALTH_INTERVAL);
    });
    try {
        server.timeout = (global as any).timeOut + 30000;
    } catch { }
}

export default app;
