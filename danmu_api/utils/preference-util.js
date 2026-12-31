import { globals } from '../configs/globals.js';
import { log } from './log-util.js';
import { sha256 } from './codec-util.js';
import { runPipeline, setRedisKey } from './redis-util.js';
import { setLocalRedisKey } from './local-redis-util.js';
import {
  MAX_MATCH_CONTEXTS, canPersistCacheKey, getLastSearch, setLastSearch, setPreferForTitle, writeCacheToFile,
} from './cache-util.js';
import { extractEpisodeNumberFromTitle, getExplicitSeasonNumber, stripEpisodePlatform, titleMatches } from './common-util.js';

const MAP_KEY = 'lastSelectMap';
const CONTEXTS = 'danmu:match:contexts';
const ORDER = 'danmu:match:order';
const TIMEOUT_MS = 1000;
let selectionRevision = 0;
const hasUpstash = () => globals.redisValid && globals.redisUrl && globals.redisToken;
const redisFirst = () => hasUpstash() && globals.preferenceRedisFirst;
const shareContext = () => hasUpstash() && globals.preferenceContextPersist;
const report = (reason, level = 'info') => log(level, '[match] [preference] ' + reason);

// 同一出口下尽量区分设备。传给 Redis 的字段只包含摘要，不写入原始 IP、设备标识或 UA。
export function preferenceClient(ip, headers) {
  if (!ip || ip === 'unknown') return null;
  const device = headers?.get('x-device-id') || headers?.get('user-agent') || '';
  return JSON.stringify([ip, device.slice(0, 256)]);
}

function clientField(client) {
  return sha256(encodeURIComponent(client)).map(byte => byte.toString(16).padStart(2, '0')).join('');
}

async function pipeline(commands) {
  const results = await runPipeline(commands, { timeoutMs: TIMEOUT_MS });
  if (!Array.isArray(results) || results.length !== commands.length ||
      results.some(row => !row || row.error || row.result === undefined)) {
    throw new Error('偏好数据请求失败');
  }
  return results.map(row => row.result);
}

function parsePreferences(raw) {
  if (raw === null) return new Map();
  const data = JSON.parse(raw);
  if (!data || Array.isArray(data) || typeof data !== 'object') throw new Error('偏好格式异常');
  const entries = new Map(Object.entries(data));
  for (const entry of entries.values()) {
    if (!entry || typeof entry !== 'object' || Array.isArray(entry) ||
        (entry.animeIds != null && !Array.isArray(entry.animeIds)) ||
        Object.values(entry.offsets ?? {}).some(value => typeof value !== 'string')) {
      throw new Error('偏好内容异常');
    }
  }
  return entries;
}

// 匹配开始时取得一次完整快照，旧标题、映射规则和本季选源都从这一份数据判断。
// 保留本实例搜索积累的作品 ID 索引，不替换分集映射或重载其它业务缓存。
export async function refreshPreferences() {
  if (!globals.rememberLastSelect || !redisFirst()) return;
  const local = globals.lastSelectMap;
  const revision = selectionRevision;
  try {
    const [raw] = await pipeline([['GET', MAP_KEY]]);
    if (raw === null || local !== globals.lastSelectMap || revision !== selectionRevision) return;
    const snapshot = parsePreferences(raw);
    const indexes = new Map();
    for (const [key, entry] of local) {
      if (!entry.animeIds?.length) continue;
      const remote = snapshot.get(key);
      if (remote) remote.animeIds = [...new Set([...entry.animeIds, ...(remote.animeIds || [])])];
      else indexes.set(key, { animeIds: entry.animeIds });
    }
    // 旧实例的索引不能挤掉远端偏好。先放索引，再按原顺序还原远端条目。
    const combined = new Map([...indexes, ...snapshot]);
    while (combined.size > Math.max(1, globals.MAX_LAST_SELECT_MAP)) combined.delete(combined.keys().next().value);
    globals.lastSelectMap = combined;
    report('已读取 Redis 最新偏好');
  } catch {
    report('Redis 偏好读取失败，沿用本地记录', 'warn');
  }
}

// 不限时也限制客户端数量。最近一次 /match 替换旧上下文，手动切源不修改计时起点。
const STORE_MATCH = `
local previous = redis.call('ZSCORE', KEYS[2], ARGV[1])
if previous and tonumber(previous) > tonumber(ARGV[2]) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
local overflow = redis.call('ZCARD', KEYS[2]) - tonumber(ARGV[4])
if overflow > 0 then
  local old = redis.call('ZRANGE', KEYS[2], 0, overflow - 1)
  redis.call('HDEL', KEYS[1], unpack(old))
  redis.call('ZREMRANGEBYRANK', KEYS[2], 0, overflow - 1)
end
return 1`;

export async function rememberMatch(client, data) {
  if (!client) return;
  const context = setLastSearch(client, data);
  if (!globals.rememberLastSelect || !shareContext()) return;
  try {
    await pipeline([['EVAL', STORE_MATCH, 2, CONTEXTS, ORDER, clientField(client),
      context.timestamp, JSON.stringify(context), MAX_MATCH_CONTEXTS]]);
  } catch {
    report('匹配上下文共享失败，保留本地记录', 'warn');
  }
}

function selectionReason(context, item) {
  if (!context?.title || context.season == null || !context.episode || !item.episodeTitle ||
      !Number.isFinite(context.timestamp)) return '缺少有效匹配上下文';
  const age = item.startedAt - context.timestamp;
  if (age < 0 || item.startedAt < context.selectedAt) return '请求早于当前匹配或最近一次选择';
  const window = globals.preferenceWindowMinutes;
  if (window > 0 && age >= window * 60_000) return '已超出手动选源窗口';
  if (String(context.selectedId ?? context.episodeId) === String(item.commentId)) return '自动结果或重复请求';
  const titles = [item.animeTitle, ...(Array.isArray(item.aliases) ? item.aliases : [])];
  const queries = [context.title];
  if (context.autoMatchMappingApplied && context.mappingTargetTitle) queries.push(context.mappingTargetTitle);
  if (!titles.some(title => title && queries.some(query => titleMatches(title, query, null, true)))) {
    return '标题与最近匹配不一致';
  }
  // 已配置的季集映射允许手动校正目标集号。普通顺播不能把下一集记作上一集的偏移。
  if (!context.autoMatchMappingApplied) {
    const season = getExplicitSeasonNumber(item.animeTitle);
    if (season != null && season !== Number(context.season)) return '非当前季';
    const label = stripEpisodePlatform(item.episodeTitle).replace(/話/g, '话');
    const episode = extractEpisodeNumberFromTitle(label, true);
    const backToOriginal = String(item.commentId) === String(context.episodeId);
    if (!backToOriginal && episode !== Number(context.episode)) return '无法确认同一集';
  }
  return null;
}

// 仍使用原有 JSON 格式。只有读到的上下文和偏好快照都未改变，才一起提交，防止旧实例覆盖新选择。
const COMMIT_SELECTION = `
if ARGV[1] ~= '' and redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return -1 end
if ARGV[4] ~= '' then
  if (redis.call('GET', KEYS[1]) or '') ~= ARGV[3] then return 0 end
  redis.call('SET', KEYS[1], ARGV[4])
end
if ARGV[1] ~= '' then redis.call('HSET', KEYS[2], ARGV[1], ARGV[5]) end
return 1`;

function applySelection(context, item, target) {
  const offset = context.episode + ':' + item.episodeTitle;
  setPreferForTitle(context.title, item.animeId, item.source, context.season, offset, target);
}

async function readSelection(field, writeMap, local) {
  const commands = [];
  if (field) commands.push(['HGET', CONTEXTS, field]);
  if (writeMap) commands.push(['GET', MAP_KEY]);
  if (!commands.length) return { context: local };
  const values = await pipeline(commands);
  const rawContext = field ? values.shift() : null;
  const rawMap = writeMap ? values.shift() : null;
  const context = field ? (rawContext ? JSON.parse(rawContext) : null) : local;
  // 共享上下文写入失败时，本机可能持有更新的匹配。只在本地处理，避免把选择绑定给旧匹配。
  if (local?.timestamp > (context?.timestamp ?? 0)) return { context: local };
  return { context, rawContext, rawMap, canCommit: true };
}

async function commitSelection(field, writeMap, state, item, next) {
  const { context, rawContext, rawMap } = state;
  let serialized = '';
  if (writeMap) {
    const snapshot = parsePreferences(rawMap);
    applySelection(context, item, snapshot);
    serialized = JSON.stringify(Object.fromEntries(snapshot));
  }
  const [result] = await pipeline([['EVAL', COMMIT_SELECTION, 2, MAP_KEY, CONTEXTS, field,
    rawContext || '', rawMap || '', serialized, JSON.stringify(next)]]);
  if (![0, 1, -1].includes(result)) throw new Error('条件写入响应无效');
  return result;
}

async function saveSelection(client, item) {
  const field = shareContext() ? clientField(client) : '';
  const writeMap = redisFirst() && canPersistCacheKey(MAP_KEY, 'upstash');
  const local = getLastSearch(client);
  if (!field && !local) return;
  let state = { context: local };
  let next;
  let saved = false;

  // 写入冲突只重读一次。Redis 超时或不可用时保留本地体验，不阻断弹幕响应。
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      state = await readSelection(field, writeMap, local);
    } catch {
      report('Redis 上下文读取异常，使用本地记录', 'warn');
      state = { context: local };
    }
    if (local !== getLastSearch(client)) return report('本地匹配已切换，忽略延迟返回');
    const reason = selectionReason(state.context, item);
    if (reason) return report(reason);
    next = { ...state.context, selectedId: item.commentId, selectedAt: item.startedAt };
    if (!state.canCommit) break;
    try {
      const result = await commitSelection(field, writeMap, state, item, next);
      if (result === 1) {
        saved = writeMap;
        break;
      }
      if (result === -1 || attempt === 1) return report('匹配或偏好已更新，跳过旧请求');
    } catch {
      report('Redis 选源写入异常，降级为本地偏好', 'warn');
      break;
    }
  }

  if (local !== getLastSearch(client)) return report('本地匹配已切换，忽略延迟返回');
  selectionRevision++;
  applySelection(next, item, globals.lastSelectMap);
  setLastSearch(client, next, next.timestamp);
  report(saved ? '手动偏好已写入 Redis' : '手动偏好已写入内存');
  // 文件、本地 Redis 及旧版写入沿用原有后端，各自失败不影响其它后端。
  const tasks = [];
  if (globals.localCacheValid) tasks.push(writeCacheToFile(MAP_KEY, JSON.stringify(Object.fromEntries(globals.lastSelectMap))));
  if (globals.localRedisValid) tasks.push(setLocalRedisKey(MAP_KEY, globals.lastSelectMap, { timeoutMs: TIMEOUT_MS }));
  if (globals.redisValid && !redisFirst()) tasks.push(setRedisKey(MAP_KEY, globals.lastSelectMap, { timeoutMs: TIMEOUT_MS }));
  if (tasks.length) await Promise.allSettled(tasks);
}

export async function recordSelection(client, item) {
  if (!globals.rememberLastSelect || !client || !item.animeId || !item.source) return;
  try {
    await saveSelection(client, item);
  } catch {
    report('记录偏好失败，继续返回弹幕', 'warn');
  }
}
