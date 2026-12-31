import { globals } from '../configs/globals.js';
import { log } from './log-util.js';
import { sha256 } from './codec-util.js';
import { runPipeline, setRedisKey } from './redis-util.js';
import { setLocalRedisKey } from './local-redis-util.js';
import {
  MAX_MATCH_CONTEXTS, canPersistCacheKey, getLastSearch, getPreferAnimeId, resolveAnimeById,
  setLastSearch, setPreferForTitle, writeCacheToFile,
} from './cache-util.js';
import { extractEpisodeNumberFromTitle, extractYear, getExplicitSeasonNumber, normalizeTitleForMatch, stripEpisodePlatform, titleMatches } from './common-util.js';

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

// 自动匹配和播放器搜索各读取一次快照，旧标题、映射规则和本季选源都从这一份数据判断。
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

// 搜索上下文只保留剧名、季集和有限个候选标识，不保存剧集列表和播放链接。
const MAX_CANDIDATES = 64;
const SEASON_SUFFIX = /\s*(?:第\s*[\d零一二三四五六七八九十百两]+\s*[季期部]|(?:season|s|part)\s*\d+)$/i;

function episodeNumber(label) {
  return extractEpisodeNumberFromTitle(stripEpisodePlatform(label || '').replace(/話/g, '话'), true);
}

function sameSource(candidate, item) {
  return String(candidate.animeId) === String(item.animeId) && (!candidate.source || candidate.source === item.source);
}

function episodeLink(links, episode) {
  return links?.find(link => episodeNumber(link.episodeTitle ?? link.title) === episode);
}

// 两个搜索入口都在原有过滤、按剧优选之后调用。只移动该季的优选项，不能修改共享搜索缓存。
export function orderCatalog(catalog, ranked, query, season, episode, linksFor) {
  if (!globals.rememberLastSelect || !ranked.length || !query || query.length > 256 ||
      (episode != null && (!Number.isSafeInteger(episode) || episode <= 0))) return ranked;
  query = query.trim();
  const requestedSeason = season ?? getExplicitSeasonNumber(query) ?? 1;
  if (!Number.isSafeInteger(requestedSeason) || requestedSeason < 0) return ranked;
  const base = query.replace(SEASON_SUFFIX, '').trim();
  const title = base && base !== query && getPreferAnimeId(query, requestedSeason)[0] == null ? base : query;
  const [animeId, source] = getPreferAnimeId(title, requestedSeason);
  const candidates = [];
  let preferred = -1;
  for (const [index, anime] of ranked.entries()) {
    if (!anime.animeId || !anime.animeTitle) continue;
    const candidateSeason = getExplicitSeasonNumber(anime.animeTitle);
    if (candidateSeason != null && candidateSeason !== requestedSeason) continue;
    if (requestedSeason === 0 && candidateSeason !== 0) continue;
    const link = episode == null ? null : episodeLink(linksFor(anime), episode);
    if (episode != null && !link) continue;
    const candidate = { animeId: anime.animeId, source: anime.source, episodeId: link?.episodeId ?? link?.id };
    if (preferred < 0 && animeId != null && sameSource({ animeId, source }, candidate)) {
      preferred = index;
      candidates.unshift(candidate);
    } else if (candidates.length < MAX_CANDIDATES) {
      candidates.push(candidate);
    }
  }
  if (candidates.length && catalog.client) {
    catalog.context = { title, season: requestedSeason, episode, hasPreference: animeId != null, candidates: candidates.slice(0, MAX_CANDIDATES) };
  }
  if (preferred <= 0) return ranked;
  return [ranked[preferred], ...ranked.slice(0, preferred), ...ranked.slice(preferred + 1)];
}

export async function rememberCatalog({ client, startedAt, context }) {
  if (context) await rememberMatch(client, context, startedAt);
}

// 搜索可能比之后的匹配更晚完成。按请求开始时间比较，旧搜索不能覆盖较新的播放上下文。
const STORE_MATCH = `
local previous = redis.call('ZSCORE', KEYS[2], ARGV[1])
if previous and tonumber(previous) > tonumber(ARGV[2]) then return 0 end
local detail = ARGV[1] .. ':detail'
if ARGV[5] then
  redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[3])
  redis.call('HSET', KEYS[1], detail, ARGV[5])
else
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
  redis.call('HDEL', KEYS[1], detail)
end
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
local overflow = redis.call('ZCARD', KEYS[2]) - tonumber(ARGV[4])
if overflow > 0 then
  local old = redis.call('ZRANGE', KEYS[2], 0, overflow - 1)
  for i = 1, #old do old[#old + 1] = old[i] .. ':detail' end
  redis.call('HDEL', KEYS[1], unpack(old))
  redis.call('ZREMRANGEBYRANK', KEYS[2], 0, overflow - 1)
end
return 1`;

// Hills 顺播时可能只有详情和弹幕两个请求。详情只能标记下一次请求，不能单独改写选源或重置窗口。
export function rememberBangumi(client, anime, at) {
  if (!client || !globals.rememberLastSelect || !anime.animeId || !anime.source) return;
  return rememberMatch(client, { detail: { animeId: anime.animeId, source: anime.source, at } }, at);
}

function lastActivity(context) {
  return Math.max(context?.timestamp || 0, context?.selectedAt || 0, context?.detail?.at || 0);
}

export async function rememberMatch(client, data, timestamp = Date.now()) {
  if (!client) return;
  const previous = getLastSearch(client);
  if (lastActivity(previous) > timestamp) return;
  const context = data.detail
    ? setLastSearch(client, { ...previous, ...data }, previous?.timestamp ?? timestamp)
    : setLastSearch(client, data, timestamp);
  if (!globals.rememberLastSelect || !shareContext()) return;
  try {
    await pipeline([['EVAL', STORE_MATCH, 2, CONTEXTS, ORDER, clientField(client),
      timestamp, JSON.stringify(data.detail ? { timestamp } : context), MAX_MATCH_CONTEXTS,
      ...(data.detail ? [JSON.stringify(data.detail)] : [])]]);
  } catch {
    report('匹配上下文共享失败，保留本地记录', 'warn');
  }
}

// 搜索后的第一次有效弹幕请求提供集号。首选项、缺集后的首个可用项只建立基准，
// 只有同一集有其它可用来源且选中了不同候选时，才推断为一次手动切换。
function catalogSelection(context, item) {
  const { candidates } = context;
  const selected = candidates.find(candidate => sameSource(candidate, item));
  if (!selected || (selected.episodeId != null && String(selected.episodeId) !== String(item.commentId))) {
    return { reason: '所选弹幕不属于本次搜索的候选集' };
  }
  const episode = context.episode ?? episodeNumber(item.episodeTitle);
  if (!episode) return { reason: '无法确认本次搜索的集号' };
  let automatic = false;
  if (context.selectedId == null) {
    const first = candidates[0];
    // 已有偏好时，客户端可能直接复用上次的弹幕 ID 或在首选失败后重试其它源。
    // 首次请求只有经过对应详情才可覆盖旧偏好，之后仍可在同一集主动切换。
    const confirmed = context.detail && sameSource(context.detail, item);
    automatic = first === selected || (context.hasPreference && !confirmed);
    if (!automatic && first.episodeId == null) {
      // 按剧名搜索没有指定集数。优选源没有该集或详情已失效时，不把回退误记成手动选择。
      const detail = resolveAnimeById(first.animeId, null, first.source);
      automatic = !detail || !sameSource(first, detail) || !episodeLink(detail.links, episode);
    }
  }
  return { context: { ...context, episode }, automatic };
}

function selectionReason(context, item) {
  if (!context?.title || context.season == null || !context.episode || !item.episodeTitle ||
      !Number.isFinite(context.timestamp)) return '缺少有效匹配上下文';
  const age = item.startedAt - context.timestamp;
  if (age < 0 || item.startedAt < context.selectedAt) return '请求早于当前匹配或最近一次选择';
  const window = globals.preferenceWindowMinutes;
  if (window > 0 && age >= window * 60_000) return '已超出手动选源窗口';
  // 同一作品可能存在不同译名。只有本次候选与随后请求的详情均指向该作品时才接受别名。
  // 仅凭旧匹配或其它剧集的详情，仍要通过原有的标题校验。
  const verifiedCandidate = context.candidates && context.detail && sameSource(context.detail, item);
  if (!verifiedCandidate) {
    const titles = [item.animeTitle, ...(Array.isArray(item.aliases) ? item.aliases : [])];
    const queries = [context.title];
    if (context.autoMatchMappingApplied && context.mappingTargetTitle) queries.push(context.mappingTargetTitle);
    if (!titles.some(title => title && queries.some(query => titleMatches(title, query, null, true)))) {
      return '标题与最近匹配不一致';
    }
  }
  // 已配置的季集映射允许手动校正目标集号。普通顺播不能把下一集记作上一集的偏移。
  if (!context.autoMatchMappingApplied) {
    const season = getExplicitSeasonNumber(item.animeTitle);
    if (season != null && season !== Number(context.season)) return '非当前季';
    const episode = episodeNumber(item.episodeTitle);
    const backToOriginal = String(item.commentId) === String(context.episodeId);
    if (!backToOriginal && episode !== Number(context.episode)) return '无法确认同一集';
  }
  return null;
}

// 仅在已有搜索/匹配不能解释播放，或已进入直接顺播时，才使用详情推断选择。
// 同一集需要先后两次有效播放。换剧、换季、换集仅更新基准，原有来源偏好保持不变。
function playbackChoice(context, item) {
  const detail = context?.detail;
  if (item.startedAt < lastActivity(context)) return { reason: '播放请求早于最近的详情或匹配' };
  // 重试不得把原本的搜索/匹配降级成直接播放，否则会丢失候选集、季集映射和计时起点。
  if (String(context?.selectedId ?? context?.episodeId) === String(item.commentId)) {
    return { reason: '自动结果或重复请求' };
  }
  const linked = detail && sameSource(detail, item);
  if (!context?.direct) {
    const choice = context?.candidates ? catalogSelection(context, item) : { context };
    const reason = choice.reason || selectionReason(choice.context, item);
    if (!reason || !linked) return { ...choice, reason };
  }
  if (!linked) return { reason: '缺少对应来源的剧集详情' };
  const episode = episodeNumber(item.episodeTitle);
  const name = (item.animeTitle || '').replace(/【[^】]*】\s*from\s+[^【】]+$/i, '')
    .replace(/\s*[（(]\s*(?:(?:19|20)\d{2}|N\/A)?\s*[)）]$/, '').trim();
  const title = name.replace(SEASON_SUFFIX, '').trim();
  if (!title || title.length > 256 || !episode) return { reason: '无法确认直接播放的剧名或集号' };
  const season = getExplicitSeasonNumber(name) ?? 1;
  const direct = { animeId: item.animeId, source: item.source, year: extractYear(item.animeTitle) };
  const sameEpisode = context.episode === episode && context.season === season &&
    (!context.direct?.year || !direct.year || context.direct.year === direct.year) &&
    normalizeTitleForMatch(context.title).toLowerCase() === normalizeTitleForMatch(title).toLowerCase();
  if (sameEpisode) {
    if (!context.direct) return { reason: '保留同集已有的匹配和选源窗口' };
    if (sameSource(context.direct, item)) return { reason: '直接播放重复请求' };
    return { context: { ...context, direct }, reason: selectionReason(context, item) };
  }
  return { context: { title, season, episode, episodeId: item.commentId, timestamp: detail.at, direct }, automatic: true };
}

// 仍使用原有 JSON 格式。只有读到的上下文和偏好快照都未改变，才一起提交，防止旧实例覆盖新选择。
const COMMIT_SELECTION = `
if ARGV[1] ~= '' and redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return -1 end
if ARGV[1] ~= '' and (redis.call('HGET', KEYS[2], ARGV[1] .. ':detail') or '') ~= ARGV[6] then return -1 end
if ARGV[4] ~= '' then
  if (redis.call('GET', KEYS[1]) or '') ~= ARGV[3] then return 0 end
  redis.call('SET', KEYS[1], ARGV[4])
end
if ARGV[1] ~= '' then
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[5])
  redis.call('HDEL', KEYS[2], ARGV[1] .. ':detail')
  redis.call('ZADD', KEYS[3], ARGV[7], ARGV[1])
end
return 1`;

function applySelection(context, item, target) {
  const offset = context.episode + ':' + item.episodeTitle;
  setPreferForTitle(context.title, item.animeId, item.source, context.season, offset, target);
}

async function readSelection(field, writeMap, local) {
  const commands = [];
  if (field) commands.push(['HGET', CONTEXTS, field], ['HGET', CONTEXTS, field + ':detail']);
  if (writeMap) commands.push(['GET', MAP_KEY]);
  if (!commands.length) return { context: local };
  const values = await pipeline(commands);
  const rawContext = field ? values.shift() : null;
  const rawDetail = field ? values.shift() : null;
  const rawMap = writeMap ? values.shift() : null;
  const context = field ? (rawContext ? JSON.parse(rawContext) : null) : local;
  if (context && rawDetail) context.detail = JSON.parse(rawDetail);
  // 共享上下文写入失败时，本机可能持有更新的匹配。只在本地处理，避免把选择绑定给旧匹配。
  if (lastActivity(local) > lastActivity(context)) return { context: local };
  return { context, rawContext, rawDetail, rawMap, canCommit: true };
}

async function commitSelection(field, writeMap, state, item, next) {
  const { rawContext, rawMap } = state;
  let serialized = '';
  if (writeMap) {
    const snapshot = parsePreferences(rawMap);
    applySelection(next, item, snapshot);
    serialized = JSON.stringify(Object.fromEntries(snapshot));
  }
  // 同步更新最近活动时间，防止其它实例的旧搜索覆盖新选择。选源窗口仍从原 timestamp 起算。
  const [result] = await pipeline([['EVAL', COMMIT_SELECTION, 3, MAP_KEY, CONTEXTS, ORDER, field,
    rawContext || '', rawMap || '', serialized, JSON.stringify(next), state.rawDetail || '', next.selectedAt]]);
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
  let automatic = false;

  // 写入冲突只重读一次。Redis 超时或不可用时保留本地体验，不阻断弹幕响应。
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      state = await readSelection(field, writeMap, local);
    } catch {
      report('Redis 上下文读取异常，使用本地记录', 'warn');
      state = { context: local };
    }
    if (local !== getLastSearch(client)) return report('本地匹配已切换，忽略延迟返回');
    const choice = playbackChoice(state.context, item);
    if (choice.reason) return report(choice.reason);
    automatic = Boolean(choice.automatic);
    next = { ...choice.context, selectedId: item.commentId, selectedAt: item.startedAt };
    delete next.detail;
    if (!state.canCommit || (automatic && !field)) break;
    try {
      const result = await commitSelection(field, writeMap && !automatic, state, item, next);
      if (result === 1) {
        saved = writeMap && !automatic;
        break;
      }
      if (result === -1 || attempt === 1) return report('匹配或偏好已更新，跳过旧请求');
    } catch {
      report('Redis 选源写入异常，降级为本地偏好', 'warn');
      break;
    }
  }

  if (local !== getLastSearch(client)) return report('本地匹配已切换，忽略延迟返回');
  setLastSearch(client, next, next.timestamp);
  if (automatic) return report(next.direct ? '顺播或首次播放，仅更新播放基准' : '搜索首选或缺集回退，仅记录播放基准');
  selectionRevision++;
  applySelection(next, item, globals.lastSelectMap);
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
