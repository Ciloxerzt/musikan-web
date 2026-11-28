/**
 * Musike server as a Vercel serverless function.
 *
 * This is a thin adapter over the repo's own server modules (../server/src/*).
 * It mirrors the routes of server/src/app.ts, minus the long-lived Fastify
 * server: Vercel invokes this handler per request.
 *
 * What is different from the desktop/server build, and why:
 * - Library (favorites / playlists / history) lives in memory, not in a
 *   file: serverless instances are ephemeral and the filesystem is read-only
 *   outside /tmp. It works within one warm instance but does not persist.
 * - yt-dlp / Deno / FFmpeg binaries do not exist here, so resolveStreams()
 *   falls back to the repo's own direct-audio path (youtubei.js VISIONOS
 *   client, server/src/directAudio.ts). Audio can work; SD/HD video cannot
 *   be resolved without yt-dlp and honestly returns 503.
 * - POST /api/system/ytdlp cannot install tools here and returns the
 *   repo's own real error (noWinget).
 */

import { Readable } from "node:stream";
import {
  ALBUM_ID,
  album,
  ARTIST_ID,
  artist,
  GENRE_ID,
  genre,
  genreArtists,
  genres,
  searchAlbums,
} from "../server/src/browse.js";
import { langOf, msg, tr } from "../server/src/i18n.js";
import * as library from "../server/src/library.js";
import { findVideoFor, radio, search, suggestions } from "../server/src/search.js";
import { invalidate, resolveStreams, type StreamFormat } from "../server/src/ytdlp.js";
import { presentJob, startJob, systemInfo } from "../server/src/system.js";
import { refreshTools } from "../server/src/tools.js";
import { HttpError, VIDEO_ID } from "../server/src/types.js";

// In-memory library: works, but does not survive a cold start (see header).
let libraryJson: string | null = null;
library.useLibraryStorage({
  read: async () => libraryJson,
  write: async (json: string) => {
    libraryJson = json;
  },
});

let toolsReady: Promise<unknown> | null = null;
function ensureTools() {
  // Scans PATH for yt-dlp/deno/ffmpeg; on Vercel it finds none, which the
  // server modules already handle (direct-audio fallback, real errors).
  toolsReady ??= refreshTools().catch(() => undefined);
  return toolsReady;
}

type Req = {
  method?: string;
  url?: string;
  headers: Record<string, string | string[] | undefined>;
  body?: unknown;
  on?: (event: string, listener: (...args: never[]) => void) => void;
};

type Res = {
  statusCode: number;
  setHeader: (name: string, value: string | string[]) => void;
  end: (data?: unknown) => void;
  on: (event: string, listener: (...args: never[]) => void) => void;
  writableEnded?: boolean;
  writableFinished?: boolean;
};

function videoId(params: { id?: string }): string {
  const id = params.id ?? "";
  if (!VIDEO_ID.test(id)) throw new HttpError(400, msg("invalidVideoId"));
  return id;
}

function query(q: unknown): string {
  const s = typeof q === "string" ? q.trim() : "";
  if (!s) throw new HttpError(400, msg("emptyQuery"));
  return s.slice(0, 200);
}

function sendJson(res: Res, status: number, body: unknown) {
  res.statusCode = status;
  res.setHeader("content-type", "application/json; charset=utf-8");
  res.end(JSON.stringify(body));
}

async function readBody(req: Req): Promise<unknown> {
  if (req.body !== undefined) {
    if (typeof req.body === "string") {
      try {
        return JSON.parse(req.body);
      } catch {
        return {};
      }
    }
    return req.body;
  }
  // Vercel usually parses JSON bodies already; fall back to reading the stream.
  const chunks: Buffer[] = [];
  const stream = req as unknown as AsyncIterable<Buffer>;
  if (typeof (stream as AsyncIterable<Buffer>)[Symbol.asyncIterator] === "function") {
    for await (const chunk of stream) chunks.push(Buffer.from(chunk));
    const text = Buffer.concat(chunks).toString("utf8");
    if (!text) return {};
    try {
      return JSON.parse(text);
    } catch {
      return {};
    }
  }
  return {};
}

const PASS_HEADERS = ["content-length", "content-range", "accept-ranges", "last-modified"];

async function proxyStream(req: Req, res: Res, id: string, kind: "audio" | "video") {
  const pick = async (fresh: boolean): Promise<StreamFormat> => {
    if (fresh) invalidate(id);
    const resolved = await resolveStreams(id);
    const fmt = kind === "audio" ? resolved.audio : resolved.video;
    if (!fmt) throw new HttpError(503, msg("noSdVideo"), "tool_missing");
    return fmt;
  };

  const controller = new AbortController();
  res.on("close", () => {
    if (!res.writableFinished) controller.abort();
  });

  const request = async (fmt: StreamFormat) => {
    const headers: Record<string, string> = { ...fmt.headers };
    const range = req.headers.range;
    if (typeof range === "string") headers.Range = range;
    return fetch(fmt.url, { headers, signal: controller.signal });
  };

  let fmt = await pick(false);
  let upstream = await request(fmt);
  if (upstream.status === 403 || upstream.status === 410) {
    await upstream.body?.cancel();
    fmt = await pick(true);
    upstream = await request(fmt);
  }
  if (!upstream.ok || !upstream.body) {
    throw new HttpError(502, msg("streamRefused", { status: upstream.status }), "maybe_outdated");
  }

  res.statusCode = upstream.status;
  res.setHeader("content-type", fmt.mime);
  res.setHeader("cache-control", "no-store");
  for (const h of PASS_HEADERS) {
    const v = upstream.headers.get(h);
    if (v) res.setHeader(h, v);
  }
  if (!upstream.headers.get("accept-ranges")) res.setHeader("accept-ranges", "bytes");

  const body = Readable.fromWeb(upstream.body as never);
  body.on("error", () => body.destroy());
  await new Promise<void>((resolve, reject) => {
    body.on("error", reject);
    res.on("finish", () => resolve());
    body.pipe(res as never);
  });
}

function match(path: string, pattern: string): Record<string, string> | null {
  const p = path.split("/").filter(Boolean);
  const t = pattern.split("/").filter(Boolean);
  if (p.length !== t.length) return null;
  const params: Record<string, string> = {};
  for (let i = 0; i < t.length; i++) {
    const token = t[i]!;
    if (token.startsWith(":")) params[token.slice(1)] = decodeURIComponent(p[i]!);
    else if (token !== p[i]) return null;
  }
  return params;
}

export default async function handler(req: Req, res: Res) {
  await ensureTools();
  const lang = langOf(req);
  try {
    const url = new URL(req.url ?? "/", "http://localhost");
    const path = url.pathname;
    const method = (req.method ?? "GET").toUpperCase();
    const q = (name: string) => url.searchParams.get(name) ?? undefined;
    let m: Record<string, string> | null;

    if (method === "GET" && path === "/api/health") return sendJson(res, 200, { ok: true });

    if (method === "GET" && path === "/api/system") return sendJson(res, 200, await systemInfo(lang));

    if (method === "POST" && path === "/api/system/ytdlp") {
      const body = (await readBody(req)) as { channel?: string };
      const channel = body.channel === "nightly" ? "nightly" : "stable";
      return sendJson(res, 200, presentJob(startJob(channel), lang));
    }

    if (method === "GET" && path === "/api/search") {
      return sendJson(res, 200, { tracks: await search(query(q("q")), q("type") === "video" ? "video" : "song", lang) });
    }

    if (method === "GET" && path === "/api/suggest") {
      const queryText = q("q");
      if (!queryText?.trim()) return sendJson(res, 200, { suggestions: [] });
      return sendJson(res, 200, { suggestions: await suggestions(queryText.trim().slice(0, 100), lang).catch(() => []) });
    }

    if (method === "GET" && (m = match(path, "/api/radio/:id"))) {
      return sendJson(res, 200, { tracks: await radio(videoId(m)) });
    }

    if (method === "GET" && path === "/api/genres") {
      return sendJson(res, 200, { genres: await genres(lang) });
    }

    if (method === "GET" && (m = match(path, "/api/genres/:gid/artists"))) {
      const offset = Number(q("offset") ?? 0);
      if (!GENRE_ID.test(m.gid!)) throw new HttpError(400, msg("invalidGenre"));
      if (!Number.isInteger(offset) || offset < 0 || offset > 1000) throw new HttpError(400, msg("invalidOffset"));
      return sendJson(res, 200, await genreArtists(m.gid!, offset, lang));
    }

    if (method === "GET" && (m = match(path, "/api/genres/:gid"))) {
      if (!GENRE_ID.test(m.gid!)) throw new HttpError(400, msg("invalidGenre"));
      return sendJson(res, 200, await genre(m.gid!, lang));
    }

    if (method === "GET" && (m = match(path, "/api/artists/:aid"))) {
      if (!ARTIST_ID.test(m.aid!)) throw new HttpError(400, msg("invalidArtist"));
      return sendJson(res, 200, await artist(m.aid!, lang));
    }

    if (method === "GET" && (m = match(path, "/api/albums/:alid"))) {
      if (!ALBUM_ID.test(m.alid!)) throw new HttpError(400, msg("invalidAlbum"));
      return sendJson(res, 200, await album(m.alid!, lang));
    }

    if (method === "GET" && path === "/api/search/albums") {
      return sendJson(res, 200, { albums: await searchAlbums(query(q("q")), lang) });
    }

    if (method === "GET" && (m = match(path, "/api/video-for/:id"))) {
      const title = q("title");
      if (!title?.trim()) throw new HttpError(400, msg("missingTitle"));
      const track = await findVideoFor(videoId(m), title.slice(0, 200), (q("artist") ?? "").slice(0, 200), Number(q("duration")) || 0);
      return sendJson(res, 200, { track });
    }

    if (method === "POST" && (m = match(path, "/api/prepare/:id"))) {
      const r = await resolveStreams(videoId(m));
      return sendJson(res, 200, { id: r.id, title: r.title, duration: r.duration, hasSdVideo: !!r.video });
    }

    if (method === "GET" && (m = match(path, "/api/stream/:id/audio"))) {
      return proxyStream(req, res, videoId(m), "audio");
    }

    if (method === "GET" && (m = match(path, "/api/stream/:id/video"))) {
      // No yt-dlp/FFmpeg here, so no SD or HD video can be produced.
      // resolveStreams() only yields audio via the direct path; report that
      // honestly instead of pretending video works.
      const resolved = await resolveStreams(videoId(m)).catch(() => null);
      if (resolved?.video) return proxyStream(req, res, resolved.id, "video");
      throw new HttpError(503, msg("noSdVideo"), "tool_missing");
    }

    if (method === "GET" && path === "/api/library") {
      return sendJson(res, 200, await library.getLibrary());
    }

    if (method === "POST" && path === "/api/library/import") {
      const body = (await readBody(req)) as { backup?: { format?: unknown; version?: unknown; library?: unknown }; mode?: unknown };
      const backup = body.backup;
      if (backup?.format !== "musike-backup") throw new HttpError(400, msg("notBackup"));
      if (typeof backup.version !== "number" || backup.version > 1) throw new HttpError(400, msg("newerBackup"));
      return sendJson(res, 200, await library.importLibrary(backup.library, body.mode === "replace" ? "replace" : "merge"));
    }

    if (method === "PUT" && (m = match(path, "/api/favorites/:id"))) {
      const track = library.sanitizeTrack(await readBody(req));
      if (track.id !== videoId(m)) throw new HttpError(400, msg("idMismatch"));
      return sendJson(res, 200, { favorites: await library.addFavorite(track) });
    }

    if (method === "POST" && path === "/api/favorites") {
      const body = (await readBody(req)) as { tracks?: unknown };
      if (!Array.isArray(body.tracks)) throw new HttpError(400, msg("tracksRequired"));
      return sendJson(res, 200, { favorites: await library.addFavorites(body.tracks.slice(0, 500).map(library.sanitizeTrack)) });
    }

    if (method === "DELETE" && (m = match(path, "/api/favorites/:id"))) {
      return sendJson(res, 200, { favorites: await library.removeFavorite(videoId(m)) });
    }

    if (method === "POST" && path === "/api/history") {
      return sendJson(res, 200, { history: await library.pushHistory(library.sanitizeTrack(await readBody(req))) });
    }

    if (method === "POST" && path === "/api/playlists") {
      const body = (await readBody(req)) as { name?: unknown; tracks?: unknown };
      const tracks = Array.isArray(body.tracks) ? body.tracks.slice(0, 500).map(library.sanitizeTrack) : [];
      return sendJson(res, 200, await library.createPlaylist(typeof body.name === "string" ? body.name : "", tracks));
    }

    if (method === "PATCH" && (m = match(path, "/api/playlists/:pid"))) {
      const body = (await readBody(req)) as { name?: unknown };
      return sendJson(res, 200, await library.renamePlaylist(m.pid!, typeof body.name === "string" ? body.name : ""));
    }

    if (method === "DELETE" && (m = match(path, "/api/playlists/:pid"))) {
      await library.deletePlaylist(m.pid!);
      res.statusCode = 204;
      return res.end();
    }

    if (method === "POST" && (m = match(path, "/api/playlists/:pid/tracks"))) {
      const body = await readBody(req);
      const tracks = Array.isArray((body as { tracks?: unknown }).tracks)
        ? ((body as { tracks: unknown[] }).tracks.slice(0, 500).map(library.sanitizeTrack) as never)
        : (library.sanitizeTrack(body) as never);
      return sendJson(res, 200, await library.addToPlaylist(m.pid!, tracks));
    }

    if (method === "DELETE" && (m = match(path, "/api/playlists/:pid/tracks/:id"))) {
      return sendJson(res, 200, await library.removeFromPlaylist(m.pid!, videoId(m)));
    }

    throw new HttpError(404, msg("routeNotFound"));
  } catch (err) {
    const e = err as Error & { statusCode?: number };
    const status = e instanceof HttpError ? e.status : e.statusCode ?? 500;
    if (status >= 500) console.error(e);
    const error = e instanceof HttpError ? tr(lang, e.text) : e.message;
    if (!res.writableEnded) sendJson(res, status, { error, code: e instanceof HttpError ? e.code : undefined });
  }
}
