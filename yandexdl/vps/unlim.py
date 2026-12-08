"""
Безлимит Яндекс Диска (на disk.yandex.ru: «Фото» → «Безлимит», внутри Диска — /photounlim/…). Официальный API Диска,
а с ним и rclone, этих файлов не видит. Список берётся так же, как его строит страница «Фото»: через веб-API Диска,
с куками и sk, которые программа сохраняет, когда ты вошёл в Яндекс в её окне (yandexdl vnc).

С --copy файлы копируются на стороне Яндекса (на сервер ничего не скачивается) в обычную папку Диска, по умолчанию
«Безлимит». Оригиналы в безлимите остаются. Дальше эту папку, как любую другую, переносят в облако missing --add и
fetch, а cleanup потом убирает с Яндекса перенесённые копии.

  unlim.py [--to ПАПКА] [--copy] [--batch N] [--yandex YANDEX:] [--rclone ОБЛАКО:ПАПКА]

Без --copy — только список и сводка. Повтор с --copy копирует лишь то, чего в папке ещё нет (по имени и размеру).
YANDEX — remote rclone с этим Диском (по умолчанию «yandex:»): через него видно, что уже скопировано.
--rclone — только для подсказки следующих команд.
"""
import argparse
import json
import os
import random
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cleanup  # noqa: E402
from compare import Fail, human, log, rclone, remote_join  # noqa: E402

AUTH_DB = os.environ.get("YDISK_AUTH_DB", "/var/lib/yandexdl/yandexdl-desktop/auth.db")
API_BASE = os.environ.get("YDISK_API_BASE", "https://disk.yandex.ru")
REST_API = os.environ.get("YDISK_REST_API", "https://cloud-api.yandex.net/v1/disk/")
USER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
TIMEOUT = 60
# пауза между запросами к веб-API (сек): как у человека, листающего ленту, — иначе Яндекс отвечает 429 или капчей
DELAY = tuple(float(x) for x in os.environ.get("YDISK_UNLIM_DELAY", "0.6,1.5").split(","))
SETTLE = float(os.environ.get("YDISK_UNLIM_SETTLE", "60"))   # сек между проверками, дошли ли копии (копирует Яндекс в фоне)
SETTLE_MAX = 30 * 60
CLUSTER_BATCH = 15        # дней ленты на запрос
CLUSTER_ITEMS = 1500      # и не больше стольких файлов в них
COPY_MAX = 40             # больше операций в одном запросе Диск не берёт
COOL = float(os.environ.get("YDISK_UNLIM_COOL", "5"))   # сек: шаг ожидания, когда очередь копирований Яндекса занята
COOL_GIVE_UP = 60         # столько раз подряд занята (около часа) — бросаем, повтор команды продолжит
PROGRESS_EVERY = 30       # сек
SHOW = 10
UNLIM = "/photounlim/"
VIDEO_EXT = {"mov", "mp4", "m4v", "avi", "mkv", "3gp", "mts", "webm"}
SK_RE = re.compile(r'"sk"\s*:\s*"([^"]+)"')
UID_RE = re.compile(r'"uid"\s*:\s*"?(\d+)"?')

NOLOGIN = ("Яндекс не пускает: вход в программе устарел. Войди заново — yandexdl vnc, в окне программы открой "
           "Диск и войди, — потом повтори эту команду")
CAPTCHA = ("Яндекс просит пройти проверку «я не робот». Открой yandexdl vnc, в окне программы обнови Диск и пройди "
           "проверку, потом повтори эту команду (она продолжит с места остановки)")


class ApiError(Fail):
    pass


class Web:
    """Веб-API Диска (models-v2) с куками и sk из окна программы — как это делает сама страница disk.yandex.ru."""

    def __init__(self):
        if not os.path.exists(AUTH_DB):
            raise Fail("программа ещё не видела входа в Яндекс: yandexdl vnc, в окне программы открой Диск и войди")
        c = sqlite3.connect(AUTH_DB, timeout=30)
        try:
            rows = c.execute("SELECT name, value, expires FROM cookies ORDER BY pos").fetchall()
            meta = dict(c.execute("SELECT key, value FROM meta").fetchall())
        except sqlite3.Error as e:
            raise Fail(f"не читается база входа {AUTH_DB}: {e}")
        finally:
            c.close()
        now = time.time()
        self.cookies = [(n, v) for n, v, e in rows if e is None or e > now]
        if not any(n == "Session_id" for n, _ in self.cookies):
            raise Fail(NOLOGIN)
        self.sk, self.cid, self.uid = meta.get("sk"), meta.get("connection_id") or "", None
        self.ua = meta.get("user_agent") or USER_AGENT
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.last = 0.0
        self.refreshed = None
        self.dump_dir, self.dumped = None, Counter()
        if not self.sk:
            self.refresh()

    def headers(self, json_body=True):
        h = {"Accept": "*/*", "Accept-Language": "ru,en;q=0.9", "User-Agent": self.ua,
             "Cookie": "; ".join(f"{n}={v}" for n, v in self.cookies), "Origin": API_BASE,
             "Referer": API_BASE + "/client/photo", "X-Requested-With": "XMLHttpRequest"}
        if json_body:
            h["Content-Type"] = "application/json"
        return h

    def refresh(self):
        """Свежий sk — со страницы Диска, как при её открытии в браузере."""
        self.refreshed = time.monotonic()
        req = urllib.request.Request(API_BASE + "/client/disk", headers=self.headers(json_body=False))
        try:
            with self.opener.open(req, timeout=TIMEOUT) as r:
                url, text = r.geturl(), r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            raise Fail(f"страница Диска не открылась: HTTP {e.code}")
        except (urllib.error.URLError, OSError) as e:
            raise Fail(f"страница Диска не открылась: {e}")
        if "passport" in url or "/auth" in url:
            raise Fail(NOLOGIN)
        m = SK_RE.search(text)
        if not m:
            raise Fail(CAPTCHA if "captcha" in text.lower() else NOLOGIN)
        self.sk = m.group(1)
        u = UID_RE.search(text)
        self.uid = u.group(1) if u else self.uid

    def dump(self, method, params, text):
        """--dump: первые ответы каждого метода — в файлы (по ним видно, если Яндекс поменял формат)."""
        if not self.dump_dir or self.dumped[method] >= 3:
            return
        self.dumped[method] += 1
        name = f"{method.replace('/', '_')}_{self.dumped[method]}.json"
        with open(os.path.join(self.dump_dir, name), "w", encoding="utf-8") as f:
            f.write(json.dumps(params, ensure_ascii=False)[:2000] + "\n" + text[:300000])

    def conn_id(self):
        if len(self.cid) > 6:
            return self.cid[:-3] + f"{random.randint(0, 999):03d}"
        return f"{self.uid or ''}{int(time.time() * 1000)}{random.randint(100, 999)}"

    def api(self, method, params=None):
        last = ""
        for attempt in range(6):
            wait = self.last + random.uniform(*DELAY) - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            body = {"sk": self.sk, "connection_id": self.conn_id(), "apiMethod": method}
            if params is not None:
                body["requestParams"] = params
            req = urllib.request.Request(API_BASE + "/models-v2?m=" + method, method="POST", headers=self.headers(),
                                         data=json.dumps(body, ensure_ascii=False).encode("utf-8"))
            try:
                with self.opener.open(req, timeout=TIMEOUT) as r:
                    status, text = r.status, r.read().decode("utf-8", "replace")
            except urllib.error.HTTPError as e:
                status, text = e.code, (e.read() or b"").decode("utf-8", "replace")
            except (urllib.error.URLError, OSError) as e:
                self.last = time.monotonic()
                last = f"сеть: {e}"
                time.sleep(min(60, 2 ** attempt * 2))
                continue
            self.last = time.monotonic()
            try:
                data = json.loads(text)
            except ValueError:
                data = None
            if isinstance(data, dict) and data.get("type") == "captcha":
                raise Fail(CAPTCHA)
            err = data.get("error") if isinstance(data, dict) else None
            if status in (401, 403) or (status == 200 and data is None):
                if isinstance(err, dict) and err.get("code") == "CKEY" and err.get("ckey"):
                    self.sk = err["ckey"]          # Диск сам выдал новый sk
                    continue
                if self.refreshed is None or time.monotonic() - self.refreshed > 300:
                    self.refresh()
                    continue
                raise Fail(NOLOGIN)
            if status == 200:
                self.dump(method, params, text)
                return data
            last = f"HTTP {status}: {text[:300]}"
            if status == 429:
                log(f"Яндекс просит не спешить (HTTP 429) — жду {min(180, 30 * (attempt + 1))} с")
                time.sleep(min(180, 30 * (attempt + 1)))
                continue
            if status >= 500:
                time.sleep(min(120, 2 ** attempt * 2))
                continue
            raise ApiError(last)
        raise ApiError(f"{method}: {last}")


def norm(path):
    """«photounlim:/x.jpg» и «/photounlim/x.jpg» -> «/photounlim/x.jpg» (так же и disk:)."""
    for area in ("photounlim", "disk"):
        if path.startswith(area + ":"):
            return f"/{area}/" + path.split(":", 1)[1].lstrip("/")
    return path if path.startswith("/") else "/" + path


def find_payload(obj):
    if isinstance(obj, dict):
        if "clusters" in obj or "resources" in obj:
            return obj
        for v in obj.values():
            r = find_payload(v)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = find_payload(v)
            if r is not None:
                return r
    return None


def add_item(files, it):
    p = it.get("path") or it.get("id")
    if not isinstance(p, str) or not p:
        return
    p = norm(p)
    f = files.setdefault(p, {"size": None, "md5": None, "video": None})
    meta = it.get("meta") if isinstance(it.get("meta"), dict) else {}
    size = meta.get("size", it.get("size"))
    if isinstance(size, int):
        f["size"] = size
    md5 = meta.get("md5")
    if isinstance(md5, str) and len(md5) == 32:
        f["md5"] = md5.lower()
    mt = meta.get("mediatype") or it.get("mediatype")
    if mt in ("image", "video"):
        f["video"] = mt == "video"
    elif f["video"] is None:
        f["video"] = p.rsplit(".", 1)[-1].lower() in VIDEO_EXT


def photoslice(web):
    """Лента «Фото»: (её id, [(id дня, сколько в нём файлов)])."""
    d = web.api("intapi/photo-init-snapshot")
    psid = (d.get("photoslice_id") or d.get("photosliceId") or d.get("id")) if isinstance(d, dict) else None
    if not psid:
        raise Fail("Диск не отдал ленту «Фото»: " + json.dumps(d, ensure_ascii=False)[:200])
    items = None
    for method, params in (("intapi/photo-get-snapshot", {"id": psid, "locale": "ru", "amount": 100000, "offset": 0}),
                           ("intapi/photo-get-clusters", {"id": psid, "offset": 0, "amount": 100000})):
        d = web.api(method, params)
        items = d.get("items") if isinstance(d, dict) else None
        if items:
            break
    clusters = []
    for c in items or []:
        cid = (c.get("id") or c.get("cluster_id")) if isinstance(c, dict) else None
        if cid:
            n = c.get("size") or c.get("count") or len(c.get("items") or [])
            clusters.append((cid, int(n) if isinstance(n, (int, float, str)) and str(n).isdigit() else 0))
    return psid, clusters


def batches(clusters):
    cur, n = [], 0
    for c in clusters:
        if cur and (len(cur) >= CLUSTER_BATCH or n + c[1] > CLUSTER_ITEMS):
            yield cur
            cur, n = [], 0
        cur.append(c)
        n += c[1]
    if cur:
        yield cur


def collect(web, psid, clusters):
    """Все файлы ленты: {путь: {size, md5, video}} и дни, которые так и не прочитались."""
    files, todo = {}, list(clusters)
    total, t0 = len(clusters), time.monotonic()
    for rnd in range(3):
        missed, done = [], total - len(todo)
        for batch in batches(todo):
            params = {"photosliceId": psid, "hideScreenshots": False,
                      "clusters": {cid: {"range": [0, max(size - 1, 0)]} for cid, size in batch}}
            try:
                d = find_payload(web.api("intapi/photo-get-clusters-with-resources", params)) or {}
            except ApiError as e:
                log(f"не прочитались {len(batch)} дн. ленты: {str(e)[:150]}")
                missed += batch
                continue
            got = set()
            for cl in (d.get("clusters") or {}).get("fetched") or []:
                got.add(cl.get("id") or cl.get("cluster_id"))
                for it in cl.get("items") or []:
                    add_item(files, it)
            for r in (d.get("resources") or {}).get("fetched") or []:
                add_item(files, r)
            missed += [c for c in batch if c[0] not in got] if got else ([] if d.get("resources") else batch)
            done += len(batch)
            if time.monotonic() - t0 > PROGRESS_EVERY:
                t0 = time.monotonic()
                n = sum(1 for p in files if p.startswith(UNLIM))
                log(f"прочитано дней ленты: {done - len(missed)} из {total}, файлов безлимита: {n}")
        todo = missed
        if not todo:
            break
        log(f"ещё раз — дни, что не прочитались: {len(todo)}")
    return files, todo


def unlim_size(yname):
    """Сколько байт в безлимите по словам самого Яндекса (официальный API, токен rclone) — для сверки. None — не узнать."""
    try:
        conf = json.loads(rclone("config", "dump")).get(yname) or {}
        token = json.loads(conf.get("token") or "{}").get("access_token")
        if not token:
            return None
        req = urllib.request.Request(REST_API + "?fields=photounlim_size", headers={"Authorization": "OAuth " + token})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            v = json.loads(r.read()).get("photounlim_size")
        return v if isinstance(v, int) else None
    except Exception:  # noqa: BLE001 — сверка необязательная
        return None


def dest_listing(ytop):
    """{путь от папки: (размер, md5)} — что уже лежит в папке назначения на Яндексе."""
    try:
        got = cleanup.listing(ytop, [])
    except Fail as e:
        if "not found" in str(e).lower():
            return {}
        raise
    return {p: vs[0] for p, vs in got.items()}


def present(rel, f, there):
    """В папке назначения уже лежит этот файл? True / False / «conflict» — там другой файл с таким именем."""
    t = there.get(rel)
    if t is None:
        return False
    size, md5 = t
    if f["size"] is not None and size is not None and size != f["size"]:
        return "conflict"
    if f["md5"] and md5 and md5 != f["md5"]:
        return "conflict"
    return True


def copy_files(web, ops, batch):
    """Поставить копирование на Яндексе. Возвращает (принято, уже были, Counter ошибок, [(src, dst)] с ошибкой).
    Яндекс держит немного копирований одновременно: на «TooManyExecuting» ждём, пока его очередь разойдётся,
    и повторяем только эти операции."""
    pending, i, total = list(ops), 0, len(ops)
    ok = exists = 0
    errors, failed = Counter(), []
    cool, t0 = 0, time.monotonic()

    def wait_queue():
        nonlocal cool
        cool += 1
        if cool > COOL_GIVE_UP:
            return False
        wait = min(60, COOL * cool)
        if cool == 1 or cool % 5 == 0:
            log(f"у Яндекса очередь копирований заполнена — жду {wait:.0f} с")
        time.sleep(wait)
        return True

    while i < len(pending):
        chunk = pending[i:i + batch]
        try:
            res = web.api("mpfs/bulk-async-copy", {"operations": [{"src": s, "dst": d} for s, d in chunk]})
        except ApiError as e:
            t = str(e).lower()
            if "too many items" in t and len(chunk) > 1:
                batch = max(1, len(chunk) // 2)
                log(f"Диск просит меньше за раз — по {batch}")
                continue
            if "toomanyexecuting" in t and wait_queue():
                continue
            errors[str(e)[:90]] += len(chunk)
            failed += chunk
            i += len(chunk)
            continue
        throttled = []
        if isinstance(res, list) and res:
            for (s, d), r in zip(chunk, res):
                err = r.get("error") if isinstance(r, dict) else None
                if not err:
                    ok += 1
                    continue
                t = json.dumps(err, ensure_ascii=False)
                if "toomanyexecuting" in t.lower():
                    throttled.append((s, d))
                elif any(x in t.lower() for x in ("already exist", "exists", "уже")):
                    exists += 1
                else:
                    title = (err.get("title") or err.get("code") or t) if isinstance(err, dict) else t
                    errors[str(title)[:90]] += 1
                    failed.append((s, d))
            ok += max(0, len(chunk) - len(res))
        else:
            ok += len(chunk)       # ответ без списка по операциям: всё принято
        i += len(chunk)
        if throttled:
            pending[i:i] = throttled
            if not wait_queue():
                errors["очередь копирований Яндекса долго не освобождается"] += len(pending) - i
                failed += pending[i:]
                break
        else:
            cool = 0
        if time.monotonic() - t0 > PROGRESS_EVERY:
            t0 = time.monotonic()
            log(f"поставлено копирований: {ok + exists} из {total}" + (f", ошибок {len(failed)}" if failed else ""))
    return ok, exists, errors, failed


def settle(ytop, todo_rels):
    """Копирует Яндекс в фоне: ждём, пока в папке перестанут появляться файлы. Возвращает свежий список папки."""
    start, prev, same = time.monotonic(), -1, 0
    while True:
        time.sleep(SETTLE)
        there = dest_listing(ytop)
        n = sum(1 for r in todo_rels if r in there)
        log(f"в папке уже {n} из {len(todo_rels)} поставленных")
        if n >= len(todo_rels) or time.monotonic() - start > SETTLE_MAX:
            return there
        same = same + 1 if n == prev else 0
        prev = n
        if same >= 2:
            return there


def plural(n, one, few, many):
    n10, n100 = n % 10, n % 100
    return one if n10 == 1 and n100 != 11 else few if 2 <= n10 <= 4 and not 12 <= n100 <= 14 else many


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--to", default="Безлимит", metavar="ПАПКА", help="папка Диска, куда копировать")
    ap.add_argument("--copy", action="store_true", help="скопировать (на стороне Яндекса) то, чего в папке ещё нет")
    ap.add_argument("--batch", type=int, default=10, help=f"копирований в одном запросе (1–{COPY_MAX})")
    ap.add_argument("--yandex", default="yandex:", metavar="REMOTE:", help="remote rclone с этим Яндекс Диском")
    ap.add_argument("--rclone", default="gdrive:Yandex", metavar="ОБЛАКО:ПАПКА", help="только для подсказки fetch")
    ap.add_argument("--dump", action="store_true", help="сохранить первые ответы Диска (для разбора, если что-то не так)")
    a = ap.parse_args()
    try:
        to = "/".join(x.strip() for x in a.to.strip().replace("\\", "/").split("/") if x.strip())
        to = to[len("disk:"):].strip("/") if to.startswith("disk:") else to
        if not to or any(x in (".", "..") for x in to.split("/")):
            raise Fail("--to: нужна папка на Диске, например «Безлимит»")
        batch = max(1, min(COPY_MAX, a.batch))
        yname = a.yandex.split(":", 1)[0]
        ybase = a.yandex if ":" in a.yandex else a.yandex + ":"
        t = cleanup.remote_type(yname)
        if t is None:
            raise Fail(f"в rclone нет «{yname}:» — сначала подключи к rclone Яндекс Диск (README, «Чистка Яндекс Диска»)")
        if t != "yandex" and not os.environ.get("YDISK_CLEANUP_ANY_REMOTE"):
            raise Fail(f"«{yname}:» в rclone — не Яндекс Диск (тип {t})")
        ytop = remote_join(ybase, to)

        web = Web()
        if a.dump:
            web.dump_dir = os.path.join(cleanup.REPORT_DIR, time.strftime("%Y-%m-%d_%H%M%S") + "_безлимит_ответы")
            os.makedirs(web.dump_dir, exist_ok=True)
            print(f"Ответы Диска сохраняю в {web.dump_dir} (в них ссылки на твои файлы — никому не пересылай целиком)")
        log("читаю ленту «Фото» …")
        psid, clusters = photoslice(web)
        log(f"в ленте дней: {len(clusters)}, файлов: {sum(s for _, s in clusters)}")
        files, unread = collect(web, psid, clusters)
        unl = {p[len(UNLIM):]: f for p, f in files.items() if p.startswith(UNLIM) and len(p) > len(UNLIM)}
        other = len(files) - len(unl)
        size = sum(f["size"] or 0 for f in unl.values())
        vids = [f for f in unl.values() if f["video"]]
        print(f"\nВ безлимите: {len(unl)} файлов, {human(size)} "
              f"(фото {len(unl) - len(vids)}, видео {len(vids)} — {human(sum(f['size'] or 0 for f in vids))})")
        nosize = sum(1 for f in unl.values() if f["size"] is None)
        if nosize:
            print(f"  у {nosize} размер неизвестен (Диск не прислал)")
        said = unlim_size(yname)
        if said is not None:
            print(f"  по словам Яндекса, в безлимите {human(said)}")
            if size < said * 0.98 and said - size > 50 * 2 ** 20:
                print("  (!) нашлось меньше — часть ленты не прочиталась; повтори команду чуть позже")
        if unread:
            print(f"  (!) не прочитались дни ленты: {len(unread)} (файлов в них около {sum(s for _, s in unread)}) — "
                  "повтори команду чуть позже")
        if other:
            print(f"Ещё в ленте {other} фото и видео из обычных папок Диска — их не трогаю (их видит fetch)")
        if not unl:
            print("\nКопировать нечего.")
            return 0

        log(f"смотрю, что уже есть в «{to}» на Яндексе …")
        there = dest_listing(ytop)
        state = {rel: present(rel, f, there) for rel, f in unl.items()}
        have = [r for r, s in state.items() if s is True]
        clash = sorted(r for r, s in state.items() if s == "conflict")
        todo = sorted(r for r, s in state.items() if s is False)
        tsize = sum(unl[r]["size"] or 0 for r in todo)
        print(f"\nПапка «{to}» на Яндексе: уже скопировано {len(have)}, "
              f"копировать {len(todo)} {plural(len(todo), 'файл', 'файла', 'файлов')}, {human(tsize)}")
        if clash:
            print(f"  (!) {len(clash)} — в папке уже лежит другой файл с тем же именем, их не трогаю, например:")
            for r in clash[:SHOW]:
                print(f"      {r}")

        os.makedirs(cleanup.REPORT_DIR, exist_ok=True)
        report = os.path.join(cleanup.REPORT_DIR, time.strftime("%Y-%m-%d_%H%M%S") + "_безлимит.txt")
        with open(report, "w", encoding="utf-8") as f:
            f.write(f"Безлимит: {len(unl)} файлов, {human(size)}; папка на Диске: «{to}»\n"
                    "состояние  размер  путь в безлимите\n")
            for rel in sorted(unl):
                st = {True: "есть", False: "копировать", "conflict": "занято_имя"}[state[rel]]
                f.write(f"{st}\t{unl[rel]['size'] if unl[rel]['size'] is not None else '?'}\t{rel}\n")
        print(f"Полный список: {report}")

        nxt = (f'\nДальше — как с обычной папкой:\n'
               f'  yandexdl missing "{to}" --add\n'
               f'  yandexdl fetch "{to}" --no-crawl --rclone {a.rclone} --part-gb 2\n'
               f'  yandexdl cleanup "{to}" --rclone {a.rclone}      (проверка; потом то же с --delete --rmdirs)')
        if not todo:
            print("\nВсё уже скопировано." + nxt)
            return 0
        if not a.copy:
            print("\nСкопировать их на Яндексе в эту папку (на сервер ничего не качается, оригиналы в безлимите "
                  "остаются; место на Диске займут) — та же команда с --copy:")
            print("  yandexdl unlim" + (f' --to "{to}"' if to != "Безлимит" else "") + " --copy")
            return 0

        subdirs = sorted({r.rpartition("/")[0] for r in todo if "/" in r})
        for d in [""] + subdirs:
            rclone("mkdir", remote_join(ytop, d) if d else ytop)
        left, total_ok = todo, 0
        errors = Counter()
        for rnd in range(1, 4):
            log(f"ставлю копирование {len(left)} {plural(len(left), 'файла', 'файлов', 'файлов')} "
                f"({human(sum(unl[r]['size'] or 0 for r in left))})"
                + (f", заход {rnd}" if rnd > 1 else "") + " …")
            ops = [(UNLIM + r, f"/disk/{to}/{r}") for r in left]
            ok, exists, errs, failed = copy_files(web, ops, batch)
            errors += errs
            log(f"принято Яндексом: {ok}" + (f", уже были: {exists}" if exists else "")
                + (f", ошибок: {len(failed)}" if failed else "") + (" — жду, пока скопирует" if ok else ""))
            bad = {s for s, _ in failed}
            there = settle(ytop, [r for r in left if UNLIM + r not in bad]) if ok else dest_listing(ytop)
            arrived = [r for r in left if present(r, unl[r], there) is True]
            total_ok += len(arrived)
            left = [r for r in left if present(r, unl[r], there) is not True]
            if not left or not arrived:
                break

        print(f"\nСкопировано в «{to}»: {total_ok} из {len(todo)} {plural(len(todo), 'файла', 'файлов', 'файлов')}"
              + (f", вместе с прежними в папке {len(have) + total_ok} из {len(unl)}" if have else ""))
        if errors:
            print("Ошибки Яндекса:")
            for e, n in errors.most_common(SHOW):
                print(f"  {n:6d}  {e}")
        if left:
            print(f"Не скопировались: {len(left)}, например:")
            for r in left[:SHOW]:
                print(f"  {r}")
            print("Повтори ту же команду чуть позже — она докопирует только недостающее.")
        print(nxt)
        return 0 if not left else 1
    except Fail as e:
        print(f"Ошибка: {e}", flush=True)
        return 3


if __name__ == "__main__":
    sys.exit(main())
