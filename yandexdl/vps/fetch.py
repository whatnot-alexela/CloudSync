"""
Скачать одну папку Диска через API работающей программы (127.0.0.1:8001), без окна:
выбрать папку → включить «качать и фото/видео из папок» → обход → скачивание → отчёт.
С --rclone скачанное частями переносится в облако, если всё сразу на сервер не помещается.

    python fetch.py --folder Творчество --dest /root/yandex [--dump-dir DIR] [--threads N]
                    [--no-crawl | --recrawl] [--retry-failed] [--rclone gdrive:Яндекс [--reserve-gb 2] [--part-gb 5]]
                    [--exclude Творчество/Проза ...]
    python fetch.py --status

--folder / — весь Диск; --exclude — подпапка, которую не обходить и не качать (путь от корня Диска).
Повторный запуск продолжает с того места, где остановился: пройденные обходом папки заново не открываются
(обойти всё заново — --recrawl), скачанное не перекачивается, оставшееся на сервере сначала уезжает в облако.
Если программа посреди работы перезапустилась, обход и скачивание продолжаются сами; зависла (6 минут не отвечает) —
fetch перезапускает её и продолжает.

Только stdlib. Запускает yandexdl-vps.sh fetch / status / errors.
"""
import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

API = os.environ.get("YDISK_API", "http://127.0.0.1:8001")
FILES_SUBDIR = "Диск"
PUBLIC_SUBDIR = "Ссылки"      # общие папки по ссылкам: <папка загрузки>/Ссылки/<id>/…, в программе — /public/<id>/…
GB = 1024 ** 3
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
API_TIMEOUT = 60              # сек на ответ программы
API_RETRY_PAUSE = 30          # сек между попытками
API_HANG_RESTART = 6 * 60     # сек подряд без ответа — программа зависла: перезапустить её
API_HANG_RESTARTS = 3         # столько перезапусков подряд не помогло — сдаться
RESTART_CMD = ["systemctl", "restart", "yandexdl-app"]
AUTH_RESTARTS = 3             # вход в Яндекс протух (HTTP 403): столько перезапусков программы подряд без толку — сдаться
AUTH_WAIT = 5 * 60            # сек: после перезапуска ждать, пока окно программы откроет Диск и передаст вход заново
LIMIT_WAIT = 60 * 60          # сек: Яндекс ограничил скачивание по общей ссылке — подождать и попробовать снова
LIMIT_WAITS = 48              # столько ожиданий подряд без единого скачанного файла — сдаться


class Fail(Exception):
    pass


def api(path, body=None, ok_codes=(200,)):
    data, headers = None, {}
    if body is not None:
        data, headers = json.dumps(body).encode("utf-8"), {"Content-Type": "application/json"}
    silent_since, restarts = time.time(), 0     # с каких пор программа молчит; сколько раз её перезапустили
    attempt = 0
    while True:
        attempt += 1
        req = urllib.request.Request(API + path, data=data, headers=headers, method="POST" if body is not None else "GET")
        try:
            with _OPENER.open(req, timeout=API_TIMEOUT) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            try:
                payload = json.loads(e.read() or b"{}")
            except ValueError:
                payload = None          # не JSON — сбой внутри программы (HTTP 500)
            if payload is not None and e.code in ok_codes:
                return payload
            if e.code < 500:
                detail = payload.get("error") if isinstance(payload, dict) else None
                raise Fail(f"{path}: HTTP {e.code} {detail or payload or ''}".rstrip())
            if attempt == 10:
                raise Fail(f"{path}: программа раз за разом отвечает HTTP {e.code} — смотри «yandexdl logs»")
            why = f"HTTP {e.code}"
            silent_since = time.time()  # отвечает, хоть и ошибкой, — не зависла
        except OSError as e:   # программа занята, перезапускается или зависла: подождать и спросить снова
            why = e
            silent = time.time() - silent_since
            if silent >= API_HANG_RESTART:
                # Молчит несколько минут: процесс жив, но завис (так бывает, когда кончается память), и systemd
                # сам его не перезапустит. Перезапускаем: вход в Яндекс сохраняется, а обход и скачивание
                # продолжает тот, кто спрашивал, — он видит новое время запуска программы.
                if restarts >= API_HANG_RESTARTS or not restart_program(why, silent):
                    raise
                restarts += 1
                silent_since = time.time()
                continue
        print(time.strftime("%H:%M:%S"), f"(!) программа не ответила ({why}), повторяю через {API_RETRY_PAUSE} с",
              flush=True)
        time.sleep(API_RETRY_PAUSE)


def memory_text():
    """«доступно памяти 95.0 МБ из 1.9 ГБ, подкачка занята 1.7 из 2.0 ГБ» — по логу видно, не память ли кончилась."""
    try:
        with open("/proc/meminfo", encoding="ascii") as f:
            m = {k: int(v.split()[0]) * 1024 for k, v in (line.split(":", 1) for line in f)}
    except (OSError, ValueError, IndexError):
        return ""
    text = f"доступно памяти {human(m.get('MemAvailable', 0))} из {human(m.get('MemTotal', 0))}"
    if m.get("SwapTotal"):
        text += f", подкачка занята {human(m['SwapTotal'] - m.get('SwapFree', 0))} из {human(m['SwapTotal'])}"
    return text


def restart_program(why, silent):
    """Перезапустить зависшую программу (её службу systemd на VPS). True — перезапущена."""
    if not shutil.which(RESTART_CMD[0]):
        return False
    log(f"(!) программа не отвечает {int(silent // 60)} мин ({why}); {memory_text() or 'сколько памяти — не знаю'} — "
        f"перезапускаю её: {' '.join(RESTART_CMD)}")
    return run_restart()


def run_restart():
    try:
        r = subprocess.run(RESTART_CMD, capture_output=True, text=True, timeout=300)
    except (OSError, subprocess.SubprocessError) as e:
        log(f"(!) перезапустить программу не вышло: {e}")
        return False
    if r.returncode:
        log(f"(!) перезапустить программу не вышло (код {r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
        return False
    return True


def human(n):
    n = float(n or 0)
    for unit in ("Б", "КБ", "МБ", "ГБ", "ТБ"):
        if n < 1024 or unit == "ТБ":
            return f"{n:.0f} {unit}" if unit == "Б" else f"{n:.1f} {unit}"
        n /= 1024


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def installed_version():
    """Какая версия программы установлена (yandexdl-vps.sh install пишет её в VERSION): по логу видно, какой код работал."""
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, "VERSION"), encoding="utf-8") as f:
            return f.read().strip() or None
    except OSError:
        return None


_started = [None]   # время запуска программы, каким его видели в прошлый раз


def restarted(st):
    """Программу перезапустили (сбой, нехватка памяти, yandexdl restart) с прошлого раза, как её спрашивали?
    После перезапуска загрузка и обход в ней стоят, хотя никто их не останавливал."""
    was, _started[0] = _started[0], st.get("started")
    return was is not None and was != _started[0]


def wait_idle(timeout=120):
    t0 = time.time()
    while api("/api/fl/status")["state"] != "idle":
        if time.time() - t0 > timeout:
            raise Fail("загрузка файлов не останавливается")
        time.sleep(1)


def check_auth():
    a = api("/api/auth/status")
    if not a.get("cookies") or not a.get("has_sk"):
        raise Fail("программа ещё не видела входа в Яндекс. Выполни «yandexdl vnc», войди в Яндекс во вкладке "
                   "«Яндекс Диск», дождись открытия Диска (disk.yandex.ru/client/disk) и повтори")
    if not a.get("has_session"):
        log("(!) в куках нет Session_id — похоже, вход не завершён; продолжаю, но скачивание может не пойти")
    return a


def crawl(reset):
    """Обход: reset — все папки заново, иначе только ещё не пройденные. Встал, не пройдя всё, не по нашей воле
    (программу перезапустили — флаг обхода пропал) — продолжает его. Возвращает последнее сообщение обхода."""
    api("/api/fl/crawl", {"run": True, "reset": reset})
    log("обход папок начат" + ("" if reset else " (пройденные раньше папки заново не открываю)"))
    t0 = last_print = time.time()
    last_current = None
    agent_warned = False
    resumed = crawled_then = 0
    while True:
        time.sleep(3)
        st = api("/api/fl/status")
        cr, c = st["crawl"], st["counts"]
        crashed = restarted(st)
        if crashed:
            log("(!) программа перезапустилась (сбой или нехватка памяти — подробности в «yandexdl logs»)")
        if not cr["agent"] and time.time() - t0 > 15 and not agent_warned:
            log("(!) окно программы не отзывается на обход — проверь «yandexdl logs»")
            agent_warned = True
        if not cr["run"]:
            msg = cr.get("message") or ""
            left = c["dirs"] - c["dirs_crawled"]
            if left > 0 and not msg.startswith("остановлен"):
                resumed = resumed + 1 if c["dirs_crawled"] == crawled_then else 1
                crawled_then = c["dirs_crawled"]
                if resumed <= 5:
                    log(f"(!) обход встал ({'программа перезапустилась' if crashed else msg or '—'}), "
                        f"не пройдено папок: {left} — продолжаю")
                    api("/api/fl/crawl", {"run": True})
                    t0, agent_warned = time.time(), False
                    continue
            log(f"обход закончен: {msg or '—'}")
            return msg
        if cr["current"] != last_current or time.time() - last_print > 30:
            last_current, last_print = cr["current"], time.time()
            log(f"папок пройдено {c['dirs_crawled']} из {c['dirs']} известных, найдено файлов {c['files']}; "
                f"сейчас: {cr['current'] or '—'}")


def start_download():
    res = api("/api/fl/start", {}, ok_codes=(200, 409))
    if not res.get("ok") and "останавливается" in (res.get("error") or ""):
        wait_idle(600)
        res = api("/api/fl/start", {}, ok_codes=(200, 409))
    if not res.get("ok") and "уже запущено" not in (res.get("error") or ""):
        raise Fail(f"скачивание не запустилось: {res.get('error')}")


def left_files(c):
    return c["remaining"] + c["queued"] + c["downloading"]


def left_bytes(c):
    """Сколько байт ещё качать — вместе с файлами, которые программа уже взяла в очередь (remaining_bytes их не считает:
    на паузе очередь возвращается в общий список, и без них остаток скакал бы на размер очереди)."""
    return c["remaining_bytes"] + c.get("queued_bytes", 0)


def download_round(mover=None):
    start_download()
    last_print = 0
    restarts = done_then = 0
    limit_waits, limit_done = 0, None
    auth_restarts, auth_done = 0, None
    while True:
        time.sleep(5)
        st = api("/api/fl/status")
        c = st["counts"]
        crashed = restarted(st)
        if crashed:
            log("(!) программа перезапустилась (сбой или нехватка памяти — подробности в «yandexdl logs»)")
        if st["state"] == "idle":
            msg = st.get("message") or ""
            left = left_files(c)
            no_space = bool(mover) and msg.startswith("Нет места")
            if left and msg.startswith("Остановился") and "лимит" in msg:
                # Яндекс ограничил скачивание по общей ссылке: обычно на сутки. Ждём и пробуем снова, пока
                # между ограничениями что-то качается; LIMIT_WAITS ожиданий подряд впустую — сдаёмся.
                limit_waits = limit_waits + 1 if c["done"] == limit_done else 1
                limit_done = c["done"]
                if limit_waits <= LIMIT_WAITS:
                    log(f"(!) {msg[len('Остановился: '):]} — переношу скачанное и жду {LIMIT_WAIT // 60} мин, "
                        f"потом пробую снова ({limit_waits}-й раз подряд из {LIMIT_WAITS})")
                    if mover:
                        mover.move(api("/api/fl/status"))
                    time.sleep(LIMIT_WAIT)
                    start_download()
                    continue
            if left and msg.startswith("Остановился") and "протухл" in msg:
                # Яндекс не принял вход (HTTP 403). Часто протух только рабочий ключ (sk), а сам вход жив: перезапуск
                # программы открывает Диск заново с сохранёнными куками, и окно передаёт свежий ключ. Без единого
                # нового файла AUTH_RESTARTS раз подряд — значит, вход и правда кончился: нужен «yandexdl vnc».
                auth_restarts = auth_restarts + 1 if c["done"] == auth_done else 1
                auth_done = c["done"]
                if auth_restarts <= AUTH_RESTARTS and shutil.which(RESTART_CMD[0]):
                    log(f"(!) {msg[len('Остановился: '):]} — перезапускаю программу, чтобы она заново открыла Диск "
                        f"и взяла свежий ключ ({auth_restarts}-й раз подряд из {AUTH_RESTARTS})")
                    if run_restart():
                        log("вход обновлён — продолжаю" if fresh_auth() else
                            "(!) окно программы не передало вход заново за 5 мин — всё равно пробую")
                    restarted(api("/api/fl/status"))      # этот перезапуск — наш, сбоем его не считаем
                    start_download()
                    continue
            if left and (crashed or no_space or msg.startswith("ошибка менеджера")):
                # Встало, не докачав, не по нашей воле: программу перезапустили, упал её менеджер загрузки
                # или кончилось место. Запускаем снова; пять раз подряд без толку — сдаёмся.
                restarts = restarts + 1 if c["done"] == done_then else 1
                done_then = c["done"]
                if restarts <= 5:
                    log(f"(!) скачивание встало ({msg or 'программа перезапустилась'}), не скачано файлов: {left} — "
                        + ("переношу скачанное и продолжаю" if no_space else f"запускаю снова через {30 * restarts} с"))
                    if no_space:
                        mover.move(api("/api/fl/status"))
                    else:
                        time.sleep(30 * restarts)
                    start_download()
                    continue
                log("(!) скачивание встаёт раз за разом и ничего не качает — сдаюсь")
            log(f"скачивание остановилось: {msg or '—'}")
            return st
        why = mover.need(st) if mover else None
        if why:
            log(f"пауза: {why} — переношу скачанное в {mover.target(st)}")
            api("/api/fl/stop", {})
            wait_idle(600)
            mover.move(api("/api/fl/status"))
            start_download()
            continue
        if time.time() - last_print > 30:
            last_print = time.time()
            # Срок — по средней скорости с начала этого захода (с паузы на перенос), а не по последним 10 секундам:
            # на повреждённых файлах мгновенная скорость скачет от нуля до мегабайтов, и срок вместе с ней.
            sess = st.get("session") or {}
            took = time.time() - (sess.get("started") or time.time())
            avg = sess.get("bytes", 0) / took if took > 60 and sess.get("bytes") else st["speed"]
            eta = f", осталось ~{eta_text(left_bytes(c) / avg)}" if avg > 0 and left_bytes(c) else ""
            log(f"скачано {c['done']} ({human(c['done_bytes'])}), ошибок {c['failed']}, "
                f"осталось {left_files(c)} ({human(left_bytes(c))}), "
                f"скорость {human(st['speed'])}/с{eta}")


def fresh_auth():
    """После перезапуска программы: дождаться, пока её окно откроет Диск и передаст куки и ключ заново."""
    t0 = time.time()
    while time.time() - t0 < AUTH_WAIT:
        time.sleep(10)
        a = api("/api/auth/status")
        if a.get("has_sk") and a.get("age_sec") is not None and a["age_sec"] < time.time() - t0:
            return True
    return False


def eta_text(sec):
    """1234567 -> «14 дн 6 ч», 5000 -> «1 ч 24 мин», 300 -> «5 мин»."""
    m = int(sec // 60) + 1
    d, h = m // 1440, m % 1440 // 60
    return f"{d} дн {h} ч" if d else f"{h} ч {m % 60} мин" if h else f"{m} мин"


def free_bytes(path):
    """Свободное место на диске, где лежит path (самой папки может ещё не быть)."""
    while not os.path.isdir(path) and os.path.dirname(path) != path:
        path = os.path.dirname(path)
    return shutil.disk_usage(path).free


def public_base(st):
    """Общая папка по ссылке: где на сервере лежит её корень (<папка загрузки>/Ссылки/<id>); иначе None."""
    if not st["scope"].startswith("/public/"):
        return None
    pid = st["scope"][len("/public/"):].split("/", 1)[0]
    return os.path.join(os.path.dirname(st["files_dir"]), PUBLIC_SUBDIR, pid)


def local_folder(st):
    base = public_base(st)
    if base:
        rel = st["scope"][len("/public/"):].split("/", 1)[1:]
        return os.path.join(base, *rel[0].split("/")) if rel else base
    rel = st["scope"][len("/disk"):].strip("/")
    return os.path.join(st["files_dir"], *rel.split("/")) if rel else st["files_dir"]


def scope_title(st):
    """«/disk/Творчество» или для общей папки «Библиотека/Английский язык» (по ссылке https://…)."""
    pub = st.get("public")
    if not st["scope"].startswith("/public/") or not pub:
        return st["scope"]
    sub = st["scope"][len("/public/"):].partition("/")[2]
    return f"«{pub.get('name')}{'/' + sub if sub else ''}» (по ссылке {pub.get('key')})"


def except_text(st):
    """«, кроме «Проза», «Черновики»» — исключённые подпапки выбранной папки."""
    names = [x[len(st["scope"]) + 1:] for x in st.get("exclude") or []]
    return ", кроме " + ", ".join(f"«{n}»" for n in names) if names else ""


def du(path, parts=False):
    """Сколько файлов и байт в папке: готовых или (parts) недокачанных кусков *.part — у них сколько занято
    на диске (кусок спасаемого повреждённого файла — полного размера, но с дырами)."""
    n = size = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            if f.endswith(".part") != parts:
                continue
            try:
                s = os.stat(os.path.join(root, f))
            except OSError:
                continue
            size += s.st_blocks * 512 if parts else s.st_size
            n += 1
    return n, size


def drop_parts(path):
    """Удалить недокачанные куски: загрузчик оставляет их на паузе, чтобы потом докачать с того же места."""
    for root, _dirs, files in os.walk(path):
        for f in files:
            if f.endswith(".part"):
                try:
                    os.remove(os.path.join(root, f))
                except OSError:
                    pass


class Mover:
    """
    Перенос скачанного на облако через rclone move — частями: загрузка встаёт на паузу, когда на сервере
    остаётся меньше reserve свободного места (или скачана часть в part байт), скачанное уезжает в облако,
    загрузка продолжается, недокачанные файлы — с того же места. Перенесённые файлы программа не качает
    повторно: в её базе они уже done.
    """

    def __init__(self, remote, reserve_gb, part_gb, follow_moved=False):
        self.remote = remote
        self.reserve = int(reserve_gb * GB)
        self.part = int(part_gb * GB) if part_gb else None
        self.mark = None      # done_bytes на момент последнего переноса
        self.moved = 0        # сколько раз переносили
        self.squeezed = 0     # сколько раз подряд места не хватило даже на недокачанное
        self.follow = follow_moved
        self.places = None    # с follow_moved: (moves, seen, что уже лежит в облаке) — см. plan
        self.placed = 0       # сколько файлов положено к переложенным соседям
        self.conflicts = []   # там, куда класть, уже лежит файл с тем же именем — положены на старое место

    def check(self):
        if ":" not in self.remote:
            raise Fail("облако указывается как имя:папка, например gdrive:Яндекс")
        if not shutil.which("rclone"):
            raise Fail("не установлен rclone: curl https://rclone.org/install.sh | bash")
        name = self.remote.split(":", 1)[0] + ":"
        have = subprocess.run(["rclone", "listremotes"], capture_output=True, text=True).stdout.split()
        if name not in have:
            raise Fail(f"в rclone нет облака {name} (есть: {', '.join(have) or 'никаких'}) — настрой его: rclone config")

    def target(self, st):
        rel = os.path.relpath(local_folder(st), public_base(st) or st["files_dir"]).replace(os.sep, "/")
        base = self.remote if self.remote.endswith(":") else self.remote.rstrip("/") + "/"
        return base + ("" if rel == "." else rel)

    def plan(self, st):
        """--follow-moved: по скачанным раньше файлам узнать, какие папки в облаке переложили, — новые файлы из них
        move кладёт к соседям. Считается до загрузки, пока в облаке лежит только старое."""
        import compare
        top, scope, excl = self.target(st), st["scope"], st.get("exclude") or []
        pub = scope.startswith("/public/")
        sub = scope[len("/public/"):].partition("/")[2] if pub else scope[len("/disk"):].strip("/")
        cut, depth = (2 if pub else 1), (len(sub.split("/")) if sub else 0)
        try:
            db = sqlite3.connect(compare.DB, timeout=60)
            got = db.execute("SELECT path, fl_file, COALESCE(fl_bytes, size) FROM files WHERE kind='file' AND "
                             "fl_status='done' AND fl_file IS NOT NULL AND (path=? OR substr(path, 1, length(?))=?)",
                             (scope, scope + "/", scope + "/")).fetchall()
            db.close()
        except sqlite3.Error as e:
            raise Fail(f"--follow-moved: не прочитать базу программы {compare.DB}: {e}")
        rels = []
        for p, f, b in got:
            parts = f.split("/")[cut:]
            if len(parts) > depth and not any(p == x or p.startswith(x + "/") for x in excl):
                rels.append(("/".join(parts[depth:]), b))
        log(f"смотрю, какие папки переложили в облаке ({top}) …")
        try:
            idx = compare.CloudIndex(top)
        except compare.Fail as e:
            log(f"(!) облако не прочитать ({str(e)[-200:]}) — новые файлы лягут на старые места")
            return
        moves, split, seen, gone = compare.folder_moves(idx, rels)
        self.places = (moves, seen, set(idx.size))
        name = lambda d: d or "(прямо в папке)"      # noqa: E731
        log(f"в облаке переложены папки: {len(moves)} — новые файлы из них положу к соседям")
        for d, c in sorted(moves.items())[:5]:
            log(f"    {name(d)}  →  {name(c)}")
        if split:
            log(f"(!) папок, чьи файлы в облаке разложены по разным местам: {len(split)} — куда класть новые, "
                "не угадать: они лягут на старое место, например:")
            for d, cs in sorted(split.items())[:5]:
                log(f"    {name(d)}  →  " + ", ".join(map(name, cs[:3])) + (" …" if len(cs) > 3 else ""))
        if gone:
            # все скачанные раньше файлы папки в облаке удалили — остальные её файлы туда тоже не нужны: не качаю
            db = sqlite3.connect(compare.DB, timeout=60)
            todo = [p for (p,) in db.execute(
                "SELECT path FROM files WHERE kind='file' AND (fl_status IS NULL OR fl_status='queued') "
                "AND substr(path, 1, length(?))=?", (scope + "/", scope + "/"))
                if p[len(scope) + 1:].rpartition("/")[0] in gone
                and not any(p == x or p.startswith(x + "/") for x in excl)]
            db.executemany("UPDATE files SET fl_status='skipped' WHERE path=? AND (fl_status IS NULL OR fl_status='queued')",
                           [(p,) for p in todo])
            db.commit()
            db.close()
            log(f"(!) папок, из которых в облаке удалены все скачанные раньше файлы: {len(gone)} — остальные их "
                f"файлы не качаю ({len(todo)}, в базе — пропущенные; вернуть: yandexdl missing \"ПАПКА\" --unskip), "
                "например:")
            for d in sorted(gone)[:5]:
                log(f"    {name(d)}")

    def relocate(self, src):
        """Перед переносом: файлы из переложенных в облаке папок — в ту папку, куда переложили соседей."""
        import compare
        moves, seen, cloud = self.places
        files = []
        for root, _, names in os.walk(src):
            files += [os.path.relpath(os.path.join(root, x), src).replace(os.sep, "/")
                      for x in names if not x.endswith(".part")]
        files = [x for x in files if x != REPORT_NAME]       # отчёт о повреждённых — всегда в корне папки
        n = 0
        for rel in files:
            d, _, fname = rel.rpartition("/")
            c = compare.new_place(d, moves, seen)
            if c is None:
                continue
            new = (c + "/" if c else "") + fname
            if new in cloud or os.path.exists(os.path.join(src, *new.split("/"))):
                self.conflicts.append(rel)         # там уже лежит файл с этим именем — не затираю, кладу на старое место
                continue
            os.makedirs(os.path.dirname(os.path.join(src, *new.split("/"))), exist_ok=True)
            os.rename(os.path.join(src, *rel.split("/")), os.path.join(src, *new.split("/")))
            cloud.add(new)
            n += 1
        if n:
            self.placed += n
            log(f"кладу к переложенным в облаке соседям: {n} файлов")

    def need(self, st):
        done = st["counts"]["done_bytes"]
        if self.mark is None:
            self.mark = done
        free = free_bytes(st["files_dir"])
        if free < self.reserve:
            return f"на сервере осталось {human(free)}"
        if self.part and done - self.mark >= self.part:
            return f"скачана очередная часть ({human(done - self.mark)})"
        return None

    def move(self, st, final=False):
        src = local_folder(st)
        n, size = du(src) if os.path.isdir(src) else (0, 0)
        if n:
            dst = self.target(st)
            if self.places:
                self.relocate(src)
            log(f"rclone: переношу {n} файлов ({human(size)}) в {dst}")
            for attempt in range(1, 4):     # Google отвечает «слишком много запросов» и т. п. — через пару минут проходит
                r = subprocess.run(["rclone", "move", src, dst, "--delete-empty-src-dirs", "--exclude", "*.part",
                                    "--transfers", "4", "--stats", "60s", "--stats-one-line",
                                    "--stats-log-level", "NOTICE"])
                left, _ = du(src) if os.path.isdir(src) else (0, 0)
                if r.returncode == 0 and not left:
                    break
                if attempt == 3:
                    raise Fail(f"rclone перенёс не всё (код {r.returncode}, на сервере осталось {left} файлов) — "
                               "смотри его сообщения выше; потом повтори ту же команду: оставшееся уедет в облако первым")
                log(f"(!) rclone перенёс не всё (код {r.returncode}, осталось {left} файлов) — "
                    f"повторяю через {2 * attempt} мин")
                time.sleep(120 * attempt)
            self.moved += 1
            self.squeezed = 0
            log(f"rclone: перенесено, файлов {n}, {human(size)}")
        self.mark = st["counts"]["done_bytes"]
        free = free_bytes(st["files_dir"])
        if final or free >= self.reserve:
            return
        k, kb = du(src, parts=True) if os.path.isdir(src) else (0, 0)
        if k:
            # Место заняли недокачанные куски. Второй раз подряд, а готовых файлов нет — файлы в работе сюда не влезают.
            self.squeezed += 0 if n else 1
            if self.squeezed >= 2:
                raise Fail(f"на сервере не хватает места на файлы, которые сейчас качаются (свободно {human(free)}, "
                           f"недокачанное занимает {human(kb)}) — освободи место, уменьши --reserve-gb "
                           "или качай в один поток (--threads 1)")
            log(f"(!) места мало ({human(free)}) — удаляю недокачанное ({k} файлов, {human(kb)}), "
                "эти файлы начнутся заново")
            drop_parts(src)
            free = free_bytes(st["files_dir"])
        if free < self.reserve:
            raise Fail(f"после переноса на сервере свободно только {human(free)} (запас — {human(self.reserve)}): "
                       "место занято чем-то другим — освободи его (что занимает: du -xh -d 3 / | sort -h | tail) "
                       "и повтори ту же команду")

    def remote_size(self, st):
        r = subprocess.run(["rclone", "size", self.target(st), "--json"], capture_output=True, text=True)
        try:
            return json.loads(r.stdout)
        except ValueError:
            return None


REPORT_NAME = "_повреждённые_файлы.txt"


def lost_bytes(note):
    """«повреждён: потеряно 200000 из 5000000 байт …» -> 200000."""
    try:
        return int(note.split("потеряно ", 1)[1].split(" ", 1)[0])
    except (AttributeError, IndexError, ValueError):
        return 0


def errors(folder=None, exclude=()):
    """Что не скачалось и что скачалось с повреждениями — в папке, с которой работает программа, или в folder
    (папка Диска или общая ссылка), кроме подпапок exclude (путь от корня Диска или ссылки, как у fetch).
    Только читает: можно и во время загрузки."""
    if not folder:
        st = api("/api/fl/status")
        r, title = api("/api/fl/damaged"), scope_title(st) + except_text(st)
    else:
        title, link = None, parse_public(folder)
        if link:
            import public
            title = link[0] + ("" if link[1] == "/" else link[1])
            folder = "/public/" + public.public_id(link[0]) + ("" if link[1] == "/" else link[1].rstrip("/"))
        r = api("/api/fl/damaged?" + urllib.parse.urlencode({"folder": folder}), ok_codes=(200, 400))
        if r.get("error"):
            raise Fail(f"«{title or folder}»: {r['error']}")
        title = title or (r["folder"] + (" (весь Диск)" if r["folder"] == "/disk" else ""))
    root = r["folder"].rstrip("/") + "/"
    if exclude:
        base = r["folder"] if r["folder"].startswith("/public/") else "/disk"
        if base.startswith("/public/"):
            base = "/".join(base.split("/")[:3])                 # корень ссылки: /public/<id>
        skip = [base + "/" + x.strip("/") for x in exclude]
        r["items"] = [x for x in r["items"] if not any(x["path"] == e or x["path"].startswith(e + "/") for e in skip)]
        title += ", кроме " + ", ".join(f"«{x.strip('/')}»" for x in exclude)
    failed = [x for x in r["items"] if x["fl_status"] == "failed"]
    damaged = [x for x in r["items"] if x["fl_status"] == "done"]
    print(f"Папка: {title}")
    if not failed and not damaged:
        print("Не скачанных и повреждённых файлов пока нет.")
    if failed:
        print(f"\nНЕ СКАЧАЛИСЬ — {len(failed)} (ещё раз попробовать — та же команда fetch с --retry-failed):")
        for x in failed:
            print(f"  {x['path'][len(root):]}  ({human(x['size'])})\n"
                  f"      {(x['fl_error'] or '').rsplit('; ', 1)[-1][:160]}")
    if damaged:
        print(f"\nСКАЧАНЫ С ПОВРЕЖДЕНИЯМИ — {len(damaged)}, потеряно "
              f"{human(sum(lost_bytes(x['fl_note']) for x in damaged))} (дыры заполнены нулями):")
        for x in damaged:
            print(f"  {x['path'][len(root):]}\n      {x['fl_note'][:160]}")


def damage_report(st):
    """Список повреждённых (скачаны с дырами) и нечитаемых файлов — в файл рядом со скачанным
    (уедет в облако вместе с ними). Возвращает (повреждённых, потеряно байт, нечитаемых)."""
    items = api("/api/fl/damaged")["items"]
    damaged = [x for x in items if x["fl_status"] == "done"]
    failed = [x for x in items if x["fl_status"] == "failed"]
    lost = sum(lost_bytes(x["fl_note"]) for x in damaged)
    if not items:
        return 0, 0, 0
    folder = local_folder(st)
    os.makedirs(folder, exist_ok=True)
    root = st["scope"].rstrip("/") + "/"
    with open(os.path.join(folder, REPORT_NAME), "w", encoding="utf-8") as f:
        f.write(f"{'Общая папка' if st.get('public') else 'Папка на Диске'}: {scope_title(st)}\n"
                f"Составлено: {time.strftime('%Y-%m-%d %H:%M')}\n\n"
                "Файлы, повреждённые на стороне Яндекс Диска. Скачано всё, что читалось; нечитаемые места\n"
                "заполнены нулями, смещения внутри файла сохранены (аудио обычно играется с паузами на месте дыр).\n\n")
        f.write(f"ПОВРЕЖДЕНЫ — {len(damaged)} файлов, потеряно {human(lost)}:\n")
        for x in damaged:
            f.write(f"  {x['path'][len(root):]}\n      {x['fl_note']}\n")
        f.write(f"\nНЕ ЧИТАЮТСЯ (не скачаны) — {len(failed)} файлов:\n")
        for x in failed:
            f.write(f"  {x['path'][len(root):]}  ({human(x['size'])})\n      {(x['fl_error'] or '')[:300]}\n")
    return len(damaged), lost, len(failed)


def report(st, mover=None, dmg=(0, 0, 0)):
    c = st["counts"]
    folder = local_folder(st)
    n, size = du(folder)
    print()
    print("=" * 70)
    print(f"{'Общая папка: ' if st.get('public') else 'Папка на Диске:'}  {scope_title(st)}{except_text(st)}")
    print(f"Найдено файлов:  {c['files']} (из них фото/видео {c['media']}), папок {c['dirs']}")
    if c["dirs"] > c["dirs_crawled"]:
        print(f"Не пройдено обходом: {c['dirs'] - c['dirs_crawled']} папок — их файлы ещё не найдены, "
              "повтори ту же команду")
    print(f"Скачано:         {c['done']} файлов, {human(c['done_bytes'])}")
    if left_files(c):
        print(f"Не скачано:      {left_files(c)} файлов, {human(left_bytes(c))}")
    if dmg[0]:
        print(f"  из них повреждены на Диске: {dmg[0]} (потеряно {human(dmg[1])}, дыры заполнены нулями)")
    print(f"Ошибок:          {c['failed']}" + (f" (из них не читаются совсем: {dmg[2]})" if dmg[2] else ""))
    if dmg[0] or dmg[2]:
        print(f"Список повреждённых: {REPORT_NAME} в папке со скачанным")
    print(f"На диске сервера: {folder}")
    print(f"                 {n} файлов, {human(size)} ({size} байт)")
    if mover:
        rs = mover.remote_size(st)
        print(f"В облаке:        {mover.target(st)}")
        print(f"                 " + (f"{rs['count']} файлов, {human(rs['bytes'])} ({rs['bytes']} байт)" if rs
                                      else "не удалось посчитать (rclone size)"))
    if c["failed"]:
        print("Не скачались (последние; все — yandexdl errors):")
        root = st["scope"].rstrip("/") + "/"
        for x in st["recent_failed"][:15]:
            print(f"  {x['path'][len(root):] if x['path'].startswith(root) else x['path']}: "
                  f"{(x.get('error') or '')[:150]}")
    print("=" * 70)


def parse_public(folder):
    """Общая ссылка disk.yandex.ru/d/…, yadi.sk/d/…, …/i/… -> (ключ, подпапка), иначе None."""
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import public
    return public.parse_link(folder)


def list_public(key, sub, recrawl=False, exclude=()):
    """Список общей папки по ссылке — в программу (один раз: повтор берёт собранный, заново — --recrawl).
    Возвращает её путь в программе (/public/<id>[/подпапка]) и исключения так же (они — от корня ссылки)."""
    import public
    pid = public.public_id(key)
    root = api("/api/fl/public")["roots"].get(pid) or {}
    listed = [x for x in (root.get("listed") or {}) if sub == x or sub.startswith(x.rstrip("/") + "/")]
    if listed and not recrawl:
        log(f"список «{root.get('name')}{'' if sub == '/' else sub}» по ссылке уже собран — беру его "
            "(собрать заново, если там появились файлы: --recrawl)")
    else:
        log("собираю список файлов по ссылке через API Диска" + ("" if sub == "/" else f" (подпапка {sub})")
            + " — у большой папки это минуты, у огромной — до получаса")
        try:
            name, files, single = public.walk(key, sub, progress=log)
        except public.Fail as e:
            raise Fail(f"ссылка {key}: {e}")
        for i in range(0, len(files), 2000):
            api("/api/fl/public", {"id": pid, "key": key, "name": name, "file": single,
                                   "files": [{"path": p, "size": size} for p, size in files[i:i + 2000]]})
        api("/api/fl/public", {"id": pid, "key": key, "name": name, "file": single, "files": [], "listed": sub})
        log(f"по ссылке «{name}{'' if sub == '/' else sub}»: файлов {len(files)}, {human(sum(x[1] for x in files))}")
    base = "/public/" + pid
    return base + ("" if sub == "/" else sub.rstrip("/")), [base + "/" + x.strip("/") for x in exclude]


def run(folder, dest, dump_dir, no_crawl=False, recrawl=False, mover=None, threads=None, retry_failed=False,
        exclude=()):
    log(f"программа: {installed_version() or 'версия не записана (поставлена старым install)'}")
    if mover:
        mover.check()
    link = parse_public(folder)
    if not link:        # общая папка по ссылке качается без входа в Яндекс
        check_auth()
    api("/api/fl/stop", {})
    api("/api/fl/crawl", {"run": False})
    wait_idle()
    restarted(api("/api/fl/status"))      # запомнить, когда программа запущена
    if _started[0] is None:
        raise Fail("программа на сервере старая (не сообщает время запуска) — обнови её и перезапусти: yandexdl restart")
    d = api("/api/settings/files-dir", {"dir": dest}, ok_codes=(200, 400))
    if not d.get("ok"):
        raise Fail(f"папка для загрузки {dest}: {d.get('error')}")
    if link:        # общая папка по ссылке: список — из API Диска, обход браузером не нужен
        folder, exclude = list_public(*link, recrawl=recrawl, exclude=exclude)
        no_crawl = True
    sc = api("/api/fl/scope", {"folder": folder, "exclude": list(exclude)}, ok_codes=(200, 400))
    if not sc.get("ok"):
        raise Fail(f"папка на Диске «{folder}»: {sc.get('error')}")
    if exclude and sc.get("exclude") is None:
        raise Fail("программа на сервере старая и не умеет --exclude — обнови её и перезапусти: yandexdl restart")
    if retry_failed:
        log(f"файлы с ошибками — в очередь заново: {api('/api/fl/retry-failed', {}).get('reset')}")
    settings = {"include_media": True}
    if threads:
        settings["threads"] = threads
    fs = api("/api/fl/settings", settings)["settings"]
    log(f"{'общая папка' if link else 'папка на Диске'}: {scope_title(api('/api/fl/status'))}{except_text(sc)}; "
        f"качать в {d['dir']}; фото/видео из папок: да; "
        f"потоков: {fs['threads']}"
        + (f"; переносить в {mover.remote}" if mover else ""))

    c = api("/api/fl/status")["counts"]
    crawled = bool(c["dirs"]) and c["dirs_crawled"] >= c["dirs"]
    if link:
        pass
    elif no_crawl:
        log("обход пропускаю: беру список файлов, собранный раньше")
    elif crawled and c["files"] and not recrawl:
        log(f"все папки ({c['dirs']}) уже пройдены обходом — обход пропускаю, беру собранный список "
            "(обойти заново, если на Диске появились новые файлы: --recrawl)")
    else:
        reset = recrawl or crawled          # всё пройдено, а файлов нет — пройти заново
        if c["dirs_crawled"] and not reset:
            log(f"обход продолжается: пройдено {c['dirs_crawled']} из {c['dirs']} известных папок")
        msg = crawl(reset)
        if "вручную" in msg:
            raise Fail("обход остановили вручную. Продолжить: та же команда — пройденные папки заново не откроются")
        if msg.startswith("остановлен"):
            raise Fail("обход прервался: " + msg + "\nВойди заново через «yandexdl vnc» и повтори ту же команду — "
                       "обход продолжится с того же места")
    st = api("/api/fl/status")
    c = st["counts"]
    log(f"найдено файлов {c['files']} (фото/видео {c['media']}), папок {c['dirs']}; "
        f"к скачиванию {c['remaining']} файлов, {human(c['remaining_bytes'])}")
    if c["files"] and c["dirs"] > c["dirs_crawled"]:
        log(f"(!) обходом пройдены не все папки (осталось {c['dirs'] - c['dirs_crawled']}) — качаю то, что уже найдено")
    if not c["files"] and link:
        raise Fail("по этой ссылке файлов не нашлось — проверь ссылку (и подпапку в ней, если она указана)")
    if not c["files"] and no_crawl:
        raise Fail(f"в собранном списке нет файлов в «{sc['scope']}» — проверь название или запусти без --no-crawl")
    if not c["files"]:
        print("\nФайлов не найдено: похоже, Диск отдаёт список папки в непредусмотренном виде.")
        print("Ниже — разбор перехваченных ответов (его и нужно прислать, чтобы поправить find_disk_resources):\n")
        if dump_dir:
            sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
            import diagnose
            diagnose.main([dump_dir])
        return 2

    if mover and mover.follow:
        mover.plan(st)            # до загрузки: в облаке пока только старое
    if mover:
        mover.move(st)            # то, что уже лежит на сервере от прошлых запусков, — сразу в облако
    free = free_bytes(st["files_dir"])
    if mover:
        if free < mover.reserve + 500 * 1024 * 1024:
            raise Fail(f"на сервере свободно {human(free)} — меньше запаса {human(mover.reserve)} + 500 МБ")
        if c["remaining_bytes"] > free - mover.reserve:
            log(f"всё сразу не поместится ({human(c['remaining_bytes'])}, свободно {human(free)}) — "
                f"качаю частями, каждую переношу в облако")
    elif c["remaining_bytes"] > free - 200 * 1024 * 1024:
        raise Fail(f"не хватит места: нужно {human(c['remaining_bytes'])}, свободно {human(free)}. "
                   "Можно качать частями с переносом в облако: --rclone имя:папка")

    st = download_round(mover)
    dmg = damage_report(st)
    if mover:
        mover.move(st, final=True)
    report(st, mover, dmg)
    if mover and mover.places:
        print(f"Положено к переложенным в облаке соседям: {mover.placed} файлов")
        if mover.conflicts:
            print(f"Там уже лежал файл с тем же именем — положены на старое место: {len(mover.conflicts)}, например:")
            for x in mover.conflicts[:5]:
                print(f"    {x}")
    msg, c = st.get("message") or "", st["counts"]
    if msg.startswith("Остановился") and "лимит" in msg:
        raise Fail("Яндекс больше не даёт качать по этой ссылке (превышен лимит скачиваний). Обычно лимит снимается "
                   "через сутки — тогда повтори ту же команду: скачанное не перекачается, список заново не собирается")
    if msg.startswith("Остановился"):
        raise Fail("скачивание прервалось из-за входа в Яндекс"
                   + (" (перезапуск программы не помог)" if "протухл" in msg else "")
                   + ": войди заново через «yandexdl vnc», открой Диск и повтори ту же команду — уже скачанное "
                   "не перекачается, обход заново не начнётся")
    if left_files(c):
        if msg.startswith("Нет места"):
            hint = "освободи место на сервере (или качай частями: --rclone имя:папка) и повтори ту же команду"
        else:
            hint = "продолжить — та же команда, начнёт с этого места" + (
                "" if msg.startswith("Остановлено") else "; что случилось — в «yandexdl logs»")
        raise Fail(f"скачивание остановилось ({msg or 'без объяснения'}), не скачано файлов: {left_files(c)} — {hint}")
    if c["failed"]:
        print("Повторить файлы с ошибками: та же команда с --retry-failed")
    return 0 if not c["failed"] else 1


def status():
    st = api("/api/fl/status")
    c, cr, a = st["counts"], st["crawl"], st["auth"]
    if st.get("started"):
        print(f"Программа работает с {time.strftime('%d.%m %H:%M', time.localtime(st['started']))}")
    print(f"Версия: {installed_version() or 'не записана (поставлена старым install)'}")
    print(f"Вход в Яндекс: кук {a['cookies']}, sk {'есть' if a['has_sk'] else 'нет'}, "
          f"Session_id {'есть' if a['has_session'] else 'нет'}")
    print(f"Папка: {scope_title(st)}{except_text(st)}  →  {local_folder(st)}")
    print(f"Обход: {'идёт, сейчас ' + str(cr['current']) if cr['run'] else 'не идёт'}"
          f"{' — ' + cr['message'] if cr.get('message') else ''}")
    print(f"Найдено: файлов {c['files']} (фото/видео {c['media']}), папок {c['dirs']}")
    print(f"Скачивание: {st['state']}{' — ' + st['message'] if st.get('message') else ''}; "
          f"скачано {c['done']} ({human(c['done_bytes'])}), ошибок {c['failed']}, "
          f"осталось {left_files(c)} ({human(left_bytes(c))})")
    print("Что не скачалось и что повреждено: yandexdl errors")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--folder")
    p.add_argument("--dest", default="/root/yandex")
    p.add_argument("--dump-dir")
    p.add_argument("--status", action="store_true")
    p.add_argument("--errors", nargs="?", const="", metavar="ПАПКА",
                   help="что не скачалось и что повреждено (в выбранной папке или в ПАПКЕ / по ссылке)")
    crawl_mode = p.add_mutually_exclusive_group()
    crawl_mode.add_argument("--no-crawl", action="store_true", help="не обходить папки, взять список, собранный раньше")
    crawl_mode.add_argument("--recrawl", action="store_true",
                            help="обойти все папки заново (иначе обход продолжается с места, где остановился)")
    p.add_argument("--rclone", metavar="ИМЯ:ПАПКА", help="переносить скачанное в облако (rclone move) частями")
    p.add_argument("--reserve-gb", type=float, default=2.0, help="с --rclone: сколько места оставлять свободным")
    p.add_argument("--part-gb", type=float, help="с --rclone: переносить каждые столько скачанных ГБ")
    p.add_argument("--follow-moved", action="store_true",
                   help="с --rclone: новые файлы класть туда, куда в облаке переложили их соседей по папке")
    p.add_argument("--threads", type=int, help="сколько файлов качать одновременно (1–8)")
    p.add_argument("--retry-failed", action="store_true", help="ещё раз попробовать файлы, которые не скачались")
    p.add_argument("--exclude", action="append", default=[], metavar="ПАПКА",
                   help="подпапка --folder, которую не обходить и не качать (путь от корня Диска; можно несколько раз)")
    a = p.parse_args()
    try:
        if a.status:
            status()
            return 0
        if a.errors is not None:
            errors(a.errors, a.exclude)
            return 0
        if not a.folder:
            p.error("--folder обязателен")
        if a.follow_moved and not a.rclone:
            p.error("--follow-moved — только вместе с --rclone")
        mover = Mover(a.rclone, a.reserve_gb, a.part_gb, a.follow_moved) if a.rclone else None
        return run(a.folder, a.dest, a.dump_dir, no_crawl=a.no_crawl, recrawl=a.recrawl, mover=mover,
                   threads=a.threads, retry_failed=a.retry_failed, exclude=a.exclude)
    except Fail as e:
        print(f"\nОшибка: {e}", flush=True)
        return 3
    except OSError as e:
        print(f"\nОшибка: API программы не отвечает ({e}) — «yandexdl start»", flush=True)
        return 3


if __name__ == "__main__":
    sys.exit(main())
